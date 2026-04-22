"""
Owner:    nnn-data-engineering
Domain:   finance
Type:     Batch
Schedule: Daily 02:00 AEST
SLA:      3 hours
Source:   s3://{bucket}/finance/ebs_ar_extract/run_date={run_date}/
Target:   s3://{bucket}/finance/revenue_line_item/run_date={run_date}/
Steps:
  1. Read EBS AR extract for the run date.
  2. Map revenue_category to revenue_type using a lookup dictionary.
  3. Compute daily_recognised: deferred lines amortise over 365 days;
     all other types use gross_amount directly.
  4. Compute net_revenue = daily_recognised - (gst_amount * 0.1).
  5. Produce a summary grouped by rsp_id, gl_date, revenue_type.
  6. Data quality checks.
  7. Write to target partition and register Glue.
"""
from __future__ import annotations

import argparse
import time

import pyspark.sql.functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from lib.alerts import publish_job_failure, publish_job_success
from lib.config import load_config
from lib.dq_checks import DataQualityChecker
from lib.glue_utils import register_partition
from lib.logging_utils import get_logger
from lib.s3_utils import read_parquet, s3_partition_path, write_parquet
from lib.spark_session import build_spark_session
from lib.transforms import add_audit_columns

_JOB_NAME = "nnn_finance_revenue_line_item_daily"

_EBS_SCHEMA = StructType(
    [
        StructField("invoice_id", StringType(), False),
        StructField("line_id", StringType(), False),
        StructField("rsp_id", StringType(), False),
        StructField("gl_date", DateType(), True),
        StructField("revenue_category", StringType(), True),
        StructField("gross_amount", DoubleType(), True),
        StructField("gst_amount", DoubleType(), True),
        StructField("deferred_balance", DoubleType(), True),
        StructField("service_type", StringType(), True),
    ]
)

# Canonical mapping of EBS revenue categories to reporting revenue types
_CATEGORY_MAP = {
    "CVC_CAPACITY": "recurring",
    "AVC_ACCESS": "recurring",
    "CONN_FEE": "deferred",
    "INSTALL": "one_off",
}

_DAYS_IN_YEAR = 365.0


def extract(spark, cfg, log):
    source_path = s3_partition_path(cfg.s3_bucket, "finance", "ebs_ar_extract", cfg.run_date)
    log.info("Reading EBS AR extract from %s", source_path)
    df = read_parquet(spark, source_path, schema=_EBS_SCHEMA)
    count = df.count()
    log.info("Extracted %d EBS AR line items", count)
    return df


def transform(df_raw, cfg, log):
    log.info("Mapping revenue_category to revenue_type")

    # Build a Spark map expression from the Python dict
    category_map_expr = F.create_map(
        *[item for pair in _CATEGORY_MAP.items() for item in (F.lit(pair[0]), F.lit(pair[1]))]
    )

    df = df_raw.withColumn(
        "revenue_type",
        F.coalesce(
            category_map_expr[F.col("revenue_category")],
            F.lit("other"),
        ),
    )

    # Null-safe gross_amount and deferred_balance
    df = df.withColumn(
        "gross_amount_safe",
        F.coalesce(F.col("gross_amount"), F.lit(0.0)),
    ).withColumn(
        "deferred_balance_safe",
        F.coalesce(F.col("deferred_balance"), F.lit(0.0)),
    ).withColumn(
        "gst_amount_safe",
        F.coalesce(F.col("gst_amount"), F.lit(0.0)),
    )

    log.info("Computing daily_recognised amounts")

    # Deferred lines: spread balance evenly over 365 days
    # All other types: full gross amount is recognised on this date
    df = df.withColumn(
        "daily_recognised",
        F.when(
            F.col("revenue_type") == "deferred",
            F.col("deferred_balance_safe") / F.lit(_DAYS_IN_YEAR),
        ).otherwise(F.col("gross_amount_safe")),
    )

    # GST component of the recognised amount — 10% of the GST line
    df = df.withColumn(
        "net_revenue",
        F.col("daily_recognised") - (F.col("gst_amount_safe") * F.lit(0.1)),
    )

    log.info("Aggregating revenue summary by rsp_id, gl_date, revenue_type")

    df_summary = df.groupBy("rsp_id", "gl_date", "revenue_type").agg(
        F.count("invoice_id").alias("line_count"),
        F.countDistinct("invoice_id").alias("invoice_count"),
        F.sum("gross_amount_safe").alias("total_gross_amount"),
        F.sum("daily_recognised").alias("total_daily_recognised"),
        F.sum("gst_amount_safe").alias("total_gst_amount"),
        F.sum("net_revenue").alias("total_net_revenue"),
    )

    df_summary = df_summary.withColumn("run_date", F.lit(cfg.run_date))
    df_summary = add_audit_columns(df_summary, job_name=_JOB_NAME, run_id=cfg.run_id)

    log.info("Revenue summary produced: %d rows", df_summary.count())
    return df_summary


def load(df, cfg, log):
    target_path = s3_partition_path(cfg.s3_bucket, "finance", "revenue_line_item", cfg.run_date)
    log.info("Writing revenue line item summary to %s", target_path)
    write_parquet(df, target_path, mode="overwrite")
    log.info("Registering Glue partition: nnn_finance.revenue_line_item")
    register_partition(
        database="nnn_finance",
        table="revenue_line_item",
        partition_values={"run_date": cfg.run_date},
        s3_location=target_path,
    )
    log.info("Load complete")


def main(args):
    cfg = load_config(run_date=args.run_date, env=args.env)
    log = get_logger(__name__, job_name=_JOB_NAME, run_id=cfg.run_id)
    spark = build_spark_session(f"NNN_{_JOB_NAME.upper()}")
    t0 = time.time()
    try:
        df_raw = extract(spark, cfg, log)
        df_clean = transform(df_raw, cfg, log)
        (
            DataQualityChecker(df_clean, job_name=_JOB_NAME, cfg=cfg)
            .expect_row_count(min_rows=50)
            .expect_no_nulls(["invoice_id", "rsp_id", "gl_date"])
            .run()
        )
        load(df_clean, cfg, log)
        publish_job_success(
            _JOB_NAME,
            row_count=df_clean.count(),
            duration_secs=time.time() - t0,
            cfg=cfg,
        )
    except Exception as exc:
        log.error("Job failed: %s", exc, exc_info=True)
        publish_job_failure(_JOB_NAME, error=exc, cfg=cfg)
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=_JOB_NAME)
    parser.add_argument("--run-date", required=True, help="ISO date YYYY-MM-DD")
    parser.add_argument("--env", default="prod", help="Environment (prod/staging/dev)")
    main(parser.parse_args())
