"""
Owner:    nnn-data-engineering
Domain:   finance
Type:     Melt
Schedule: Monthly, 1st of month 04:00 AEST
SLA:      4 hours
Source:   s3://{bucket}/finance/deferred_revenue_wide/run_date={run_date}/
Target:   s3://{bucket}/finance/deferred_revenue_schedule/run_date={run_date}/
Steps:
  1. Read wide monthly deferred revenue table.
  2. Use melt() to reshape 12 monthly recognition columns (rec_2024_01 …
     rec_2024_12) into long form: (recognition_month, recognised_amount).
  3. Parse the recognition_month string from the column name.
  4. Filter rows where recognised_amount > 0.
  5. Data quality checks.
  6. Write to target partition and register Glue.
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
from lib.transforms import add_audit_columns, melt

_JOB_NAME = "nnn_finance_deferred_revenue_schedule_melt_monthly"

# The 12 monthly recognition columns present in the wide source table.
# Column naming convention: rec_YYYY_MM
_RECOGNITION_MONTHS = [
    "rec_2024_01", "rec_2024_02", "rec_2024_03", "rec_2024_04",
    "rec_2024_05", "rec_2024_06", "rec_2024_07", "rec_2024_08",
    "rec_2024_09", "rec_2024_10", "rec_2024_11", "rec_2024_12",
]

# Identity columns that are retained after the melt
_ID_COLS = ["rsp_id", "service_id", "service_start_date", "total_deferred"]


def _col_name_to_month(col_name: str) -> str:
    """Convert 'rec_2024_01' → '2024-01'."""
    parts = col_name.split("_")  # ['rec', '2024', '01']
    return f"{parts[1]}-{parts[2]}"


def extract(spark, cfg, log):
    source_path = s3_partition_path(cfg.s3_bucket, "finance", "deferred_revenue_wide", cfg.run_date)
    log.info("Reading wide deferred revenue table from %s", source_path)
    df = read_parquet(spark, source_path)
    count = df.count()
    log.info("Extracted %d wide deferred revenue rows", count)
    return df


def transform(df_raw, cfg, log):
    log.info(
        "Melting %d monthly recognition columns into long form",
        len(_RECOGNITION_MONTHS),
    )

    # Ensure all expected monthly columns exist; fill with 0.0 if absent
    # (can happen when the source is for a different fiscal year)
    for col_name in _RECOGNITION_MONTHS:
        if col_name not in df_raw.columns:
            log.warning("Column %s not present in source — filling with 0.0", col_name)
            df_raw = df_raw.withColumn(col_name, F.lit(0.0).cast(DoubleType()))

    df_long = melt(
        df=df_raw,
        id_vars=_ID_COLS,
        value_vars=_RECOGNITION_MONTHS,
        var_name="recognition_month_col",
        value_name="recognised_amount",
    )

    log.info("Parsing recognition_month from column name")

    # Build a Spark map that translates column names to YYYY-MM strings
    month_map_expr = F.create_map(
        *[
            item
            for col_name in _RECOGNITION_MONTHS
            for item in (F.lit(col_name), F.lit(_col_name_to_month(col_name)))
        ]
    )

    df_long = df_long.withColumn(
        "recognition_month",
        month_map_expr[F.col("recognition_month_col")],
    ).drop("recognition_month_col")

    log.info("Filtering rows with recognised_amount > 0")
    df_filtered = df_long.filter(
        F.col("recognised_amount").isNotNull() & (F.col("recognised_amount") > 0.0)
    )

    # Cast recognised_amount to double (melt may produce string depending on impl)
    df_filtered = df_filtered.withColumn(
        "recognised_amount", F.col("recognised_amount").cast(DoubleType())
    ).withColumn(
        "total_deferred", F.col("total_deferred").cast(DoubleType())
    )

    # Compute cumulative_recognised for each service up to this month
    df_filtered = df_filtered.withColumn(
        "remaining_deferred",
        F.col("total_deferred") - F.col("recognised_amount"),
    )

    df_filtered = df_filtered.withColumn("run_date", F.lit(cfg.run_date))
    df_filtered = add_audit_columns(df_filtered, job_name=_JOB_NAME, run_id=cfg.run_id)

    row_count = df_filtered.count()
    log.info("Produced %d long-form deferred revenue rows after filtering", row_count)
    return df_filtered


def load(df, cfg, log):
    target_path = s3_partition_path(cfg.s3_bucket, "finance", "deferred_revenue_schedule", cfg.run_date)
    log.info("Writing deferred revenue schedule to %s", target_path)
    write_parquet(df, target_path, mode="overwrite")
    log.info("Registering Glue partition: nnn_finance.deferred_revenue_schedule")
    register_partition(
        database="nnn_finance",
        table="deferred_revenue_schedule",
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
            .expect_row_count(min_rows=100)
            .expect_no_nulls(["rsp_id", "service_id", "recognition_month"])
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
