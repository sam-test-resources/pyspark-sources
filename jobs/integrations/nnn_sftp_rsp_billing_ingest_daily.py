"""
Owner:    nnn-data-engineering
Domain:   integrations
Type:     Batch
Schedule: Daily 03:00 AEST
SLA:      3 hours
Source:   s3://{bucket}/integrations/sftp_landing/rsp_billing/run_date={run_date}/
Target:   s3://{bucket}/wholesale/rsp_billing_statements/run_date={run_date}/
Steps:
  1. Read CSV files (one per RSP) with an explicit schema — no schema inference.
  2. Validate currency == "AUD"; log and filter out non-AUD records.
  3. Cast all columns to declared types.
  4. Standardise rsp_id to uppercase.
  5. Attach run_date column.
  6. Deduplicate on (rsp_id, poi_id, billing_date).
  7. Data quality checks.
  8. Write to target partition and register Glue.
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
from lib.s3_utils import s3_partition_path, write_parquet
from lib.spark_session import build_spark_session
from lib.transforms import add_audit_columns, deduplicate

_JOB_NAME = "nnn_integrations_sftp_rsp_billing_ingest_daily"

# Explicit schema — never infer from CSV to avoid type inconsistencies
_BILLING_SCHEMA = StructType(
    [
        StructField("billing_date", StringType(), True),   # read as string, cast later
        StructField("rsp_id", StringType(), True),
        StructField("poi_id", StringType(), True),
        StructField("cvc_plan", StringType(), True),
        StructField("billed_gbps", StringType(), True),   # read as string, cast later
        StructField("billed_amount", StringType(), True), # read as string, cast later
        StructField("currency", StringType(), True),
    ]
)

_EXPECTED_CURRENCY = "AUD"


def extract(spark, cfg, log):
    source_path = s3_partition_path(cfg.s3_bucket, "integrations", "sftp_landing/rsp_billing", cfg.run_date)
    log.info("Reading RSP billing CSV files from %s", source_path)

    # Read all CSV files in the landing prefix with the explicit schema.
    # header=True because RSP files include a header row.
    # enforceSchema=False so mismatched extra columns do not abort the read.
    df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("enforceSchema", "false")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(_BILLING_SCHEMA)
        .load(source_path)
    )

    raw_count = df.count()
    log.info("Extracted %d raw billing rows from CSV landing zone", raw_count)
    return df


def transform(df_raw, cfg, log):
    # Log and drop corrupt records
    corrupt_count = df_raw.filter(F.col("_corrupt_record").isNotNull()).count() \
        if "_corrupt_record" in df_raw.columns else 0
    if corrupt_count > 0:
        log.warning("%d corrupt records found and will be dropped", corrupt_count)
        df_raw = df_raw.filter(
            F.col("_corrupt_record").isNull()
        ).drop("_corrupt_record")
    elif "_corrupt_record" in df_raw.columns:
        df_raw = df_raw.drop("_corrupt_record")

    log.info("Validating currency — only AUD records are accepted")
    df_non_aud = df_raw.filter(
        F.upper(F.trim(F.col("currency"))) != _EXPECTED_CURRENCY
    )
    non_aud_count = df_non_aud.count()
    if non_aud_count > 0:
        log.warning(
            "%d non-AUD rows found (currencies: %s) — these will be excluded",
            non_aud_count,
            [row["currency"] for row in df_non_aud.select("currency").distinct().collect()],
        )

    df = df_raw.filter(F.upper(F.trim(F.col("currency"))) == _EXPECTED_CURRENCY)

    log.info("Casting columns to declared types")
    df = df.withColumn(
        "billing_date", F.to_date(F.col("billing_date"), "yyyy-MM-dd")
    ).withColumn(
        "billed_gbps", F.col("billed_gbps").cast(DoubleType())
    ).withColumn(
        "billed_amount", F.col("billed_amount").cast(DoubleType())
    )

    # Standardise rsp_id to uppercase and trim whitespace
    df = df.withColumn("rsp_id", F.upper(F.trim(F.col("rsp_id"))))
    df = df.withColumn("poi_id", F.trim(F.col("poi_id")))

    # Filter out rows with null billed_amount after casting (malformed numbers)
    null_amount_count = df.filter(F.col("billed_amount").isNull()).count()
    if null_amount_count > 0:
        log.warning("%d rows have null billed_amount after cast — dropping", null_amount_count)
        df = df.filter(F.col("billed_amount").isNotNull())

    df = df.withColumn("run_date", F.lit(cfg.run_date))

    log.info("Deduplicating on (rsp_id, poi_id, billing_date)")
    df_deduped = deduplicate(
        df,
        key_cols=["rsp_id", "poi_id", "billing_date"],
        order_col="run_date",
        descending=True,
    )

    df_deduped = add_audit_columns(df_deduped, job_name=_JOB_NAME, run_id=cfg.run_id)

    row_count = df_deduped.count()
    log.info("Billing statements after validation and dedup: %d rows", row_count)

    # Per-RSP summary for reconciliation logging
    rsp_summary = (
        df_deduped.groupBy("rsp_id")
        .agg(
            F.count("*").alias("row_count"),
            F.sum("billed_amount").alias("total_billed_aud"),
        )
        .orderBy("rsp_id")
        .collect()
    )
    for row in rsp_summary:
        log.info(
            "  rsp_id=%-10s  rows=%4d  total_AUD=%.2f",
            row["rsp_id"],
            row["row_count"],
            row["total_billed_aud"] or 0.0,
        )

    return df_deduped


def load(df, cfg, log):
    target_path = s3_partition_path(cfg.s3_bucket, "wholesale", "rsp_billing_statements", cfg.run_date)
    log.info("Writing RSP billing statements to %s", target_path)
    write_parquet(df, target_path, mode="overwrite")
    log.info("Registering Glue partition: nnn_wholesale.rsp_billing_statements")
    register_partition(
        database="nnn_wholesale",
        table="rsp_billing_statements",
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
            .expect_row_count(min_rows=5)
            .expect_no_nulls(["rsp_id", "poi_id", "billed_amount"])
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
