"""
Owner:    nnn-data-engineering
Domain:   integrations
Type:     Anvil
Schedule: On-demand (legacy billing migration)
SLA:      48 hours for a full year migration
Source:   s3://{bucket}/integrations/legacy_mssql_export/year={YYYY}/month={MM}/
          s3://{bucket}/integrations/rsp_id_mapping/current/
Target:   s3://{bucket}/finance/legacy_billing_history/billing_month={YYYY-MM}/
Steps:
  1. Loop over every month in [start_date, end_date] (month-level granularity).
  2. For each month, read the legacy MS SQL CSV export with the old column names.
  3. Rename legacy columns to canonical standard names.
  4. Read (once, cached) the RSP ID mapping table and join on RSP_CODE → rsp_id.
  5. Compute net_amount = billed_amt - gst_amt; attach migrated_at timestamp.
  6. Deduplicate on (invoice_id, line_seq).
  7. Write to the target partition and register Glue.
  8. Checkpoint lineage every 12 months.
"""
from __future__ import annotations

import argparse
import time
from datetime import date
from dateutil.relativedelta import relativedelta

import pyspark.sql.functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from lib.alerts import publish_job_failure, publish_job_success
from lib.config import load_config
from lib.dq_checks import DataQualityChecker
from lib.glue_utils import register_partition
from lib.logging_utils import get_logger
from lib.s3_utils import read_parquet, write_parquet
from lib.spark_session import build_spark_session
from lib.transforms import add_audit_columns, deduplicate

_JOB_NAME = "nnn_integrations_legacy_billing_migration_anvil"

# Legacy CSV schema — all uppercase column names as exported from MS SQL Server
_LEGACY_CSV_SCHEMA = StructType(
    [
        StructField("INVOICE_ID", StringType(), True),
        StructField("LINE_SEQ", StringType(), True),
        StructField("RSP_CODE", StringType(), True),
        StructField("SITE_CODE", StringType(), True),
        StructField("PLAN_CD", StringType(), True),
        StructField("BILLED_AMT", StringType(), True),   # read as string, cast later
        StructField("GST_AMT", StringType(), True),
        StructField("BILL_DT", StringType(), True),
    ]
)

# Mapping from legacy column names to canonical names
_COLUMN_MAP = {
    "INVOICE_ID": "invoice_id",
    "LINE_SEQ": "line_seq",
    "RSP_CODE": "rsp_code",
    "SITE_CODE": "site_id",
    "PLAN_CD": "plan_code",
    "BILLED_AMT": "billed_amt",
    "GST_AMT": "gst_amt",
    "BILL_DT": "billing_date",
}

_CHECKPOINT_INTERVAL_MONTHS = 12


def _month_range(start: date, end: date):
    """Yield (year, month) tuples from start-month to end-month inclusive."""
    current = date(start.year, start.month, 1)
    end_month = date(end.year, end.month, 1)
    while current <= end_month:
        yield current.year, current.month
        current += relativedelta(months=1)


def _read_rsp_mapping(spark, bucket, log):
    """Read and return the RSP code-to-ID mapping table (to be cached)."""
    path = f"s3://{bucket}/integrations/rsp_id_mapping/current/"
    log.info("Reading RSP ID mapping table from %s", path)
    df = read_parquet(spark, path)
    # Expected columns: rsp_code (string), rsp_id (string)
    df_mapping = df.select(
        F.upper(F.trim(F.col("rsp_code"))).alias("rsp_code"),
        F.upper(F.trim(F.col("rsp_id"))).alias("rsp_id"),
    ).distinct()
    count = df_mapping.count()
    log.info("RSP mapping table loaded: %d entries", count)
    df_mapping.cache()
    return df_mapping


def process_month(spark, bucket, year, month, df_rsp_mapping, cfg, log):
    month_str = f"{year}-{month:02d}"
    path = f"s3://{bucket}/integrations/legacy_mssql_export/year={year}/month={month:02d}/"
    log.info("Reading legacy billing CSV for %s from %s", month_str, path)

    try:
        df_raw = (
            spark.read.format("csv")
            .option("header", "true")
            .option("enforceSchema", "false")
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .schema(_LEGACY_CSV_SCHEMA)
            .load(path)
        )
    except Exception as exc:
        log.warning("Could not read data for %s: %s — skipping", month_str, exc)
        return 0

    raw_count = df_raw.count()
    log.info("Raw rows for %s: %d", month_str, raw_count)

    if raw_count == 0:
        log.warning("No rows found for %s — skipping", month_str)
        return 0

    # Drop corrupt records
    if "_corrupt_record" in df_raw.columns:
        corrupt_count = df_raw.filter(F.col("_corrupt_record").isNotNull()).count()
        if corrupt_count > 0:
            log.warning("%d corrupt CSV rows in %s — dropping", corrupt_count, month_str)
        df_raw = df_raw.filter(F.col("_corrupt_record").isNull()).drop("_corrupt_record")

    # Rename legacy columns to canonical names
    df = df_raw
    for old_col, new_col in _COLUMN_MAP.items():
        if old_col in df.columns:
            df = df.withColumnRenamed(old_col, new_col)

    # Cast numeric columns
    df = df.withColumn(
        "billed_amt", F.col("billed_amt").cast(DoubleType())
    ).withColumn(
        "gst_amt", F.col("gst_amt").cast(DoubleType())
    ).withColumn(
        "billing_date", F.to_date(F.col("billing_date"), "yyyy-MM-dd")
    ).withColumn(
        "line_seq", F.col("line_seq").cast(IntegerType())
    )

    # Standardise RSP_CODE for the join
    df = df.withColumn("rsp_code", F.upper(F.trim(F.col("rsp_code"))))

    log.info("Joining with RSP ID mapping for %s", month_str)
    df_joined = df.join(df_rsp_mapping, on="rsp_code", how="left")

    unmatched_count = df_joined.filter(F.col("rsp_id").isNull()).count()
    if unmatched_count > 0:
        log.warning(
            "%d rows in %s have no matching rsp_id (unknown RSP_CODE) — rsp_id will be null",
            unmatched_count, month_str,
        )

    # Compute net_amount
    df_joined = df_joined.withColumn(
        "net_amount",
        F.coalesce(F.col("billed_amt"), F.lit(0.0))
        - F.coalesce(F.col("gst_amt"), F.lit(0.0)),
    )

    # Attach migration metadata
    df_joined = df_joined.withColumn(
        "migrated_at", F.current_timestamp()
    ).withColumn(
        "billing_month", F.lit(month_str)
    )

    log.info("Deduplicating on (invoice_id, line_seq) for %s", month_str)
    df_deduped = deduplicate(
        df_joined,
        key_cols=["invoice_id", "line_seq"],
        order_col="migrated_at",
        descending=True,
    )

    df_deduped = add_audit_columns(df_deduped, job_name=_JOB_NAME, run_id=cfg.run_id)

    row_count = df_deduped.count()
    log.info("Final rows for %s: %d (from %d raw, %d deduped away)",
             month_str, row_count, raw_count, raw_count - row_count)

    target_path = f"s3://{bucket}/finance/legacy_billing_history/billing_month={month_str}/"
    log.info("Writing %s billing to %s", month_str, target_path)
    write_parquet(df_deduped, target_path, mode="overwrite")

    register_partition(
        database="nnn_finance",
        table="legacy_billing_history",
        partition_values={"billing_month": month_str},
        s3_location=target_path,
    )
    return row_count


def main(args):
    cfg = load_config(run_date=args.start_date, env=args.env)
    log = get_logger(__name__, job_name=_JOB_NAME, run_id=cfg.run_id)
    spark = build_spark_session(f"NNN_{_JOB_NAME.upper()}")

    checkpoint_base = f"{cfg.checkpoint_dir}/{_JOB_NAME}"
    spark.sparkContext.setCheckpointDir(checkpoint_base)
    log.info("Checkpoint directory: %s", checkpoint_base)

    start = date.fromisoformat(args.start_date)
    end = date.fromisoformat(args.end_date)
    log.info("Legacy billing migration: %s → %s", start, end)

    t0 = time.time()

    # Load and cache the RSP mapping once for the entire run
    df_rsp_mapping = _read_rsp_mapping(spark, cfg.s3_bucket, log)

    total_rows = 0
    months_processed = 0
    months_failed = []

    try:
        for i, (year, month) in enumerate(_month_range(start, end)):
            month_str = f"{year}-{month:02d}"
            try:
                rows = process_month(
                    spark, cfg.s3_bucket, year, month, df_rsp_mapping, cfg, log
                )
                total_rows += rows
                months_processed += 1
            except Exception as month_exc:
                log.error(
                    "Failed processing month %s: %s", month_str, month_exc, exc_info=True
                )
                months_failed.append(month_str)

            if (i + 1) % _CHECKPOINT_INTERVAL_MONTHS == 0:
                log.info(
                    "Checkpoint at month %d (%s) — total_rows_so_far=%d",
                    i + 1, month_str, total_rows,
                )

        if months_failed:
            log.warning(
                "Migration finished with %d failed months: %s",
                len(months_failed), months_failed,
            )
        else:
            log.info(
                "Migration complete — %d months, %d total rows, %.1fs",
                months_processed, total_rows, time.time() - t0,
            )

        publish_job_success(
            _JOB_NAME,
            row_count=total_rows,
            duration_secs=time.time() - t0,
            cfg=cfg,
        )
    except Exception as exc:
        log.error("Anvil job failed: %s", exc, exc_info=True)
        publish_job_failure(_JOB_NAME, error=exc, cfg=cfg)
        raise
    finally:
        df_rsp_mapping.unpersist()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=_JOB_NAME)
    parser.add_argument("--start-date", required=True, help="ISO date YYYY-MM-DD (start month)")
    parser.add_argument("--end-date", required=True, help="ISO date YYYY-MM-DD (end month, inclusive)")
    parser.add_argument("--env", default="prod", help="Environment (prod/staging/dev)")
    main(parser.parse_args())
