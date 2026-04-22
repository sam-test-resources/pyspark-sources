"""
Owner:    nnn-data-engineering
Domain:   field_ops
Type:     Anvil
Schedule: On-demand (historical backfill)
SLA:      12 hours per full year range
Source:   s3://{bucket}/field_ops/legacy_export/{date}/
          s3://{bucket}/field_ops/servicenow_export/{date}/
Target:   s3://{bucket}/field_ops/fsa_unified/{date}/
Steps:
  1. Loop over every date in [start_date, end_date].
  2. For each date, read the legacy MS SQL export and the ServiceNow export.
  3. Rename legacy columns to the current canonical schema.
  4. Add a source_system marker to both DataFrames.
  5. Union the two DataFrames.
  6. Deduplicate on fsa_id, preferring ServiceNow records over legacy
     (deduplicate orders by source_system desc so "servicenow" > "legacy").
  7. Write unified output to the target partition and register Glue.
  8. Set checkpoint directory to recover from failures on very long ranges.
"""
from __future__ import annotations

import argparse
import time
from datetime import date, timedelta

import pyspark.sql.functions as F
from pyspark.sql.types import (
    BooleanType,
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
from lib.s3_utils import read_parquet, s3_partition_path, write_parquet
from lib.spark_session import build_spark_session
from lib.transforms import add_audit_columns, deduplicate

_JOB_NAME = "nnn_field_ops_history_backfill_anvil"

# Canonical schema used by the unified FSA table
_CANONICAL_SCHEMA = StructType(
    [
        StructField("fsa_id", StringType(), False),
        StructField("technician_id", StringType(), True),
        StructField("contractor_firm", StringType(), True),
        StructField("technology", StringType(), True),
        StructField("job_type", StringType(), True),
        StructField("scheduled_ts", TimestampType(), True),
        StructField("completed_ts", TimestampType(), True),
        StructField("outcome", StringType(), True),
        StructField("is_repeat_visit", BooleanType(), True),
        StructField("csg_breach", BooleanType(), True),
        StructField("source_system", StringType(), True),
    ]
)

# Mapping from legacy column names to canonical names
_LEGACY_COLUMN_MAP = {
    "FSA_NO": "fsa_id",
    "TECH_ID": "technician_id",
    "CONTRACTOR": "contractor_firm",
    "TECH_TYPE": "technology",
    "WORK_TYPE": "job_type",
    "SCHED_DT": "scheduled_ts",
    "COMPL_DT": "completed_ts",
    "JOB_OUTCOME": "outcome",
    "REVISIT_FLAG": "is_repeat_visit",
    "CSG_FLAG": "csg_breach",
}

# Checkpoint cadence — write checkpoint every N dates to limit lineage depth
_CHECKPOINT_INTERVAL_DAYS = 30


def _date_range(start: date, end: date):
    """Yield every date from start to end inclusive."""
    current = start
    while current <= end:
        yield current
        current += timedelta(days=1)


def _read_legacy(spark, bucket, dt_str, log):
    path = f"s3://{bucket}/field_ops/legacy_export/{dt_str}/"
    log.info("Reading legacy export from %s", path)
    try:
        df = read_parquet(spark, path)
    except Exception as exc:
        log.warning("Legacy export not found for %s: %s — skipping", dt_str, exc)
        return None

    # Rename legacy columns to canonical names
    for old_col, new_col in _LEGACY_COLUMN_MAP.items():
        if old_col in df.columns:
            df = df.withColumnRenamed(old_col, new_col)

    # Cast boolean columns that may arrive as 0/1 integers from SQL Server
    for bool_col in ("is_repeat_visit", "csg_breach"):
        if bool_col in df.columns:
            df = df.withColumn(bool_col, F.col(bool_col).cast(BooleanType()))

    df = df.withColumn("source_system", F.lit("legacy"))
    log.info("Legacy records for %s: %d rows", dt_str, df.count())
    return df


def _read_servicenow(spark, bucket, dt_str, log):
    path = f"s3://{bucket}/field_ops/servicenow_export/{dt_str}/"
    log.info("Reading ServiceNow export from %s", path)
    try:
        df = read_parquet(spark, path)
    except Exception as exc:
        log.warning("ServiceNow export not found for %s: %s — skipping", dt_str, exc)
        return None

    df = df.withColumn("source_system", F.lit("servicenow"))
    log.info("ServiceNow records for %s: %d rows", dt_str, df.count())
    return df


def _align_columns(df, schema: StructType):
    """Select only canonical columns, adding nulls for any missing ones."""
    canonical_cols = [field.name for field in schema.fields]
    select_exprs = []
    for col_name in canonical_cols:
        if col_name in df.columns:
            select_exprs.append(F.col(col_name))
        else:
            select_exprs.append(F.lit(None).cast(StringType()).alias(col_name))
    return df.select(select_exprs)


def process_date(spark, bucket, dt_str, cfg, log):
    df_legacy = _read_legacy(spark, bucket, dt_str, log)
    df_snow = _read_servicenow(spark, bucket, dt_str, log)

    if df_legacy is None and df_snow is None:
        log.warning("No data available for %s — skipping date", dt_str)
        return 0

    frames = []
    if df_legacy is not None:
        frames.append(_align_columns(df_legacy, _CANONICAL_SCHEMA))
    if df_snow is not None:
        frames.append(_align_columns(df_snow, _CANONICAL_SCHEMA))

    df_union = frames[0] if len(frames) == 1 else frames[0].unionByName(frames[1])

    # Deduplicate on fsa_id; "servicenow" sorts after "legacy" alphabetically
    # so ordering by source_system descending picks ServiceNow as the winner
    df_deduped = deduplicate(
        df_union,
        key_cols=["fsa_id"],
        order_col="source_system",
        descending=True,
    )

    df_deduped = df_deduped.withColumn("as_of_date", F.lit(dt_str))
    df_deduped = add_audit_columns(df_deduped, job_name=_JOB_NAME, run_id=cfg.run_id)

    row_count = df_deduped.count()
    log.info("Unified records for %s after dedup: %d", dt_str, row_count)

    target_path = f"s3://{bucket}/field_ops/fsa_unified/{dt_str}/"
    log.info("Writing to %s", target_path)
    write_parquet(df_deduped, target_path, mode="overwrite")

    register_partition(
        database="nnn_field_ops",
        table="fsa_unified",
        partition_values={"as_of_date": dt_str},
        s3_location=target_path,
    )
    return row_count


def main(args):
    cfg = load_config(run_date=args.start_date, env=args.env)
    log = get_logger(__name__, job_name=_JOB_NAME, run_id=cfg.run_id)
    spark = build_spark_session(f"NNN_{_JOB_NAME.upper()}")

    # Enable checkpointing to truncate lineage for long date ranges
    checkpoint_base = f"{cfg.checkpoint_dir}/{_JOB_NAME}"
    spark.sparkContext.setCheckpointDir(checkpoint_base)
    log.info("Checkpoint directory set to %s", checkpoint_base)

    start = date.fromisoformat(args.start_date)
    end = date.fromisoformat(args.end_date)
    log.info("Starting Anvil backfill from %s to %s", start, end)

    t0 = time.time()
    total_rows = 0
    dates_processed = 0
    dates_failed = []

    try:
        for i, dt in enumerate(_date_range(start, end)):
            dt_str = dt.isoformat()
            try:
                rows = process_date(spark, cfg.s3_bucket, dt_str, cfg, log)
                total_rows += rows
                dates_processed += 1
            except Exception as date_exc:
                log.error("Failed processing date %s: %s", dt_str, date_exc, exc_info=True)
                dates_failed.append(dt_str)

            # Clear plan cache periodically to bound memory growth across many partitions
            if (i + 1) % _CHECKPOINT_INTERVAL_DAYS == 0:
                log.info("Checkpoint interval reached after %d dates — clearing cache", i + 1)
                spark.catalog.clearCache()

        if dates_failed:
            log.warning(
                "Backfill completed with %d failed dates: %s",
                len(dates_failed),
                dates_failed,
            )
        else:
            log.info(
                "Backfill complete — %d dates processed, %d total rows, %.1fs",
                dates_processed,
                total_rows,
                time.time() - t0,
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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=_JOB_NAME)
    parser.add_argument("--start-date", required=True, help="ISO date YYYY-MM-DD")
    parser.add_argument("--end-date", required=True, help="ISO date YYYY-MM-DD")
    parser.add_argument("--env", default="prod", help="Environment (prod/staging/dev)")
    main(parser.parse_args())
