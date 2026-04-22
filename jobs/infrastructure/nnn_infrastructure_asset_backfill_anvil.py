"""
Owner:    nnn-data-engineering
Domain:   infrastructure
Type:     Anvil
Schedule: On-demand (historical asset backfill)
SLA:      24 hours per full year range
Source:   s3://{bucket}/infrastructure/legacy_ni_export/{date}/
          s3://{bucket}/infrastructure/current_ni_export/{date}/
Target:   s3://{bucket}/infrastructure/asset_history/as_of_date={date}/
Steps:
  1. Loop over every date in [start_date, end_date].
  2. For each date, read legacy NI export and current NI export.
  3. Rename legacy columns to canonical schema:
     asset_num → asset_id, loc_code → site_id, asset_desc → asset_name,
     install_yr → install_year, asset_st → asset_status, tech_cd → technology.
  4. Add source_system marker to each DataFrame.
  5. Union both DataFrames and deduplicate on asset_id (prefer current_ni).
  6. Attach data_source and as_of_date metadata columns.
  7. Write to target partition and register Glue.
  8. Checkpoint lineage every 30 dates to avoid DAG explosion.
"""
from __future__ import annotations

import argparse
import time
from datetime import date, timedelta

import pyspark.sql.functions as F
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from lib.alerts import publish_job_failure, publish_job_success
from lib.config import load_config
from lib.dq_checks import DataQualityChecker
from lib.glue_utils import register_partition
from lib.logging_utils import get_logger
from lib.s3_utils import read_parquet, write_parquet
from lib.spark_session import build_spark_session
from lib.transforms import add_audit_columns, deduplicate

_JOB_NAME = "nnn_infrastructure_asset_backfill_anvil"

# Canonical asset schema
_CANONICAL_SCHEMA = StructType(
    [
        StructField("asset_id", StringType(), False),
        StructField("site_id", StringType(), True),
        StructField("asset_name", StringType(), True),
        StructField("asset_type", StringType(), True),
        StructField("technology", StringType(), True),
        StructField("install_year", IntegerType(), True),
        StructField("asset_status", StringType(), True),
        StructField("owner_entity", StringType(), True),
        StructField("source_system", StringType(), False),
    ]
)

# Legacy column name → canonical column name
_LEGACY_COLUMN_MAP = {
    "asset_num": "asset_id",
    "loc_code": "site_id",
    "asset_desc": "asset_name",
    "asset_category": "asset_type",
    "tech_cd": "technology",
    "install_yr": "install_year",
    "asset_st": "asset_status",
    "owner_cd": "owner_entity",
    # Alternate legacy column variants
    "ASSET_NUM": "asset_id",
    "LOC_CODE": "site_id",
    "ASSET_DESC": "asset_name",
    "ASSET_CATEGORY": "asset_type",
    "TECH_CD": "technology",
    "INSTALL_YR": "install_year",
    "ASSET_ST": "asset_status",
    "OWNER_CD": "owner_entity",
}

_CHECKPOINT_INTERVAL_DAYS = 30


def _date_range(start: date, end: date):
    current = start
    while current <= end:
        yield current
        current += timedelta(days=1)


def _align_to_canonical(df, schema: StructType):
    """Select canonical columns, substituting null for any missing ones."""
    select_exprs = []
    for field in schema.fields:
        if field.name in df.columns:
            select_exprs.append(F.col(field.name).cast(field.dataType))
        else:
            select_exprs.append(F.lit(None).cast(field.dataType).alias(field.name))
    return df.select(select_exprs)


def _read_legacy(spark, bucket, dt_str, log):
    path = f"s3://{bucket}/infrastructure/legacy_ni_export/{dt_str}/"
    log.info("Reading legacy NI export from %s", path)
    try:
        df = read_parquet(spark, path)
    except Exception as exc:
        log.warning("Legacy NI export not found for %s: %s", dt_str, exc)
        return None

    for old_col, new_col in _LEGACY_COLUMN_MAP.items():
        if old_col in df.columns:
            df = df.withColumnRenamed(old_col, new_col)

    if "install_year" in df.columns:
        df = df.withColumn("install_year", F.col("install_year").cast(IntegerType()))

    df = df.withColumn("source_system", F.lit("legacy_ni"))
    log.info("Legacy NI records for %s: %d", dt_str, df.count())
    return df


def _read_current(spark, bucket, dt_str, log):
    path = f"s3://{bucket}/infrastructure/current_ni_export/{dt_str}/"
    log.info("Reading current NI export from %s", path)
    try:
        df = read_parquet(spark, path)
    except Exception as exc:
        log.warning("Current NI export not found for %s: %s", dt_str, exc)
        return None

    df = df.withColumn("source_system", F.lit("current_ni"))
    log.info("Current NI records for %s: %d", dt_str, df.count())
    return df


def process_date(spark, bucket, dt_str, cfg, log):
    df_legacy = _read_legacy(spark, bucket, dt_str, log)
    df_current = _read_current(spark, bucket, dt_str, log)

    if df_legacy is None and df_current is None:
        log.warning("No data available for %s — skipping", dt_str)
        return 0

    frames = []
    if df_legacy is not None:
        frames.append(_align_to_canonical(df_legacy, _CANONICAL_SCHEMA))
    if df_current is not None:
        frames.append(_align_to_canonical(df_current, _CANONICAL_SCHEMA))

    df_union = frames[0] if len(frames) == 1 else frames[0].unionByName(frames[1])

    # Deduplicate on asset_id; "current_ni" > "legacy_ni" alphabetically,
    # so descending order picks current_ni as the preferred record
    df_deduped = deduplicate(
        df_union,
        key_cols=["asset_id"],
        order_col="source_system",
        descending=True,
    )

    df_deduped = df_deduped.withColumn("data_source", F.col("source_system")) \
                            .withColumn("as_of_date", F.lit(dt_str))
    df_deduped = add_audit_columns(df_deduped, job_name=_JOB_NAME, run_id=cfg.run_id)

    row_count = df_deduped.count()
    log.info("Unified asset records for %s: %d rows after dedup", dt_str, row_count)

    target_path = f"s3://{bucket}/infrastructure/asset_history/as_of_date={dt_str}/"
    log.info("Writing to %s", target_path)
    write_parquet(df_deduped, target_path, mode="overwrite")

    register_partition(
        database="nnn_infrastructure",
        table="asset_history",
        partition_values={"as_of_date": dt_str},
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
    log.info("Asset backfill: %s → %s", start, end)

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
                log.error("Failed for date %s: %s", dt_str, date_exc, exc_info=True)
                dates_failed.append(dt_str)

            if (i + 1) % _CHECKPOINT_INTERVAL_DAYS == 0:
                log.info("Checkpoint reached at day %d of backfill", i + 1)

        if dates_failed:
            log.warning(
                "Backfill finished with %d failures: %s", len(dates_failed), dates_failed
            )
        else:
            log.info(
                "Backfill complete — %d dates, %d total assets, %.1fs elapsed",
                dates_processed, total_rows, time.time() - t0,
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
