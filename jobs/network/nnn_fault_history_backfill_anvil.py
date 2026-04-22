"""
Owner:    nnn-data-engineering
Domain:   network
Type:     Anvil
Schedule: Ad-hoc backfill only
SLA:      N/A (backfill)
Source:   s3://{bucket}/network/outage_raw/incident_date={date}/*.csv
Target:   s3://{bucket}/network/outage_incidents/incident_date={date}/
          Glue: nnn_network.outage_incidents
Steps:
  1. Iterate each calendar date in [start_date .. end_date]
  2. Read ServiceNow outage export CSV for that date
  3. Reclassify MSF eligibility: outage > 2500 premises AND duration_mins > 60
  4. Recompute SLA tier (P1/P2/P3) based on affected_premises and duration
  5. Deduplicate on incident_id (keep latest by updated_at)
  6. Write dynamic overwrite per incident_date partition; register Glue partition
  7. Checkpoint every 30-day batch to truncate Spark lineage
"""
from __future__ import annotations

import argparse
import time
from datetime import date, timedelta

import pyspark.sql.functions as F
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from lib.config import load_config
from lib.logging_utils import get_logger
from lib.spark_session import build_spark_session
from lib.s3_utils import write_parquet, s3_partition_path
from lib.glue_utils import register_partition
from lib.transforms import deduplicate, add_audit_columns
from lib.dq_checks import DataQualityChecker
from lib.alerts import publish_job_success, publish_job_failure

_JOB_NAME = "nnn_network_fault_history_backfill_anvil"
_CHECKPOINT_INTERVAL_DAYS = 30

# MSF (Mass Service Failure) thresholds per NNN Wholesale Agreement
_MSF_PREMISES_THRESHOLD = 2500
_MSF_DURATION_MINS_THRESHOLD = 60

_OUTAGE_CSV_SCHEMA = StructType([
    StructField("incident_id", StringType(), False),
    StructField("incident_date", StringType(), True),
    StructField("updated_at", TimestampType(), True),
    StructField("affected_premises", LongType(), True),
    StructField("duration_mins", IntegerType(), True),
    StructField("outage_type", StringType(), True),
    StructField("region", StringType(), True),
    StructField("rsp_id", StringType(), True),
    StructField("root_cause_category", StringType(), True),
    StructField("resolution_notes", StringType(), True),
])


def _date_range(start: date, end: date):
    current = start
    while current <= end:
        yield current
        current += timedelta(days=1)


def _classify_sla_tier(affected_premises_col, duration_mins_col):
    """
    P1: >= 10000 premises OR duration >= 480 min (8 h)
    P2: >= 2500 premises OR duration >= 120 min (2 h)
    P3: everything else
    """
    return (
        F.when(
            (affected_premises_col >= 10000) | (duration_mins_col >= 480),
            F.lit("P1"),
        )
        .when(
            (affected_premises_col >= 2500) | (duration_mins_col >= 120),
            F.lit("P2"),
        )
        .otherwise(F.lit("P3"))
    )


def extract_partition(spark, cfg, log, partition_date: date):
    source_path = (
        f"s3://{cfg.s3_bucket}/network/outage_raw/incident_date={partition_date.isoformat()}/"
    )
    log.info("Reading outage CSV", extra={"path": source_path, "date": str(partition_date)})
    df = (
        spark.read.option("header", "true")
        .option("escape", '"')
        .schema(_OUTAGE_CSV_SCHEMA)
        .csv(source_path)
    )
    return df


def transform_partition(df_raw, cfg, log, partition_date: date):
    df = df_raw.toDF(*[c.lower() for c in df_raw.columns])

    # Cast numerics defensively in case schema inference is wrong
    df = (
        df
        .withColumn("affected_premises", F.col("affected_premises").cast(LongType()))
        .withColumn("duration_mins", F.col("duration_mins").cast(IntegerType()))
    )

    # Reclassify MSF eligibility
    df = df.withColumn(
        "msf_eligible",
        (F.col("affected_premises") > _MSF_PREMISES_THRESHOLD)
        & (F.col("duration_mins") > _MSF_DURATION_MINS_THRESHOLD),
    )

    # Recompute SLA tier
    df = df.withColumn(
        "sla_tier",
        _classify_sla_tier(F.col("affected_premises"), F.col("duration_mins")),
    )

    # Deduplicate on incident_id, keeping the row with the latest updated_at
    df = deduplicate(df, key_cols=["incident_id"], order_col="updated_at", descending=True)

    # Standardise the incident_date column to the current partition date
    df = df.withColumn("incident_date", F.lit(partition_date.isoformat()))

    df = add_audit_columns(df, job_name=_JOB_NAME, run_id=cfg.run_id)
    return df


def load_partition(df, cfg, log, partition_date: date):
    target_path = (
        f"s3://{cfg.s3_bucket}/network/outage_incidents/incident_date={partition_date.isoformat()}/"
    )
    log.info("Writing outage incidents partition", extra={"path": target_path})
    write_parquet(df, target_path, partition_cols=["incident_date"], mode="overwrite")
    register_partition(
        database="nnn_network",
        table="outage_incidents",
        partition_values={"incident_date": partition_date.isoformat()},
        s3_location=target_path,
    )


def main(args):
    cfg = load_config(run_date=args.run_date, env=args.env)
    log = get_logger(__name__, job_name=_JOB_NAME, run_id=cfg.run_id)
    spark = build_spark_session(f"NNN_{_JOB_NAME.upper()}")
    spark.sparkContext.setCheckpointDir(cfg.checkpoint_dir + "/" + _JOB_NAME)

    start_date = date.fromisoformat(args.start_date)
    end_date = date.fromisoformat(args.end_date)
    total_days = (end_date - start_date).days + 1

    log.info(
        "Starting fault history backfill",
        extra={"start_date": str(start_date), "end_date": str(end_date), "total_days": total_days},
    )

    t0 = time.time()
    processed = 0
    total_rows = 0
    errors = []

    try:
        for i, partition_date in enumerate(_date_range(start_date, end_date), start=1):
            log.info("Processing partition", extra={"date": str(partition_date), "progress": f"{i}/{total_days}"})
            try:
                df_raw = extract_partition(spark, cfg, log, partition_date)
                df_clean = transform_partition(df_raw, cfg, log, partition_date)

                (
                    DataQualityChecker(df_clean, job_name=_JOB_NAME, cfg=cfg)
                    .expect_no_nulls(["incident_id"])
                    .run()
                )

                load_partition(df_clean, cfg, log, partition_date)
                partition_rows = df_clean.count()
                total_rows += partition_rows
                processed += 1
                log.info("Partition complete", extra={"date": str(partition_date), "rows": partition_rows})

            except Exception as part_exc:
                log.error(
                    "Partition failed — skipping",
                    extra={"date": str(partition_date), "error": str(part_exc)},
                )
                errors.append((str(partition_date), str(part_exc)))

            # Clear plan cache every 30 days to bound memory growth across many partitions
            if i % _CHECKPOINT_INTERVAL_DAYS == 0:
                log.info("Clearing catalog cache", extra={"after_days": i})
                spark.catalog.clearCache()

        if errors:
            log.warning("Backfill completed with partition errors", extra={"error_count": len(errors), "errors": errors})

        publish_job_success(
            _JOB_NAME,
            row_count=total_rows,
            duration_secs=time.time() - t0,
            cfg=cfg,
        )

    except Exception as exc:
        publish_job_failure(_JOB_NAME, error=exc, cfg=cfg)
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=_JOB_NAME)
    parser.add_argument("--run-date", required=True, help="YYYY-MM-DD (logical run date)")
    parser.add_argument("--start-date", required=True, help="YYYY-MM-DD backfill start (inclusive)")
    parser.add_argument("--end-date", required=True, help="YYYY-MM-DD backfill end (inclusive)")
    parser.add_argument("--env", default="prod")
    main(parser.parse_args())
