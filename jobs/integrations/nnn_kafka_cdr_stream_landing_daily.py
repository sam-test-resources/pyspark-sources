"""
Owner:    nnn-data-engineering
Domain:   integrations
Type:     Batch
Schedule: Daily 01:00 AEST (processes prior day's Kinesis Firehose CDR dump)
SLA:      3 hours
Source:   s3://{bucket}/integrations/kinesis_firehose_cdr/run_date={run_date}/
Target:   s3://{bucket}/network/cdr_daily/run_date={run_date}/
Steps:
  1. Read newline-delimited JSON CDR events for the run date.
  2. Parse start_ts and end_ts; compute duration_secs and total_gb.
  3. Classify session_type: SHORT (<60s), NORMAL (60-3600s), LONG (>3600s).
  4. Deduplicate on session_id (keep first occurrence by start_ts).
  5. Produce two outputs:
     a. Session-level detail (deduplicated).
     b. Summary grouped by service_id, technology, session_date:
        count, sum(total_gb), avg(duration_secs).
  6. Data quality checks on the summary DataFrame.
  7. Write summary to target partition and register Glue.
"""
from __future__ import annotations

import argparse
import time

import pyspark.sql.functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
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

_JOB_NAME = "nnn_integrations_kafka_cdr_stream_landing_daily"

_CDR_SCHEMA = StructType(
    [
        StructField("session_id", StringType(), False),
        StructField("service_id", StringType(), True),
        StructField("technology", StringType(), True),
        StructField("start_ts", StringType(), True),    # ISO-8601 string from JSON
        StructField("end_ts", StringType(), True),
        StructField("bytes_down", LongType(), True),
        StructField("bytes_up", LongType(), True),
        StructField("termination_reason", StringType(), True),
    ]
)

_BYTES_PER_GB = 1_000_000_000.0

# Session duration thresholds in seconds
_SHORT_THRESHOLD_SECS = 60
_LONG_THRESHOLD_SECS = 3600


def extract(spark, cfg, log):
    source_path = s3_partition_path(cfg.s3_bucket, "integrations", "kinesis_firehose_cdr", cfg.run_date)
    log.info("Reading CDR events from Kinesis Firehose landing at %s", source_path)
    df = spark.read.schema(_CDR_SCHEMA).json(source_path)
    count = df.count()
    log.info("Extracted %d raw CDR event records", count)
    return df


def transform(df_raw, cfg, log):
    log.info("Parsing timestamps and computing session metrics")

    df = df_raw.withColumn(
        "start_ts_parsed",
        F.to_timestamp(F.col("start_ts"), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
    ).withColumn(
        "end_ts_parsed",
        F.to_timestamp(F.col("end_ts"), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
    )

    # Duration in seconds; guard against negative values (clock skew)
    df = df.withColumn(
        "duration_secs",
        F.greatest(
            F.lit(0L),
            (F.unix_timestamp("end_ts_parsed") - F.unix_timestamp("start_ts_parsed")),
        ).cast(LongType()),
    )

    # Total data volume in gigabytes
    df = df.withColumn(
        "bytes_down_safe", F.coalesce(F.col("bytes_down"), F.lit(0L))
    ).withColumn(
        "bytes_up_safe", F.coalesce(F.col("bytes_up"), F.lit(0L))
    ).withColumn(
        "total_gb",
        (F.col("bytes_down_safe") + F.col("bytes_up_safe")).cast(DoubleType())
        / F.lit(_BYTES_PER_GB),
    )

    log.info("Classifying session_type")
    df = df.withColumn(
        "session_type",
        F.when(F.col("duration_secs") < _SHORT_THRESHOLD_SECS, F.lit("SHORT"))
        .when(F.col("duration_secs") <= _LONG_THRESHOLD_SECS, F.lit("NORMAL"))
        .otherwise(F.lit("LONG")),
    )

    # Derive session_date from the start timestamp for partitioning
    df = df.withColumn(
        "session_date", F.to_date(F.col("start_ts_parsed"))
    )

    log.info("Deduplicating on session_id (prefer earliest start_ts)")
    df_deduped = deduplicate(
        df,
        key_cols=["session_id"],
        order_col="start_ts_parsed",
        descending=False,   # ascending → first (earliest) record wins
    )

    dedup_count = df_deduped.count()
    dup_count = df_raw.count() - dedup_count
    log.info(
        "After dedup: %d unique sessions (%d duplicates removed)", dedup_count, dup_count
    )

    log.info("Building summary aggregate by service_id, technology, session_date")
    df_summary = df_deduped.groupBy("service_id", "technology", "session_date").agg(
        F.count("session_id").alias("session_count"),
        F.sum("total_gb").alias("total_gb"),
        F.avg("duration_secs").alias("avg_duration_secs"),
        F.sum("bytes_down_safe").alias("total_bytes_down"),
        F.sum("bytes_up_safe").alias("total_bytes_up"),
        F.count(F.when(F.col("session_type") == "SHORT", 1)).alias("short_session_count"),
        F.count(F.when(F.col("session_type") == "NORMAL", 1)).alias("normal_session_count"),
        F.count(F.when(F.col("session_type") == "LONG", 1)).alias("long_session_count"),
        F.count(F.when(
            F.col("termination_reason") == "ABNORMAL", 1
        )).alias("abnormal_termination_count"),
    )

    df_summary = df_summary.withColumn("run_date", F.lit(cfg.run_date))
    df_summary = add_audit_columns(df_summary, job_name=_JOB_NAME, run_id=cfg.run_id)

    summary_count = df_summary.count()
    log.info("CDR daily summary rows: %d", summary_count)

    # Technology breakdown log
    tech_stats = df_deduped.groupBy("technology").agg(
        F.count("session_id").alias("sessions"),
        F.sum("total_gb").alias("total_gb"),
    ).collect()
    for row in tech_stats:
        log.info(
            "  technology=%-10s  sessions=%d  total_gb=%.2f",
            row["technology"],
            row["sessions"],
            row["total_gb"] or 0.0,
        )

    return df_summary


def load(df, cfg, log):
    target_path = s3_partition_path(cfg.s3_bucket, "network", "cdr_daily", cfg.run_date)
    log.info("Writing CDR daily summary to %s", target_path)
    write_parquet(df, target_path, mode="overwrite")
    log.info("Registering Glue partition: nnn_network.cdr_daily")
    register_partition(
        database="nnn_network",
        table="cdr_daily",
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
            .expect_no_nulls(["session_id", "service_id"])
            .expect_unique(["session_id"])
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
