"""
Owner:    nnn-data-engineering
Domain:   infrastructure
Type:     Batch
Schedule: Hourly (or daily catch-up at 01:00 AEST)
SLA:      2 hours
Source:   s3://{bucket}/infrastructure/snmp_raw/run_date={run_date}/
Target:   s3://{bucket}/infrastructure/node_telemetry_hourly/run_date={run_date}/
Steps:
  1. Read SNMP raw JSON-lines for the run date.
  2. Parse ts_utc into a timestamp and truncate to the hour bucket.
  3. Aggregate per (node_id, site_id, technology, hour):
     avg cpu/mem, max error_rate, min availability_pct, sum rx/tx_gbps.
  4. Compute health_score = (avail*0.5) + ((1-error)*0.3) + ((1-cpu/100)*0.2).
  5. Assign health_status: CRITICAL (<0.7), DEGRADED (<0.9), HEALTHY.
  6. Data quality checks.
  7. Write to target partition and register Glue.
"""
from __future__ import annotations

import argparse
import time

import pyspark.sql.functions as F
from pyspark.sql.types import (
    DoubleType,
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
from lib.transforms import add_audit_columns

_JOB_NAME = "nnn_infrastructure_node_telemetry_aggregation_hourly"

_SNMP_SCHEMA = StructType(
    [
        StructField("node_id", StringType(), False),
        StructField("site_id", StringType(), True),
        StructField("technology", StringType(), True),
        StructField("ts_utc", StringType(), True),  # raw string from JSON
        StructField("cpu_pct", DoubleType(), True),
        StructField("mem_pct", DoubleType(), True),
        StructField("error_rate", DoubleType(), True),
        StructField("availability_pct", DoubleType(), True),
        StructField("rx_gbps", DoubleType(), True),
        StructField("tx_gbps", DoubleType(), True),
    ]
)

# Health score component weights
_W_AVAIL = 0.5
_W_ERROR = 0.3
_W_CPU = 0.2

# Health status thresholds
_CRITICAL_THRESHOLD = 0.70
_DEGRADED_THRESHOLD = 0.90


def extract(spark, cfg, log):
    source_path = s3_partition_path(cfg.s3_bucket, "infrastructure", "snmp_raw", cfg.run_date)
    log.info("Reading SNMP raw telemetry from %s", source_path)
    # The source files are newline-delimited JSON
    df = spark.read.schema(_SNMP_SCHEMA).json(source_path)
    count = df.count()
    log.info("Extracted %d raw SNMP telemetry records", count)
    return df


def transform(df_raw, cfg, log):
    log.info("Parsing ts_utc and computing hour bucket")

    df = df_raw.withColumn(
        "ts_parsed",
        F.to_timestamp(F.col("ts_utc"), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
    ).withColumn(
        "hour",
        F.date_trunc("hour", F.col("ts_parsed")),
    )

    # Clamp percentage values to [0, 100] to guard against sensor anomalies
    df = df.withColumn(
        "cpu_pct_safe", F.greatest(F.lit(0.0), F.least(F.lit(100.0), F.coalesce(F.col("cpu_pct"), F.lit(0.0))))
    ).withColumn(
        "mem_pct_safe", F.greatest(F.lit(0.0), F.least(F.lit(100.0), F.coalesce(F.col("mem_pct"), F.lit(0.0))))
    ).withColumn(
        "error_rate_safe", F.greatest(F.lit(0.0), F.least(F.lit(1.0), F.coalesce(F.col("error_rate"), F.lit(0.0))))
    ).withColumn(
        "availability_pct_safe", F.greatest(F.lit(0.0), F.least(F.lit(100.0), F.coalesce(F.col("availability_pct"), F.lit(100.0))))
    )

    log.info("Aggregating telemetry by node_id, site_id, technology, hour")
    df_agg = df.groupBy("node_id", "site_id", "technology", "hour").agg(
        F.avg("cpu_pct_safe").alias("avg_cpu_pct"),
        F.avg("mem_pct_safe").alias("avg_mem_pct"),
        F.max("error_rate_safe").alias("max_error_rate"),
        F.min("availability_pct_safe").alias("min_availability_pct"),
        F.sum("rx_gbps").alias("total_rx_gbps"),
        F.sum("tx_gbps").alias("total_tx_gbps"),
        F.count("*").alias("sample_count"),
    )

    log.info("Computing health_score")
    # availability_pct is 0-100; normalise to 0-1 for score
    df_agg = df_agg.withColumn(
        "avail_norm", F.col("min_availability_pct") / 100.0
    ).withColumn(
        "cpu_norm", F.col("avg_cpu_pct") / 100.0
    )

    df_agg = df_agg.withColumn(
        "health_score",
        (F.col("avail_norm") * F.lit(_W_AVAIL))
        + ((F.lit(1.0) - F.col("max_error_rate")) * F.lit(_W_ERROR))
        + ((F.lit(1.0) - F.col("cpu_norm")) * F.lit(_W_CPU)),
    )

    # Clamp health_score to [0, 1] to handle edge cases
    df_agg = df_agg.withColumn(
        "health_score",
        F.greatest(F.lit(0.0), F.least(F.lit(1.0), F.col("health_score"))),
    )

    log.info("Classifying health_status")
    df_agg = df_agg.withColumn(
        "health_status",
        F.when(F.col("health_score") < _CRITICAL_THRESHOLD, F.lit("CRITICAL"))
        .when(F.col("health_score") < _DEGRADED_THRESHOLD, F.lit("DEGRADED"))
        .otherwise(F.lit("HEALTHY")),
    )

    # Drop intermediate normalisation columns
    df_final = df_agg.drop("avail_norm", "cpu_norm")
    df_final = df_final.withColumn("run_date", F.lit(cfg.run_date))
    df_final = add_audit_columns(df_final, job_name=_JOB_NAME, run_id=cfg.run_id)

    row_count = df_final.count()
    log.info("Node telemetry hourly records produced: %d", row_count)

    # Summary stats for logging
    health_summary = (
        df_final.groupBy("health_status").count().collect()
    )
    for row in health_summary:
        log.info("  health_status=%s  count=%d", row["health_status"], row["count"])

    return df_final


def load(df, cfg, log):
    target_path = s3_partition_path(cfg.s3_bucket, "infrastructure", "node_telemetry_hourly", cfg.run_date)
    log.info("Writing node telemetry hourly data to %s", target_path)
    write_parquet(df, target_path, mode="overwrite")
    log.info("Registering Glue partition: nnn_infrastructure.node_telemetry_hourly")
    register_partition(
        database="nnn_infrastructure",
        table="node_telemetry_hourly",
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
            .expect_no_nulls(["node_id", "hour"])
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
