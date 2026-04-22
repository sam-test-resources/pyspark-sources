"""
Owner:    nnn-data-engineering
Domain:   network
Type:     Batch
Schedule: Daily at 06:00 AEST (20:00 UTC previous day)
SLA:      3 hours
Source:   s3://{bucket}/network/cvc_raw/run_date={run_date}/
Target:   s3://{bucket}/network/cvc_throughput_daily/run_date={run_date}/
          Glue: nnn_network.cvc_throughput_daily
Steps:
  1. Read raw CVC throughput Parquet for run_date partition
  2. Cast and validate gbps column; drop corrupt records
  3. Group by poi_id, rsp_id, run_date; compute sum/avg/peak/p95 and congestion_hours
  4. Add audit columns and write partitioned Parquet
  5. Register Glue partition
"""
from __future__ import annotations

import argparse
import time

import pyspark.sql.functions as F
from pyspark.sql.types import DoubleType, StringType, TimestampType

from lib.config import load_config
from lib.logging_utils import get_logger
from lib.spark_session import build_spark_session
from lib.s3_utils import read_parquet, write_parquet, s3_partition_path
from lib.glue_utils import register_partition
from lib.transforms import add_audit_columns
from lib.dq_checks import DataQualityChecker
from lib.alerts import publish_job_success, publish_job_failure

_JOB_NAME = "nnn_network_cvc_throughput_aggregation_daily"

# Congestion threshold in Gbps — CVC is considered congested above this level
_CONGESTION_THRESHOLD_GBPS = 0.85


def extract(spark, cfg, log):
    source_path = s3_partition_path(cfg.s3_bucket, "network", "cvc_raw", cfg.run_date)
    log.info("Reading raw CVC throughput", extra={"path": source_path})
    df = read_parquet(spark, source_path)
    log.info("Raw CVC rows loaded", extra={"row_count": df.count()})
    return df


def transform(df_raw, cfg, log):
    log.info("Casting and cleaning raw throughput data")

    # Normalise column names to lowercase
    df = df_raw.toDF(*[c.lower() for c in df_raw.columns])

    # Cast core columns; null-out unparseable numeric values
    df = (
        df
        .withColumn("gbps", df["gbps"].cast(DoubleType()))
        .withColumn("poi_id", df["poi_id"].cast(StringType()))
        .withColumn("rsp_id", df["rsp_id"].cast(StringType()))
        .withColumn("interval_ts", df["interval_ts"].cast(TimestampType()))
    )

    # Drop records where gbps is null or negative (corrupt telemetry)
    before = df.count()
    df = df.filter(F.col("gbps").isNotNull() & (F.col("gbps") >= 0.0))
    after = df.count()
    dropped = before - after
    if dropped > 0:
        log.warning("Dropped corrupt throughput records", extra={"dropped": dropped})

    # Per poi_id + rsp_id aggregation
    log.info("Aggregating throughput metrics per POI / RSP")
    agg_df = df.groupBy("poi_id", "rsp_id").agg(
        F.sum("gbps").alias("sum_gbps"),
        F.avg("gbps").alias("avg_gbps"),
        F.max("gbps").alias("peak_gbps"),
        F.count(F.when(F.col("gbps") > _CONGESTION_THRESHOLD_GBPS, True)).alias("congestion_hours"),
        F.count("*").alias("sample_count"),
    )

    # p95 requires a separate approxQuantile pass — compute per group and join back
    # Collect quantile over full dataset per (poi_id, rsp_id) using approx_percentile
    p95_df = df.groupBy("poi_id", "rsp_id").agg(
        F.expr("percentile_approx(gbps, 0.95)").alias("p95_gbps")
    )

    result_df = agg_df.join(p95_df, on=["poi_id", "rsp_id"], how="left")

    # Attach the run_date partition key
    result_df = result_df.withColumn("run_date", F.lit(cfg.run_date))

    # Round float metrics to 6 dp for storage efficiency
    for col_name in ("sum_gbps", "avg_gbps", "peak_gbps", "p95_gbps"):
        result_df = result_df.withColumn(col_name, F.round(F.col(col_name), 6))

    result_df = add_audit_columns(result_df, job_name=_JOB_NAME, run_id=cfg.run_id)

    log.info("Aggregation complete", extra={"output_rows": result_df.count()})
    return result_df


def load(df, cfg, log):
    target_path = s3_partition_path(cfg.s3_bucket, "network", "cvc_throughput_daily", cfg.run_date)
    log.info("Writing CVC throughput daily aggregates", extra={"path": target_path})
    write_parquet(df, target_path, partition_cols=["run_date"])
    register_partition(
        database="nnn_network",
        table="cvc_throughput_daily",
        partition_values={"run_date": cfg.run_date},
        s3_location=target_path,
    )
    log.info("Glue partition registered", extra={"run_date": cfg.run_date})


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
            .expect_row_count(min_rows=500)
            .expect_no_nulls(["poi_id", "rsp_id"])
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
        publish_job_failure(_JOB_NAME, error=exc, cfg=cfg)
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=_JOB_NAME)
    parser.add_argument("--run-date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--env", default="prod")
    main(parser.parse_args())
