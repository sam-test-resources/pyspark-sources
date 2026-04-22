"""
Owner:    nnn-data-engineering
Domain:   field_ops
Type:     Batch
Schedule: Weekly, Monday 06:00 AEST
SLA:      4 hours
Source:   s3://{bucket}/field_ops/fsa_completed/run_date={run_date}/
Target:   s3://{bucket}/field_ops/technician_performance_weekly/run_date={run_date}/
Steps:
  1. Read FSA completed records for the run date.
  2. Derive run_week from run_date (ISO week).
  3. Compute per-technician weekly KPIs: job_count, first_time_fix_rate,
     repeat_visit_rate, avg_duration_mins, csg_breach_count, csg_exposure_aud.
  4. Assign performance_tier (GOLD / SILVER / BRONZE) based on first_time_fix_rate.
  5. Data quality checks.
  6. Write to target partition and register Glue.
"""
from __future__ import annotations

import argparse
import time

import pyspark.sql.functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
    BooleanType,
)

from lib.alerts import publish_job_failure, publish_job_success
from lib.config import load_config
from lib.dq_checks import DataQualityChecker
from lib.glue_utils import register_partition
from lib.logging_utils import get_logger
from lib.s3_utils import read_parquet, s3_partition_path, write_parquet
from lib.spark_session import build_spark_session

_JOB_NAME = "nnn_field_ops_fsa_technician_performance_weekly"

_FSA_SCHEMA = StructType(
    [
        StructField("fsa_id", StringType(), False),
        StructField("technician_id", StringType(), False),
        StructField("contractor_firm", StringType(), True),
        StructField("technology", StringType(), True),
        StructField("job_type", StringType(), True),
        StructField("scheduled_ts", TimestampType(), True),
        StructField("completed_ts", TimestampType(), True),
        StructField("outcome", StringType(), True),
        StructField("is_repeat_visit", BooleanType(), True),
        StructField("csg_breach", BooleanType(), True),
    ]
)

# CSG financial exposure per breach (AUD)
_CSG_PENALTY_AUD = 25.0

# First-time-fix rate thresholds for performance tiers
_GOLD_THRESHOLD = 0.90
_SILVER_THRESHOLD = 0.75


def extract(spark, cfg, log):
    source_path = s3_partition_path(cfg.s3_bucket, "field_ops", "fsa_completed", cfg.run_date)
    log.info("Reading FSA completed records from %s", source_path)
    df = read_parquet(spark, source_path, schema=_FSA_SCHEMA)
    row_count = df.count()
    log.info("Extracted %d raw FSA records", row_count)
    return df


def transform(df_raw, cfg, log):
    log.info("Computing run_week from run_date column or cfg.run_date")

    # Derive the ISO week label for the run date so all records in this
    # batch share the same week key even if the source contains stray dates.
    run_week_str = (
        cfg.run_date[:4]  # YYYY
        + "-W"
        + str(
            __import__("datetime").date.fromisoformat(cfg.run_date).isocalendar()[1]
        ).zfill(2)
    )
    log.info("run_week = %s", run_week_str)

    df = df_raw.withColumn("run_week", F.lit(run_week_str))

    # Duration in minutes between scheduled start and completion
    df = df.withColumn(
        "duration_mins",
        F.when(
            F.col("completed_ts").isNotNull() & F.col("scheduled_ts").isNotNull(),
            (
                F.unix_timestamp("completed_ts") - F.unix_timestamp("scheduled_ts")
            ).cast(DoubleType())
            / 60.0,
        ).otherwise(F.lit(None).cast(DoubleType())),
    )

    # Boolean flags as integers for aggregation
    df = df.withColumn(
        "is_first_time_fix",
        (F.col("outcome") == "COMPLETED") & (~F.col("is_repeat_visit")),
    ).withColumn(
        "is_repeat_int", F.col("is_repeat_visit").cast(IntegerType())
    ).withColumn(
        "is_csg_breach_int", F.col("csg_breach").cast(IntegerType())
    ).withColumn(
        "is_ftf_int",
        F.col("is_first_time_fix").cast(IntegerType()),
    )

    log.info("Aggregating KPIs by technician_id, contractor_firm, run_week")

    df_agg = df.groupBy("technician_id", "contractor_firm", "run_week").agg(
        F.count("fsa_id").alias("job_count"),
        F.sum("is_ftf_int").alias("first_time_fix_jobs"),
        F.sum("is_repeat_int").alias("repeat_visit_jobs"),
        F.avg("duration_mins").alias("avg_duration_mins"),
        F.sum("is_csg_breach_int").alias("csg_breach_count"),
    )

    # Derived rates — guard against zero division
    df_agg = df_agg.withColumn(
        "first_time_fix_rate",
        F.when(
            F.col("job_count") > 0,
            F.col("first_time_fix_jobs").cast(DoubleType()) / F.col("job_count").cast(DoubleType()),
        ).otherwise(F.lit(0.0)),
    ).withColumn(
        "repeat_visit_rate",
        F.when(
            F.col("job_count") > 0,
            F.col("repeat_visit_jobs").cast(DoubleType()) / F.col("job_count").cast(DoubleType()),
        ).otherwise(F.lit(0.0)),
    ).withColumn(
        "csg_exposure_aud",
        F.col("csg_breach_count").cast(DoubleType()) * F.lit(_CSG_PENALTY_AUD),
    )

    # Performance tier classification
    df_agg = df_agg.withColumn(
        "performance_tier",
        F.when(F.col("first_time_fix_rate") > _GOLD_THRESHOLD, F.lit("GOLD"))
        .when(F.col("first_time_fix_rate") > _SILVER_THRESHOLD, F.lit("SILVER"))
        .otherwise(F.lit("BRONZE")),
    )

    # Attach run_date for partitioning
    df_agg = df_agg.withColumn("run_date", F.lit(cfg.run_date))

    # Drop intermediate columns not needed downstream
    df_final = df_agg.drop("first_time_fix_jobs", "repeat_visit_jobs")

    log.info(
        "Transformation complete — %d technician-week records produced",
        df_final.count(),
    )
    return df_final


def load(df, cfg, log):
    target_path = s3_partition_path(cfg.s3_bucket, "field_ops", "technician_performance_weekly", cfg.run_date)
    log.info("Writing technician performance data to %s", target_path)
    write_parquet(df, target_path, mode="overwrite")
    log.info("Registering Glue partition: nnn_field_ops.technician_performance_weekly")
    register_partition(
        database="nnn_field_ops",
        table="technician_performance_weekly",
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
            .expect_no_nulls(["technician_id", "contractor_firm"])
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
