"""
Owner:    nnn-data-engineering
Domain:   infrastructure
Type:     Batch
Schedule: Weekly, Sunday 03:00 AEST
SLA:      3 hours
Source:   s3://{bucket}/infrastructure/pon_splitter_inventory/current/
          s3://{bucket}/infrastructure/port_assignments/run_date={run_date}/
Target:   s3://{bucket}/infrastructure/pon_splitter_utilisation/run_date={run_date}/
Steps:
  1. Read PON splitter inventory (static reference data).
  2. Read port assignments for the run date.
  3. Compute active_ports (status == ACTIVE) per splitter.
  4. Join inventory and aggregated assignments on splitter_id.
  5. Compute utilisation_pct = active_ports / port_count.
  6. Classify thermal status: HOT (>90%), WARM (>70%), COLD (<=70%).
  7. Assign remediation_priority: 1=HOT, 2=WARM, 3=COLD.
  8. Data quality checks.
  9. Write to target partition and register Glue.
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
)

from lib.alerts import publish_job_failure, publish_job_success
from lib.config import load_config
from lib.dq_checks import DataQualityChecker
from lib.glue_utils import register_partition
from lib.logging_utils import get_logger
from lib.s3_utils import read_parquet, s3_partition_path, write_parquet
from lib.spark_session import build_spark_session
from lib.transforms import add_audit_columns

_JOB_NAME = "nnn_infrastructure_pon_splitter_utilisation_weekly"

_INVENTORY_SCHEMA = StructType(
    [
        StructField("splitter_id", StringType(), False),
        StructField("distribution_area", StringType(), True),
        StructField("port_count", IntegerType(), False),
        StructField("technology", StringType(), True),
    ]
)

_ASSIGNMENTS_SCHEMA = StructType(
    [
        StructField("splitter_id", StringType(), False),
        StructField("port_id", StringType(), False),
        StructField("service_id", StringType(), True),
        StructField("assigned_ts", TimestampType(), True),
        StructField("status", StringType(), True),
    ]
)

# Utilisation thresholds
_HOT_THRESHOLD = 0.90
_WARM_THRESHOLD = 0.70


def extract(spark, cfg, log):
    inventory_path = f"s3://{cfg.s3_bucket}/infrastructure/pon_splitter_inventory/current/"
    log.info("Reading PON splitter inventory from %s", inventory_path)
    df_inventory = read_parquet(spark, inventory_path, schema=_INVENTORY_SCHEMA)
    inv_count = df_inventory.count()
    log.info("Inventory rows: %d splitters", inv_count)

    assignments_path = s3_partition_path(cfg.s3_bucket, "infrastructure", "port_assignments", cfg.run_date)
    log.info("Reading port assignments from %s", assignments_path)
    df_assignments = read_parquet(spark, assignments_path, schema=_ASSIGNMENTS_SCHEMA)
    asgn_count = df_assignments.count()
    log.info("Port assignment rows: %d", asgn_count)

    return df_inventory, df_assignments


def transform(sources, cfg, log):
    df_inventory, df_assignments = sources

    log.info("Computing active port counts per splitter")
    df_active = df_assignments.filter(
        F.upper(F.col("status")) == "ACTIVE"
    ).groupBy("splitter_id").agg(
        F.count("port_id").alias("active_ports"),
        F.countDistinct("service_id").alias("distinct_services"),
    )

    log.info("Joining inventory with aggregated port counts on splitter_id")
    df_joined = df_inventory.join(df_active, on="splitter_id", how="left")

    # Splitters with no active assignments get 0 active ports
    df_joined = df_joined.withColumn(
        "active_ports",
        F.coalesce(F.col("active_ports"), F.lit(0)),
    ).withColumn(
        "distinct_services",
        F.coalesce(F.col("distinct_services"), F.lit(0)),
    )

    log.info("Computing utilisation_pct")
    df_joined = df_joined.withColumn(
        "utilisation_pct",
        F.when(
            F.col("port_count").isNotNull() & (F.col("port_count") > 0),
            F.col("active_ports").cast(DoubleType()) / F.col("port_count").cast(DoubleType()),
        ).otherwise(F.lit(0.0)),
    )

    # Clamp to [0, 1] — over-provisioned splitters (active_ports > port_count)
    # indicate a data issue but should not break downstream consumers
    df_joined = df_joined.withColumn(
        "utilisation_pct",
        F.least(F.lit(1.0), F.col("utilisation_pct")),
    )

    log.info("Classifying utilisation_status and remediation_priority")
    df_joined = df_joined.withColumn(
        "utilisation_status",
        F.when(F.col("utilisation_pct") > _HOT_THRESHOLD, F.lit("HOT"))
        .when(F.col("utilisation_pct") > _WARM_THRESHOLD, F.lit("WARM"))
        .otherwise(F.lit("COLD")),
    ).withColumn(
        "remediation_priority",
        F.when(F.col("utilisation_pct") > _HOT_THRESHOLD, F.lit(1))
        .when(F.col("utilisation_pct") > _WARM_THRESHOLD, F.lit(2))
        .otherwise(F.lit(3)),
    )

    df_joined = df_joined.withColumn("run_date", F.lit(cfg.run_date))
    df_joined = add_audit_columns(df_joined, job_name=_JOB_NAME, run_id=cfg.run_id)

    row_count = df_joined.count()
    log.info("PON splitter utilisation records: %d", row_count)

    # Log distribution for monitoring
    status_dist = df_joined.groupBy("utilisation_status").count().collect()
    for row in status_dist:
        log.info("  utilisation_status=%s  count=%d", row["utilisation_status"], row["count"])

    hot_count = df_joined.filter(F.col("utilisation_status") == "HOT").count()
    if hot_count > 0:
        log.warning(
            "%d HOT splitters detected — remediation action may be required", hot_count
        )

    return df_joined


def load(df, cfg, log):
    target_path = s3_partition_path(cfg.s3_bucket, "infrastructure", "pon_splitter_utilisation", cfg.run_date)
    log.info("Writing PON splitter utilisation to %s", target_path)
    write_parquet(df, target_path, mode="overwrite")
    log.info("Registering Glue partition: nnn_infrastructure.pon_splitter_utilisation")
    register_partition(
        database="nnn_infrastructure",
        table="pon_splitter_utilisation",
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
        sources = extract(spark, cfg, log)
        df_clean = transform(sources, cfg, log)
        (
            DataQualityChecker(df_clean, job_name=_JOB_NAME, cfg=cfg)
            .expect_row_count(min_rows=50)
            .expect_no_nulls(["splitter_id", "utilisation_pct"])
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
