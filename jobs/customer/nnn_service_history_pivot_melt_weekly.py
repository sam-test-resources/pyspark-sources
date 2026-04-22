"""
Owner:    nnn-data-engineering
Domain:   customer
Type:     Melt
Schedule: Weekly on Monday at 07:30 AEST
SLA:      3 hours
Source:   s3://{bucket}/customer/service_history_wide/run_date={run_date}/
Target:   s3://{bucket}/customer/service_event_long_weekly/run_date={run_date}/
          Glue: nnn_customer.service_event_long_weekly
Steps:
  1. Read wide service history Parquet (service_id, rsp_id, run_week, + event columns)
  2. Melt event-type columns → (service_id, rsp_id, run_week, event_type, event_count)
  3. Filter out zero-count rows (no activity that week)
  4. Validate event_type values against known set; flag unknowns rather than drop
  5. Add audit columns, write partitioned Parquet, register Glue partition
"""
from __future__ import annotations

import argparse
import time

import pyspark.sql.functions as F
from pyspark.sql.types import IntegerType, StringType

from lib.config import load_config
from lib.logging_utils import get_logger
from lib.spark_session import build_spark_session
from lib.s3_utils import read_parquet, write_parquet, s3_partition_path
from lib.glue_utils import register_partition
from lib.transforms import melt, add_audit_columns
from lib.dq_checks import DataQualityChecker
from lib.alerts import publish_job_success, publish_job_failure

_JOB_NAME = "nnn_customer_service_history_pivot_melt_weekly"

# Fixed identity columns — NOT melted
_ID_COLS = ["service_id", "rsp_id", "run_week"]

# Expected event-type columns in the wide source table
_EVENT_COLS = [
    "activation_count",
    "upgrade_count",
    "fault_count",
    "churn_count",
    "payment_failure_count",
]

# Human-readable labels for melted event_type values
_EVENT_TYPE_LABELS = {
    "activation_count": "activation",
    "upgrade_count": "upgrade",
    "fault_count": "fault",
    "churn_count": "churn",
    "payment_failure_count": "payment_failure",
}

_KNOWN_EVENT_TYPES = frozenset(_EVENT_TYPE_LABELS.values())


def extract(spark, cfg, log):
    source_path = s3_partition_path(cfg.s3_bucket, "customer", "service_history_wide", cfg.run_date)
    log.info("Reading wide service history", extra={"path": source_path})
    df = read_parquet(spark, source_path)
    log.info("Wide rows loaded", extra={"row_count": df.count(), "columns": df.columns})
    return df


def transform(df_raw, cfg, log):
    df = df_raw.toDF(*[c.lower() for c in df_raw.columns])

    # Validate expected columns are present; fail fast if not
    missing_cols = [c for c in _EVENT_COLS if c not in df.columns]
    if missing_cols:
        raise ValueError(
            f"Source schema is missing required event columns: {missing_cols}. "
            f"Available columns: {df.columns}"
        )
    missing_id_cols = [c for c in _ID_COLS if c not in df.columns]
    if missing_id_cols:
        raise ValueError(f"Source schema is missing identity columns: {missing_id_cols}")

    # Melt wide → long; value column is event_count
    df_long = melt(
        df,
        id_vars=_ID_COLS,
        value_vars=_EVENT_COLS,
        var_name="event_col",
        value_name="event_count",
    )

    # Map raw column names to readable event_type labels
    event_type_expr = F.lit("unknown")
    for col_name, label in _EVENT_TYPE_LABELS.items():
        event_type_expr = F.when(F.col("event_col") == col_name, F.lit(label)).otherwise(event_type_expr)
    df_long = df_long.withColumn("event_type", event_type_expr).drop("event_col")

    # Cast event_count to integer; null becomes 0
    df_long = df_long.withColumn(
        "event_count",
        F.coalesce(F.col("event_count").cast(IntegerType()), F.lit(0)),
    )

    # Filter zero-count rows — no activity means no row needed
    before = df_long.count()
    df_long = df_long.filter(F.col("event_count") > 0)
    log.info(
        "Filtered zero-count rows",
        extra={"before": before, "after": df_long.count()},
    )

    # Flag unexpected event_type values (should be empty but keep for observability)
    df_long = df_long.withColumn(
        "event_type_known",
        F.col("event_type").isin(list(_KNOWN_EVENT_TYPES)),
    )
    unknown_count = df_long.filter(~F.col("event_type_known")).count()
    if unknown_count > 0:
        log.warning(
            "Rows with unknown event_type detected",
            extra={"unknown_count": unknown_count},
        )

    df_long = df_long.withColumn("run_date", F.lit(cfg.run_date))
    df_long = add_audit_columns(df_long, job_name=_JOB_NAME, run_id=cfg.run_id)

    log.info("Melt transform complete", extra={"output_rows": df_long.count()})
    return df_long


def load(df, cfg, log):
    target_path = s3_partition_path(cfg.s3_bucket, "customer", "service_event_long_weekly", cfg.run_date)
    log.info("Writing service event long weekly", extra={"path": target_path})
    write_parquet(df, target_path, partition_cols=["run_date"])
    register_partition(
        database="nnn_customer",
        table="service_event_long_weekly",
        partition_values={"run_date": cfg.run_date},
        s3_location=target_path,
    )
    log.info("Glue partition registered")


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
            .expect_no_nulls(["service_id", "event_type"])
            .expect_row_count(min_rows=50)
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
