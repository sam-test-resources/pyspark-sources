"""
Owner:    nnn-data-engineering
Domain:   customer
Type:     Batch
Schedule: Daily at 09:00 AEST
SLA:      5 hours
Source:   s3://{bucket}/customer/rsp_activation_sla/run_date={run_date}/
          s3://{bucket}/customer/nps_responses/ (latest partition)
          s3://{bucket}/network/outage_incidents/ (last 90 days rolling)
Target:   s3://{bucket}/ml/churn_features/run_date={run_date}/
          Glue: nnn_ml.churn_features
Steps:
  1. Read activation SLA data (serves as the service-level spine)
  2. Read latest NPS responses and reduce to last-known score per service_id
  3. Read 90-day outage window and join fault exposures per service_id
  4. Compute rolling 30/60/90-day fault counts via compute_rolling_aggregates
  5. Derive tenure_days, plan_tier, and combined feature vector
  6. Write feature Parquet and register Glue partition
"""
from __future__ import annotations

import argparse
import time
from datetime import date, timedelta

import pyspark.sql.functions as F
from pyspark.sql import Window
from pyspark.sql.types import DateType, IntegerType, StringType

from lib.config import load_config
from lib.logging_utils import get_logger
from lib.spark_session import build_spark_session
from lib.s3_utils import read_parquet, write_parquet, s3_partition_path
from lib.glue_utils import register_partition
from lib.transforms import add_audit_columns, compute_rolling_aggregates
from lib.dq_checks import DataQualityChecker
from lib.alerts import publish_job_success, publish_job_failure

_JOB_NAME = "nnn_customer_churn_features_daily"
_FAULT_LOOKBACK_DAYS = 90

# Plan tier assignment by technology — maps upstream technology codes to product tiers
_PLAN_TIER_MAP = {
    "FTTP": "premium",
    "FTTC": "standard",
    "HFC":  "standard",
    "FW":   "basic",
}


def _plan_tier_expr():
    expr = F.lit("unknown")
    for tech, tier in _PLAN_TIER_MAP.items():
        expr = F.when(F.upper(F.col("technology")) == tech, F.lit(tier)).otherwise(expr)
    return expr


def extract(spark, cfg, log):
    run_date = date.fromisoformat(cfg.run_date)
    fault_start = (run_date - timedelta(days=_FAULT_LOOKBACK_DAYS)).isoformat()

    # Activation spine (one row per service_id for run_date)
    activation_path = s3_partition_path(cfg.s3_bucket, "customer", "rsp_activation_sla", cfg.run_date)
    log.info("Reading activation SLA spine", extra={"path": activation_path})
    df_activations = read_parquet(spark, activation_path)

    # NPS responses — read full history and take latest per service_id
    nps_path = f"s3://{cfg.s3_bucket}/customer/nps_responses/"
    log.info("Reading NPS responses", extra={"path": nps_path})
    df_nps = read_parquet(spark, nps_path)

    # Outage incidents for the rolling 90-day window
    # Read all incident_date partitions in range using wildcard glob
    fault_path = f"s3://{cfg.s3_bucket}/network/outage_incidents/"
    log.info("Reading outage incidents (90-day window)", extra={"path": fault_path, "from": fault_start})
    df_faults_raw = read_parquet(spark, fault_path)
    df_faults_raw = df_faults_raw.filter(F.col("incident_date") >= fault_start)

    log.info(
        "Sources loaded",
        extra={
            "activations": df_activations.count(),
            "nps": df_nps.count(),
            "faults_raw": df_faults_raw.count(),
        },
    )
    return df_activations, df_nps, df_faults_raw


def transform(df_activations, df_nps, df_faults_raw, cfg, log):
    run_date_str = cfg.run_date

    # --- Activation spine ---
    df_spine = df_activations.toDF(*[c.lower() for c in df_activations.columns])
    df_spine = (
        df_spine
        .withColumn("activation_date", F.col("activation_date").cast(DateType()))
        .withColumn("technology", F.upper(F.col("technology").cast(StringType())))
    )
    df_spine = df_spine.withColumn(
        "tenure_days",
        F.datediff(F.lit(run_date_str).cast(DateType()), F.col("activation_date")).cast(IntegerType()),
    )
    df_spine = df_spine.withColumn("plan_tier", _plan_tier_expr())

    # Reduce to one row per service_id (take most recent activation if duplicates)
    w_service = Window.partitionBy("service_id").orderBy(F.col("activation_date").desc())
    df_spine = df_spine.withColumn("_rn", F.row_number().over(w_service)).filter(F.col("_rn") == 1).drop("_rn")

    # --- NPS: last-known score per service_id ---
    df_nps_clean = df_nps.toDF(*[c.lower() for c in df_nps.columns])
    df_nps_clean = df_nps_clean.withColumn("response_date", F.col("response_date").cast(DateType()))
    df_nps_clean = df_nps_clean.withColumn("nps_score", F.col("nps_score").cast(IntegerType()))
    w_nps = Window.partitionBy("service_id").orderBy(F.col("response_date").desc())
    df_nps_latest = (
        df_nps_clean
        .withColumn("_rn", F.row_number().over(w_nps))
        .filter(F.col("_rn") == 1)
        .select("service_id", "nps_score", F.col("response_date").alias("last_nps_date"))
    )

    # --- Fault counts using compute_rolling_aggregates ---
    # compute_rolling_aggregates expects (df, date_col, id_col, value_col, windows)
    df_faults = df_faults_raw.toDF(*[c.lower() for c in df_faults_raw.columns])

    # Explode to service-level: each outage incident may affect many services via rsp_id join
    # We join faults to the spine on rsp_id to approximate per-service fault exposure
    df_service_faults = df_faults.join(
        df_spine.select("service_id", "rsp_id"),
        on="rsp_id",
        how="inner",
    ).select("service_id", "incident_date", F.lit(1).alias("fault_event"))

    df_fault_agg = compute_rolling_aggregates(
        df_service_faults,
        group_cols=["service_id"],
        metric_col="fault_event",
        order_col="incident_date",
        windows=[30, 60, 90],
    )
    # Resulting columns: service_id, fault_event_avg_30d, fault_event_avg_60d, fault_event_avg_90d
    df_fault_agg = df_fault_agg.select(
        "service_id",
        F.col("fault_event_avg_30d").alias("fault_count_30d"),
        F.col("fault_event_avg_60d").alias("fault_count_60d"),
        F.col("fault_event_avg_90d").alias("fault_count_90d"),
    )

    # --- Join everything onto the spine ---
    df_features = (
        df_spine
        .join(df_nps_latest, on="service_id", how="left")
        .join(df_fault_agg, on="service_id", how="left")
    )

    # Fill null fault counts with 0 for services with no observed faults
    for col_name in ("fault_count_30d", "fault_count_60d", "fault_count_90d"):
        df_features = df_features.withColumn(
            col_name, F.coalesce(F.col(col_name), F.lit(0))
        )

    # Normalise tenure_days to never be negative (future-dated activations)
    df_features = df_features.withColumn(
        "tenure_days", F.greatest(F.col("tenure_days"), F.lit(0))
    )

    df_features = df_features.withColumn("run_date", F.lit(run_date_str))
    df_features = add_audit_columns(df_features, job_name=_JOB_NAME, run_id=cfg.run_id)

    log.info("Feature transform complete", extra={"output_rows": df_features.count()})
    return df_features


def load(df, cfg, log):
    target_path = s3_partition_path(cfg.s3_bucket, "ml", "churn_features", cfg.run_date)
    log.info("Writing churn features", extra={"path": target_path})
    write_parquet(df, target_path, partition_cols=["run_date"])
    register_partition(
        database="nnn_ml",
        table="churn_features",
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
        df_activations, df_nps, df_faults_raw = extract(spark, cfg, log)
        df_clean = transform(df_activations, df_nps, df_faults_raw, cfg, log)
        (
            DataQualityChecker(df_clean, job_name=_JOB_NAME, cfg=cfg)
            .expect_no_nulls(["service_id", "tenure_days"])
            .expect_row_count(min_rows=100)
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
