"""
Owner:    nnn-data-engineering
Domain:   customer
Type:     Batch
Schedule: Daily at 08:00 AEST
SLA:      4 hours
Source:   s3://{bucket}/customer/activations_raw/run_date={run_date}/
Target:   s3://{bucket}/customer/rsp_activation_sla/run_date={run_date}/
          Glue: nnn_customer.rsp_activation_sla
Steps:
  1. Read Oracle OSS activation extract Parquet for run_date
  2. Compute business-day count between order_date and activation_date
     (excludes weekends + hardcoded AU public holidays)
  3. Determine SLA tier based on technology type (FTTP/FTTC/HFC/FW)
  4. Flag sla_met, compute per-RSP+technology compliance summary
  5. Add audit columns, write partitioned Parquet, register Glue partition
"""
from __future__ import annotations

import argparse
import time
from datetime import date, timedelta

import pyspark.sql.functions as F
from pyspark.sql.types import BooleanType, DateType, IntegerType, StringType

from lib.config import load_config
from lib.logging_utils import get_logger
from lib.spark_session import build_spark_session
from lib.s3_utils import read_parquet, write_parquet, s3_partition_path
from lib.glue_utils import register_partition
from lib.transforms import add_audit_columns
from lib.dq_checks import DataQualityChecker
from lib.alerts import publish_job_success, publish_job_failure

_JOB_NAME = "nnn_customer_rsp_activation_sla_daily"

# SLA days (business days) per technology — from NNN Wholesale Agreement Schedule 1
_SLA_DAYS_BY_TECHNOLOGY = {
    "FTTP": 5,
    "FTTC": 3,
    "HFC":  3,
    "FW":   7,   # Fixed Wireless
}

# AU public holidays hardcoded for simplicity (Federal + NSW as reference state).
# Format: frozenset of date strings "YYYY-MM-DD".
_AU_PUBLIC_HOLIDAYS: frozenset[str] = frozenset([
    # 2023
    "2023-01-01", "2023-01-02", "2023-01-26", "2023-04-07", "2023-04-08",
    "2023-04-09", "2023-04-10", "2023-04-25", "2023-06-12", "2023-08-07",
    "2023-10-02", "2023-12-25", "2023-12-26",
    # 2024
    "2024-01-01", "2024-01-26", "2024-03-29", "2024-03-30", "2024-03-31",
    "2024-04-01", "2024-04-25", "2024-06-10", "2024-08-05", "2024-09-30",
    "2024-12-25", "2024-12-26",
    # 2025
    "2025-01-01", "2025-01-27", "2025-04-18", "2025-04-19", "2025-04-20",
    "2025-04-21", "2025-04-25", "2025-06-09", "2025-08-04", "2025-10-06",
    "2025-12-25", "2025-12-26",
    # 2026
    "2026-01-01", "2026-01-26", "2026-04-03", "2026-04-04", "2026-04-05",
    "2026-04-06", "2026-04-25", "2026-06-08", "2026-08-03", "2026-10-05",
    "2026-12-25", "2026-12-28",
])


def _count_business_days(start_date: date, end_date: date, holidays: frozenset[str]) -> int:
    """Count business days between start_date (inclusive) and end_date (exclusive)."""
    count = 0
    d = start_date
    while d < end_date:
        if d.weekday() < 5 and d.isoformat() not in holidays:  # Mon–Fri, not a holiday
            count += 1
        d += timedelta(days=1)
    return count


def _build_sla_tier_expr():
    """Return a Spark Column expression that maps technology to SLA days."""
    expr = F.lit(None).cast(IntegerType())
    for tech, days in _SLA_DAYS_BY_TECHNOLOGY.items():
        expr = F.when(F.upper(F.col("technology")) == tech, F.lit(days)).otherwise(expr)
    return expr


def extract(spark, cfg, log):
    source_path = s3_partition_path(cfg.s3_bucket, "customer", "activations_raw", cfg.run_date)
    log.info("Reading OSS activation extract", extra={"path": source_path})
    df = read_parquet(spark, source_path)
    log.info("Activation rows loaded", extra={"row_count": df.count()})
    return df


def transform(df_raw, cfg, log):
    df = df_raw.toDF(*[c.lower() for c in df_raw.columns])

    # Cast date columns
    df = (
        df
        .withColumn("order_date", F.col("order_date").cast(DateType()))
        .withColumn("activation_date", F.col("activation_date").cast(DateType()))
        .withColumn("technology", F.upper(F.col("technology").cast(StringType())))
    )

    # Broadcast AU public holiday set as a literal list for UDF
    holidays_broadcast = list(_AU_PUBLIC_HOLIDAYS)

    @F.udf(IntegerType())
    def business_days_udf(order_dt, activation_dt):
        if order_dt is None or activation_dt is None:
            return None
        holidays_set = frozenset(holidays_broadcast)
        return _count_business_days(order_dt, activation_dt, holidays_set)

    df = df.withColumn("days_to_activate", business_days_udf(F.col("order_date"), F.col("activation_date")))

    # SLA tier in business days
    df = df.withColumn("sla_days", _build_sla_tier_expr())

    # Flag whether SLA was met
    df = df.withColumn(
        "sla_met",
        F.when(
            F.col("days_to_activate").isNotNull() & F.col("sla_days").isNotNull(),
            F.col("days_to_activate") <= F.col("sla_days"),
        ).otherwise(F.lit(None).cast(BooleanType())),
    )

    # Derive the technology-based SLA tier label for reporting
    sla_tier_expr = F.lit("UNKNOWN")
    for tech in _SLA_DAYS_BY_TECHNOLOGY:
        sla_tier_expr = F.when(F.col("technology") == tech, F.lit(tech)).otherwise(sla_tier_expr)
    df = df.withColumn("sla_tier", sla_tier_expr)

    # Compliance summary per rsp_id + technology
    compliance_df = df.groupBy("rsp_id", "technology", "sla_tier").agg(
        F.count("*").alias("total_activations"),
        F.sum(F.col("sla_met").cast(IntegerType())).alias("sla_met_count"),
        F.avg(F.col("sla_met").cast(IntegerType())).alias("compliance_rate"),
        F.avg("days_to_activate").alias("avg_days_to_activate"),
    )

    # Join compliance summary back to activation-level detail
    result_df = df.join(compliance_df.select(
        "rsp_id", "technology",
        F.col("compliance_rate").alias("rsp_tech_compliance_rate"),
    ), on=["rsp_id", "technology"], how="left")

    result_df = result_df.withColumn("run_date", F.lit(cfg.run_date))
    result_df = add_audit_columns(result_df, job_name=_JOB_NAME, run_id=cfg.run_id)

    log.info("SLA transform complete", extra={"output_rows": result_df.count()})
    return result_df


def load(df, cfg, log):
    target_path = s3_partition_path(cfg.s3_bucket, "customer", "rsp_activation_sla", cfg.run_date)
    log.info("Writing RSP activation SLA", extra={"path": target_path})
    write_parquet(df, target_path, partition_cols=["run_date"])
    register_partition(
        database="nnn_customer",
        table="rsp_activation_sla",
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
            .expect_no_nulls(["service_id", "rsp_id", "technology"])
            .expect_row_count(min_rows=10)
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
