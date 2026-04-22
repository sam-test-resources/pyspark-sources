"""
Owner:    nnn-data-engineering
Domain:   wholesale
Type:     Batch
Schedule: Daily at 10:00 AEST (after CVC throughput daily job completes)
SLA:      4 hours
Source:   s3://{bucket}/finance/cvc_billing_lines/run_date={run_date}/  (invoiced amounts)
          s3://{bucket}/network/cvc_throughput_daily/run_date={run_date}/  (metered consumption)
Target:   s3://{bucket}/wholesale/cvc_billing_reconciliation/run_date={run_date}/
          Glue: nnn_wholesale.cvc_billing_reconciliation
Steps:
  1. Read billing lines (invoiced billed_gbps per rsp_id + poi_id)
  2. Read metered CVC throughput aggregates (actual metered_gbps per rsp_id + poi_id)
  3. Full-outer join on (poi_id, rsp_id) to surface unmatched lines
  4. Compute variance_gbps and variance_pct; flag discrepancy where |variance_pct| > 5%
  5. Add audit columns, write partitioned Parquet, register Glue partition
"""
from __future__ import annotations

import argparse
import time

import pyspark.sql.functions as F
from pyspark.sql.types import BooleanType, DoubleType, StringType

from lib.config import load_config
from lib.logging_utils import get_logger
from lib.spark_session import build_spark_session
from lib.s3_utils import read_parquet, write_parquet, s3_partition_path
from lib.glue_utils import register_partition
from lib.transforms import add_audit_columns
from lib.dq_checks import DataQualityChecker
from lib.alerts import publish_job_success, publish_job_failure

_JOB_NAME = "nnn_wholesale_cvc_billing_reconciliation_daily"

# Discrepancy threshold — flag when absolute percentage variance exceeds this value
_DISCREPANCY_THRESHOLD_PCT = 0.05   # 5 %


def extract(spark, cfg, log):
    billing_path = s3_partition_path(cfg.s3_bucket, "finance", "cvc_billing_lines", cfg.run_date)
    metered_path = s3_partition_path(cfg.s3_bucket, "network", "cvc_throughput_daily", cfg.run_date)

    log.info("Reading CVC billing lines", extra={"path": billing_path})
    df_billing = read_parquet(spark, billing_path)

    log.info("Reading CVC metered throughput", extra={"path": metered_path})
    df_metered = read_parquet(spark, metered_path)

    log.info(
        "Sources loaded",
        extra={"billing_rows": df_billing.count(), "metered_rows": df_metered.count()},
    )
    return df_billing, df_metered


def _prepare_billing(df_raw, log):
    df = df_raw.toDF(*[c.lower() for c in df_raw.columns])
    df = (
        df
        .withColumn("poi_id", F.col("poi_id").cast(StringType()))
        .withColumn("rsp_id", F.col("rsp_id").cast(StringType()))
        .withColumn("billed_gbps", F.col("billed_gbps").cast(DoubleType()))
        .withColumn("invoice_id", F.col("invoice_id").cast(StringType()))
    )
    # Aggregate in case there are multiple billing lines per poi+rsp (partial invoices)
    df_agg = df.groupBy("poi_id", "rsp_id").agg(
        F.sum("billed_gbps").alias("billed_gbps"),
        F.countDistinct("invoice_id").alias("invoice_line_count"),
    )
    return df_agg


def _prepare_metered(df_raw, log):
    df = df_raw.toDF(*[c.lower() for c in df_raw.columns])
    df = (
        df
        .withColumn("poi_id", F.col("poi_id").cast(StringType()))
        .withColumn("rsp_id", F.col("rsp_id").cast(StringType()))
        .withColumn("metered_gbps", F.col("sum_gbps").cast(DoubleType()))
    )
    return df.select("poi_id", "rsp_id", "metered_gbps")


def transform(df_billing_raw, df_metered_raw, cfg, log):
    df_billing = _prepare_billing(df_billing_raw, log)
    df_metered = _prepare_metered(df_metered_raw, log)

    log.info("Joining billing and metered data on (poi_id, rsp_id)")
    df_joined = df_billing.join(df_metered, on=["poi_id", "rsp_id"], how="full_outer")

    # Surface unmatched lines — billed with no metering (phantom invoice) or metered but not billed
    billing_only = df_joined.filter(F.col("metered_gbps").isNull()).count()
    metered_only = df_joined.filter(F.col("billed_gbps").isNull()).count()
    if billing_only > 0:
        log.warning("Billing lines with no metered counterpart", extra={"count": billing_only})
    if metered_only > 0:
        log.warning("Metered records with no billing counterpart", extra={"count": metered_only})

    # Compute variance — treat missing values as zero for variance calculation
    df_recon = df_joined.withColumn(
        "billed_gbps", F.coalesce(F.col("billed_gbps"), F.lit(0.0))
    ).withColumn(
        "metered_gbps", F.coalesce(F.col("metered_gbps"), F.lit(0.0))
    )

    df_recon = df_recon.withColumn(
        "variance_gbps",
        F.round(F.col("billed_gbps") - F.col("metered_gbps"), 6),
    )

    # variance_pct = (billed - metered) / metered; guard against division by zero
    df_recon = df_recon.withColumn(
        "variance_pct",
        F.when(
            F.col("metered_gbps") == 0.0,
            F.when(F.col("billed_gbps") == 0.0, F.lit(0.0)).otherwise(F.lit(1.0)),
        ).otherwise(
            F.round(
                (F.col("billed_gbps") - F.col("metered_gbps")) / F.col("metered_gbps"),
                6,
            )
        ),
    )

    df_recon = df_recon.withColumn(
        "discrepancy",
        F.abs(F.col("variance_pct")) > _DISCREPANCY_THRESHOLD_PCT,
    )

    discrepancy_count = df_recon.filter(F.col("discrepancy")).count()
    log.info(
        "Reconciliation complete",
        extra={
            "total_rows": df_recon.count(),
            "discrepancies": discrepancy_count,
            "discrepancy_rate": (
                discrepancy_count / df_recon.count() if df_recon.count() > 0 else 0
            ),
        },
    )

    if discrepancy_count > 0:
        log.warning(
            "CVC billing discrepancies detected — review required",
            extra={"discrepancy_count": discrepancy_count},
        )

    df_recon = df_recon.withColumn("run_date", F.lit(cfg.run_date))
    df_recon = add_audit_columns(df_recon, job_name=_JOB_NAME, run_id=cfg.run_id)
    return df_recon


def load(df, cfg, log):
    target_path = s3_partition_path(cfg.s3_bucket, "wholesale", "cvc_billing_reconciliation", cfg.run_date)
    log.info("Writing CVC billing reconciliation", extra={"path": target_path})
    write_parquet(df, target_path, partition_cols=["run_date"])
    register_partition(
        database="nnn_wholesale",
        table="cvc_billing_reconciliation",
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
        df_billing_raw, df_metered_raw = extract(spark, cfg, log)
        df_clean = transform(df_billing_raw, df_metered_raw, cfg, log)
        (
            DataQualityChecker(df_clean, job_name=_JOB_NAME, cfg=cfg)
            .expect_no_nulls(["poi_id", "rsp_id", "variance_pct"])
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
