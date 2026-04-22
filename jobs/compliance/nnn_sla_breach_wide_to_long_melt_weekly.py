"""
Owner:    nnn-data-engineering
Domain:   compliance
Type:     Melt
Schedule: Weekly, Tuesday 06:00 AEST
SLA:      3 hours
Source:   s3://{bucket}/compliance/sla_summary_wide/run_date={run_date}/
          s3://{bucket}/compliance/obligations/current/
Target:   s3://{bucket}/compliance/sla_breach_long/run_date={run_date}/
Steps:
  1. Read wide SLA summary table (one row per RSP with 6 breach count columns).
  2. Use melt() to reshape the 6 metric columns into long form:
     (rsp_id, period, sla_type, breach_count).
  3. Read total obligations lookup table.
  4. Join on rsp_id + sla_type to compute breach_rate = breach_count / obligation_count.
  5. Assign severity_tier: HIGH (>10 breaches), MED (>3 breaches), LOW (<=3).
  6. Data quality checks.
  7. Write to target partition and register Glue.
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
)

from lib.alerts import publish_job_failure, publish_job_success
from lib.config import load_config
from lib.dq_checks import DataQualityChecker
from lib.glue_utils import register_partition
from lib.logging_utils import get_logger
from lib.s3_utils import read_parquet, s3_partition_path, write_parquet
from lib.spark_session import build_spark_session
from lib.transforms import add_audit_columns, melt

_JOB_NAME = "nnn_compliance_sla_breach_wide_to_long_melt_weekly"

# The 6 breach metric columns in the wide source table
_BREACH_COLS = [
    "activation_breach_count",
    "repair_breach_count",
    "csg_breach_count",
    "accc_breach_count",
    "msf_count",
    "jeopardy_count",
]

# Friendly SLA type names derived from column names
_SLA_TYPE_MAP = {
    "activation_breach_count": "ACTIVATION",
    "repair_breach_count": "REPAIR",
    "csg_breach_count": "CSG",
    "accc_breach_count": "ACCC",
    "msf_count": "MSF",
    "jeopardy_count": "JEOPARDY",
}

# Severity tier thresholds
_HIGH_THRESHOLD = 10
_MED_THRESHOLD = 3

# Identity columns to retain through the melt
_ID_COLS = ["rsp_id", "period"]


def extract(spark, cfg, log):
    source_path = s3_partition_path(cfg.s3_bucket, "compliance", "sla_summary_wide", cfg.run_date)
    log.info("Reading wide SLA summary from %s", source_path)
    df_wide = read_parquet(spark, source_path)
    log.info("Wide SLA rows: %d", df_wide.count())

    obligations_path = f"s3://{cfg.s3_bucket}/compliance/obligations/current/"
    log.info("Reading obligations lookup from %s", obligations_path)
    df_obligations = read_parquet(spark, obligations_path)
    log.info("Obligations rows: %d", df_obligations.count())

    return df_wide, df_obligations


def transform(sources, cfg, log):
    df_wide, df_obligations = sources

    # Ensure all breach columns are present — fill missing with 0
    for col_name in _BREACH_COLS:
        if col_name not in df_wide.columns:
            log.warning("Column %s missing from source — filling with 0", col_name)
            df_wide = df_wide.withColumn(col_name, F.lit(0).cast(IntegerType()))

    log.info("Melting %d breach metric columns to long form", len(_BREACH_COLS))
    df_long = melt(
        df=df_wide,
        id_vars=_ID_COLS,
        value_vars=_BREACH_COLS,
        var_name="breach_col",
        value_name="breach_count",
    )

    # Map the raw column name to a clean SLA type label
    sla_type_map_expr = F.create_map(
        *[
            item
            for col_name in _BREACH_COLS
            for item in (F.lit(col_name), F.lit(_SLA_TYPE_MAP[col_name]))
        ]
    )

    df_long = df_long.withColumn(
        "sla_type",
        sla_type_map_expr[F.col("breach_col")],
    ).drop("breach_col")

    df_long = df_long.withColumn(
        "breach_count", F.col("breach_count").cast(IntegerType())
    )

    log.info("Joining with obligations table to compute breach_rate")

    # Obligations table expected columns: rsp_id, sla_type, obligation_count
    df_obligations_clean = df_obligations.select(
        F.col("rsp_id").alias("obl_rsp_id"),
        F.col("sla_type").alias("obl_sla_type"),
        F.col("obligation_count").cast(IntegerType()).alias("obligation_count"),
    )

    df_joined = df_long.join(
        df_obligations_clean,
        on=[
            df_long["rsp_id"] == df_obligations_clean["obl_rsp_id"],
            df_long["sla_type"] == df_obligations_clean["obl_sla_type"],
        ],
        how="left",
    ).drop("obl_rsp_id", "obl_sla_type")

    df_joined = df_joined.withColumn(
        "breach_rate",
        F.when(
            F.col("obligation_count").isNotNull() & (F.col("obligation_count") > 0),
            F.col("breach_count").cast(DoubleType())
            / F.col("obligation_count").cast(DoubleType()),
        ).otherwise(F.lit(None).cast(DoubleType())),
    )

    log.info("Assigning severity_tier based on breach_count thresholds")
    df_joined = df_joined.withColumn(
        "severity_tier",
        F.when(F.col("breach_count") > _HIGH_THRESHOLD, F.lit("HIGH"))
        .when(F.col("breach_count") > _MED_THRESHOLD, F.lit("MED"))
        .otherwise(F.lit("LOW")),
    )

    df_joined = df_joined.withColumn("run_date", F.lit(cfg.run_date))
    df_joined = add_audit_columns(df_joined, job_name=_JOB_NAME, run_id=cfg.run_id)

    row_count = df_joined.count()
    log.info("Long-form SLA breach rows produced: %d", row_count)
    return df_joined


def load(df, cfg, log):
    target_path = s3_partition_path(cfg.s3_bucket, "compliance", "sla_breach_long", cfg.run_date)
    log.info("Writing SLA breach long table to %s", target_path)
    write_parquet(df, target_path, mode="overwrite")
    log.info("Registering Glue partition: nnn_compliance.sla_breach_long")
    register_partition(
        database="nnn_compliance",
        table="sla_breach_long",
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
            .expect_row_count(min_rows=10)
            .expect_no_nulls(["rsp_id", "sla_type"])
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
