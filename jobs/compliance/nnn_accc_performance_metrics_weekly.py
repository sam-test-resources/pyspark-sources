"""
Owner:    nnn-data-engineering
Domain:   compliance
Type:     Batch
Schedule: Weekly, Tuesday 05:00 AEST
SLA:      4 hours
Source:   s3://{bucket}/customer/rsp_activation_sla/       (last 7 days)
          s3://{bucket}/network/outage_incidents/           (last 7 days)
          s3://{bucket}/network/cvc_throughput_daily/       (last 7 days)
Target:   s3://{bucket}/compliance/accc_metrics/run_date={run_date}/
Steps:
  1. Read activation SLA, outage incidents, and CVC throughput for the
     reporting week (run_date - 6 days to run_date inclusive).
  2. Compute activation SLA compliance % grouped by state and technology.
  3. Compute MSF (Major Service Failure) count grouped by state.
  4. Compute CVC congestion indicator grouped by state (avg congestion_hours > 0).
  5. Union all metrics into a standardised long DataFrame.
  6. Data quality checks.
  7. Write to target partition and register Glue.
"""
from __future__ import annotations

import argparse
import time
from datetime import date, timedelta

import pyspark.sql.functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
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

_JOB_NAME = "nnn_compliance_accc_performance_metrics_weekly"

# RSP ID prefix → state mapping (standard NNN convention)
# The first three characters of rsp_id encode the state.
_RSP_STATE_MAP = {
    "NSW": "NSW",
    "VIC": "VIC",
    "QLD": "QLD",
    "WA_": "WA",
    "SA_": "SA",
    "TAS": "TAS",
    "ACT": "ACT",
    "NT_": "NT",
}

# Target output schema for the unified metrics long table
_OUTPUT_SCHEMA = StructType(
    [
        StructField("metric_domain", StringType(), False),
        StructField("metric_name", StringType(), False),
        StructField("dimension", StringType(), False),
        StructField("dimension_value", StringType(), False),
        StructField("period", StringType(), False),
        StructField("value", DoubleType(), True),
        StructField("run_date", StringType(), False),
    ]
)


def _week_dates(run_date_str: str):
    """Return ISO date strings for the 7-day window ending on run_date."""
    end = date.fromisoformat(run_date_str)
    return [(end - timedelta(days=i)).isoformat() for i in range(6, -1, -1)]


def _read_date_range(spark, bucket, prefix, dates, log):
    """Read parquet from multiple date partitions and union them."""
    frames = []
    for dt_str in dates:
        path = f"s3://{bucket}/{prefix}/run_date={dt_str}/"
        try:
            frames.append(read_parquet(spark, path))
        except Exception as exc:
            log.warning("Could not read %s: %s", path, exc)
    if not frames:
        raise RuntimeError(f"No data found in {prefix} for the reporting week")
    df = frames[0]
    for f in frames[1:]:
        df = df.unionByName(f, allowMissingColumns=True)
    return df


def _derive_state(df):
    """Derive state from rsp_id prefix using a Spark map expression."""
    state_map_expr = F.create_map(
        *[item for pair in _RSP_STATE_MAP.items() for item in (F.lit(pair[0]), F.lit(pair[1]))]
    )
    return df.withColumn(
        "state",
        F.coalesce(
            state_map_expr[F.upper(F.substring(F.col("rsp_id"), 1, 3))],
            F.lit("UNKNOWN"),
        ),
    )


def extract(spark, cfg, log):
    week_dates = _week_dates(cfg.run_date)
    log.info("Reporting week: %s → %s", week_dates[0], week_dates[-1])

    log.info("Reading activation SLA data")
    df_activation = _read_date_range(
        spark, cfg.s3_bucket, "customer/rsp_activation_sla", week_dates, log
    )
    log.info("Activation SLA rows: %d", df_activation.count())

    log.info("Reading outage incidents data")
    df_outages = _read_date_range(
        spark, cfg.s3_bucket, "network/outage_incidents", week_dates, log
    )
    log.info("Outage incident rows: %d", df_outages.count())

    log.info("Reading CVC throughput data")
    df_cvc = _read_date_range(
        spark, cfg.s3_bucket, "network/cvc_throughput_daily", week_dates, log
    )
    log.info("CVC throughput rows: %d", df_cvc.count())

    return df_activation, df_outages, df_cvc


def _build_activation_metrics(df_activation, period, log):
    log.info("Computing activation SLA compliance metrics")
    df = _derive_state(df_activation)
    # Assume columns: rsp_id, technology, activation_date, sla_met (boolean)
    df = df.withColumn("sla_met_int", F.col("sla_met").cast(IntegerType()))
    df_agg = df.groupBy("state", "technology").agg(
        F.count("*").alias("total_activations"),
        F.sum("sla_met_int").alias("sla_compliant"),
    ).withColumn(
        "compliance_pct",
        F.when(F.col("total_activations") > 0,
               F.col("sla_compliant").cast(DoubleType()) / F.col("total_activations").cast(DoubleType()) * 100.0
        ).otherwise(F.lit(None).cast(DoubleType())),
    )

    df_metrics = df_agg.select(
        F.lit("ACTIVATION").alias("metric_domain"),
        F.lit("activation_sla_compliance_pct").alias("metric_name"),
        F.lit("state_technology").alias("dimension"),
        F.concat_ws("|", F.col("state"), F.col("technology")).alias("dimension_value"),
        F.lit(period).alias("period"),
        F.col("compliance_pct").alias("value"),
    )
    return df_metrics


def _build_msf_metrics(df_outages, period, log):
    log.info("Computing MSF count metrics")
    df = df_outages.filter(F.col("is_msf") == True)
    # Assume outages have a poi_id and state column, or derive state from poi prefix
    df = df.withColumn(
        "state",
        F.when(F.col("state").isNotNull(), F.col("state")).otherwise(F.lit("UNKNOWN")),
    )
    df_agg = df.groupBy("state").agg(
        F.count("*").alias("msf_count"),
    )
    df_metrics = df_agg.select(
        F.lit("RELIABILITY").alias("metric_domain"),
        F.lit("msf_count").alias("metric_name"),
        F.lit("state").alias("dimension"),
        F.col("state").alias("dimension_value"),
        F.lit(period).alias("period"),
        F.col("msf_count").cast(DoubleType()).alias("value"),
    )
    return df_metrics


def _build_cvc_metrics(df_cvc, period, log):
    log.info("Computing CVC congestion metrics")
    # Assume columns: poi_id, state, congestion_hours
    df = df_cvc.withColumn(
        "state",
        F.when(F.col("state").isNotNull(), F.col("state")).otherwise(F.lit("UNKNOWN")),
    )
    df_agg = df.groupBy("state").agg(
        F.avg("congestion_hours").alias("avg_congestion_hours"),
        F.count(F.when(F.col("congestion_hours") > 0, 1)).alias("congested_poi_count"),
    )
    df_metrics = df_agg.select(
        F.lit("CVC").alias("metric_domain"),
        F.lit("avg_congestion_hours").alias("metric_name"),
        F.lit("state").alias("dimension"),
        F.col("state").alias("dimension_value"),
        F.lit(period).alias("period"),
        F.col("avg_congestion_hours").alias("value"),
    )
    return df_metrics


def transform(sources, cfg, log):
    df_activation, df_outages, df_cvc = sources
    week_dates = _week_dates(cfg.run_date)
    period = f"{week_dates[0]}/{week_dates[-1]}"

    df_act_metrics = _build_activation_metrics(df_activation, period, log)
    df_msf_metrics = _build_msf_metrics(df_outages, period, log)
    df_cvc_metrics = _build_cvc_metrics(df_cvc, period, log)

    log.info("Unioning all metric domains into long DataFrame")
    df_all = df_act_metrics.unionByName(df_msf_metrics).unionByName(df_cvc_metrics)

    df_all = df_all.withColumn("run_date", F.lit(cfg.run_date))
    df_all = add_audit_columns(df_all, job_name=_JOB_NAME, run_id=cfg.run_id)

    row_count = df_all.count()
    log.info("Total ACCC metrics produced: %d rows", row_count)
    return df_all


def load(df, cfg, log):
    target_path = s3_partition_path(cfg.s3_bucket, "compliance", "accc_metrics", cfg.run_date)
    log.info("Writing ACCC metrics to %s", target_path)
    write_parquet(df, target_path, mode="overwrite")
    log.info("Registering Glue partition: nnn_compliance.accc_metrics")
    register_partition(
        database="nnn_compliance",
        table="accc_metrics",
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
            .expect_no_nulls(["metric_name", "dimension_value"])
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
