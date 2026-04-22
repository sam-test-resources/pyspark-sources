"""
Owner:    nnn-data-engineering
Domain:   network
Type:     Melt
Schedule: Weekly on Monday at 07:00 AEST
SLA:      4 hours
Source:   s3://{bucket}/network/poi_traffic_wide_weekly/run_date={run_date}/
Target:   s3://{bucket}/network/poi_traffic_long_weekly/run_date={run_date}/
          Glue: nnn_network.poi_traffic_long_weekly
Steps:
  1. Read wide POI traffic weekly Parquet (one column per RSP, e.g. rsp_001_gbps)
  2. Detect RSP throughput columns dynamically by naming convention *_gbps
  3. Melt wide → long: (poi_id, run_week, rsp_id, gbps)
  4. Parse rsp_id from column name; add metric_name constant
  5. Add audit columns, write partitioned Parquet, register Glue partition
"""
from __future__ import annotations

import argparse
import re
import time

import pyspark.sql.functions as F
from pyspark.sql.types import DoubleType, StringType

from lib.config import load_config
from lib.logging_utils import get_logger
from lib.spark_session import build_spark_session
from lib.s3_utils import read_parquet, write_parquet, s3_partition_path
from lib.glue_utils import register_partition
from lib.transforms import melt, add_audit_columns
from lib.dq_checks import DataQualityChecker
from lib.alerts import publish_job_success, publish_job_failure

_JOB_NAME = "nnn_network_poi_traffic_wide_to_long_weekly"

# RSP column pattern: rsp_<id>_gbps  (e.g. rsp_001_gbps, rsp_tpg_gbps)
_RSP_COL_PATTERN = re.compile(r"^(rsp_[a-z0-9]+)_gbps$", re.IGNORECASE)

# Fixed identifier and metadata columns that must NOT be melted
_ID_COLS = ["poi_id", "run_week"]


def _detect_rsp_columns(df):
    """Return a list of column names that match the RSP throughput naming convention."""
    rsp_cols = [c for c in df.columns if _RSP_COL_PATTERN.match(c)]
    return rsp_cols


def extract(spark, cfg, log):
    source_path = s3_partition_path(cfg.s3_bucket, "network", "poi_traffic_wide_weekly", cfg.run_date)
    log.info("Reading wide POI traffic weekly", extra={"path": source_path})
    df = read_parquet(spark, source_path)
    log.info("Wide rows loaded", extra={"row_count": df.count(), "columns": df.columns})
    return df


def transform(df_raw, cfg, log):
    # Normalise column names to lowercase
    df = df_raw.toDF(*[c.lower() for c in df_raw.columns])

    rsp_cols = _detect_rsp_columns(df)
    if not rsp_cols:
        raise ValueError(
            f"No RSP throughput columns detected in schema: {df.columns}. "
            "Expected columns matching pattern rsp_<id>_gbps."
        )
    log.info("Detected RSP value columns", extra={"rsp_cols": rsp_cols, "count": len(rsp_cols)})

    # Melt wide → long; value column renamed to 'gbps'
    df_long = melt(
        df,
        id_vars=_ID_COLS,
        value_vars=rsp_cols,
        var_name="rsp_col",
        value_name="gbps",
    )

    # Parse rsp_id from the column name (strip trailing _gbps suffix)
    df_long = df_long.withColumn(
        "rsp_id",
        F.regexp_extract(F.col("rsp_col"), r"^(rsp_[a-z0-9]+)_gbps$", 1),
    ).drop("rsp_col")

    # Cast gbps to double; null out unparseable values
    df_long = df_long.withColumn("gbps", F.col("gbps").cast(DoubleType()))

    # Drop rows where gbps is null (RSP not active for that POI that week)
    before = df_long.count()
    df_long = df_long.filter(F.col("gbps").isNotNull())
    log.info(
        "Filtered null gbps rows",
        extra={"before": before, "after": df_long.count()},
    )

    # Add constant metric_name for downstream consumers
    df_long = df_long.withColumn("metric_name", F.lit("throughput_gbps"))

    # Attach partition key
    df_long = df_long.withColumn("run_date", F.lit(cfg.run_date))

    df_long = add_audit_columns(df_long, job_name=_JOB_NAME, run_id=cfg.run_id)

    log.info("Melt transform complete", extra={"output_rows": df_long.count()})
    return df_long


def load(df, cfg, log):
    target_path = s3_partition_path(cfg.s3_bucket, "network", "poi_traffic_long_weekly", cfg.run_date)
    log.info("Writing long POI traffic weekly", extra={"path": target_path})
    write_parquet(df, target_path, partition_cols=["run_date"])
    register_partition(
        database="nnn_network",
        table="poi_traffic_long_weekly",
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
            .expect_no_nulls(["poi_id", "rsp_id", "gbps"])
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
