"""
Owner:    nnn-data-engineering
Domain:   wholesale
Type:     Anvil
Schedule: Ad-hoc backfill only
SLA:      N/A (backfill)
Source:   s3://{bucket}/wholesale/billing_raw_archive/{year}/{month}/*.csv  (legacy format)
          s3://{bucket}/wholesale/rsp_rate_tables/current/  (current rate table Parquet)
Target:   s3://{bucket}/wholesale/billing_history/billing_month={YYYY-MM}/
          Glue: nnn_wholesale.billing_history
Steps:
  1. Load the current RSP rate table (broadcast join)
  2. Iterate calendar months from start_date to end_date
  3. For each month: read legacy CSVs, apply schema standardisation (rename legacy columns),
     join rate table to compute line_total, deduplicate on invoice_line_id
  4. Write dynamic overwrite per billing_month partition; register Glue partition
  5. Checkpoint every 6 months to prune Spark lineage
"""
from __future__ import annotations

import argparse
import time
from datetime import date
from dateutil.relativedelta import relativedelta

import pyspark.sql.functions as F
from pyspark.sql.types import (
    DecimalType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from lib.config import load_config
from lib.logging_utils import get_logger
from lib.spark_session import build_spark_session
from lib.s3_utils import read_parquet, write_parquet
from lib.glue_utils import register_partition
from lib.transforms import deduplicate, add_audit_columns
from lib.dq_checks import DataQualityChecker
from lib.alerts import publish_job_success, publish_job_failure

_JOB_NAME = "nnn_wholesale_backfill_billing_history_anvil"
_CHECKPOINT_INTERVAL_MONTHS = 6

# Legacy CSV column mapping: old_name -> canonical_name
_LEGACY_COLUMN_MAP = {
    "inv_line_id":         "invoice_line_id",
    "invoice_line_id":     "invoice_line_id",   # already canonical
    "rsp":                 "rsp_id",
    "rsp_code":            "rsp_id",
    "rsp_id":              "rsp_id",
    "poi":                 "poi_id",
    "poi_code":            "poi_id",
    "poi_id":              "poi_id",
    "usage_gb":            "usage_gbps",
    "throughput_gbps":     "usage_gbps",
    "metered_gbps":        "usage_gbps",
    "usage_gbps":          "usage_gbps",
    "product_code":        "product_code",
    "billing_period":      "billing_period",
    "billing_month":       "billing_period",
    "invoice_date":        "invoice_date",
    "created_at":          "invoice_date",
    "inv_date":            "invoice_date",
    "currency":            "currency",
    "ccy":                 "currency",
}

_RATE_TABLE_SCHEMA = StructType([
    StructField("rsp_id", StringType(), False),
    StructField("product_code", StringType(), False),
    StructField("rate_per_gbps", DecimalType(12, 6), True),
    StructField("effective_from", StringType(), True),
    StructField("effective_to", StringType(), True),
])


def _month_range(start: date, end: date):
    """Yield the first day of each calendar month from start to end (inclusive)."""
    current = start.replace(day=1)
    end_month = end.replace(day=1)
    while current <= end_month:
        yield current
        current += relativedelta(months=1)


def _standardise_columns(df):
    """Rename legacy columns to canonical names. Unknown columns are passed through."""
    rename_map = {}
    for col in df.columns:
        canonical = _LEGACY_COLUMN_MAP.get(col.lower())
        if canonical and canonical != col:
            rename_map[col] = canonical

    for old_name, new_name in rename_map.items():
        df = df.withColumnRenamed(old_name, new_name)

    # Deduplicate column names that may have mapped to the same canonical name
    seen = {}
    final_cols = []
    for col in df.columns:
        lc = col.lower()
        if lc not in seen:
            seen[lc] = col
            final_cols.append(col)
    return df.select(final_cols)


def _ensure_required_columns(df, month_str: str):
    required = ["invoice_line_id", "rsp_id", "poi_id", "usage_gbps", "product_code"]
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(
            f"Month {month_str}: missing required columns after standardisation: {missing}. "
            f"Available: {df.columns}"
        )


def load_rate_table(spark, cfg, log):
    rate_path = f"s3://{cfg.s3_bucket}/wholesale/rsp_rate_tables/current/"
    log.info("Loading RSP rate table", extra={"path": rate_path})
    df_rates = read_parquet(spark, rate_path)
    log.info("Rate table loaded", extra={"rows": df_rates.count()})
    return df_rates


def extract_month(spark, cfg, log, month_start: date):
    year_str = month_start.strftime("%Y")
    month_str = month_start.strftime("%m")
    source_path = f"s3://{cfg.s3_bucket}/wholesale/billing_raw_archive/{year_str}/{month_str}/"
    log.info("Reading legacy billing CSV", extra={"path": source_path, "month": f"{year_str}-{month_str}"})
    df = (
        spark.read
        .option("header", "true")
        .option("escape", '"')
        .option("multiLine", "true")
        .csv(source_path)
    )
    return df


def transform_month(df_raw, df_rates, cfg, log, month_start: date):
    month_str = month_start.strftime("%Y-%m")

    # Normalise column names to lowercase, then apply legacy rename map
    df = df_raw.toDF(*[c.lower() for c in df_raw.columns])
    df = _standardise_columns(df)
    _ensure_required_columns(df, month_str)

    # Cast core columns
    df = (
        df
        .withColumn("rsp_id", F.col("rsp_id").cast(StringType()))
        .withColumn("poi_id", F.col("poi_id").cast(StringType()))
        .withColumn("product_code", F.col("product_code").cast(StringType()))
        .withColumn("usage_gbps", F.col("usage_gbps").cast(DoubleType()))
        .withColumn("invoice_line_id", F.col("invoice_line_id").cast(StringType()))
    )

    if "currency" not in df.columns:
        df = df.withColumn("currency", F.lit("AUD"))

    if "invoice_date" not in df.columns:
        df = df.withColumn("invoice_date", F.lit(None).cast(TimestampType()))

    # Drop records with null usage (cannot compute line_total)
    before = df.count()
    df = df.filter(F.col("usage_gbps").isNotNull() & (F.col("usage_gbps") >= 0.0))
    dropped = before - df.count()
    if dropped > 0:
        log.warning("Dropped null/negative usage rows", extra={"month": month_str, "dropped": dropped})

    # Standardise rate table columns
    df_rates_clean = df_rates.toDF(*[c.lower() for c in df_rates.columns])
    df_rates_clean = (
        df_rates_clean
        .withColumn("rsp_id", F.col("rsp_id").cast(StringType()))
        .withColumn("product_code", F.col("product_code").cast(StringType()))
        .withColumn("rate_per_gbps", F.col("rate_per_gbps").cast(DoubleType()))
        .select("rsp_id", "product_code", "rate_per_gbps")
    )

    # Join rate table on rsp_id + product_code; use default 0 if no rate found
    df = df.join(F.broadcast(df_rates_clean), on=["rsp_id", "product_code"], how="left")
    df = df.withColumn(
        "rate_per_gbps", F.coalesce(F.col("rate_per_gbps"), F.lit(0.0))
    )

    # Compute line total
    df = df.withColumn(
        "line_total",
        F.round(F.col("usage_gbps") * F.col("rate_per_gbps"), 2),
    )

    # Deduplicate on invoice_line_id, keeping first occurrence
    df = deduplicate(df, key_cols=["invoice_line_id"], order_col="invoice_date", descending=False)

    # Attach billing_month partition key
    df = df.withColumn("billing_month", F.lit(month_str))

    df = add_audit_columns(df, job_name=_JOB_NAME, run_id=cfg.run_id)

    log.info("Month transform complete", extra={"month": month_str, "rows": df.count()})
    return df


def load_month(df, cfg, log, month_start: date):
    month_str = month_start.strftime("%Y-%m")
    target_path = f"s3://{cfg.s3_bucket}/wholesale/billing_history/billing_month={month_str}/"
    log.info("Writing billing history partition", extra={"path": target_path, "month": month_str})
    write_parquet(df, target_path, partition_cols=["billing_month"], mode="overwrite")
    register_partition(
        database="nnn_wholesale",
        table="billing_history",
        partition_values={"billing_month": month_str},
        s3_location=target_path,
    )


def main(args):
    cfg = load_config(run_date=args.run_date, env=args.env)
    log = get_logger(__name__, job_name=_JOB_NAME, run_id=cfg.run_id)
    spark = build_spark_session(f"NNN_{_JOB_NAME.upper()}")
    spark.sparkContext.setCheckpointDir(cfg.checkpoint_dir + "/" + _JOB_NAME)

    start_date = date.fromisoformat(args.start_date)
    end_date = date.fromisoformat(args.end_date)
    months = list(_month_range(start_date, end_date))

    log.info(
        "Starting wholesale billing history backfill",
        extra={
            "start_date": str(start_date),
            "end_date": str(end_date),
            "total_months": len(months),
        },
    )

    t0 = time.time()
    total_rows = 0
    errors = []

    try:
        df_rates = load_rate_table(spark, cfg, log)

        for i, month_start in enumerate(months, start=1):
            month_str = month_start.strftime("%Y-%m")
            log.info("Processing month", extra={"month": month_str, "progress": f"{i}/{len(months)}"})

            try:
                df_raw = extract_month(spark, cfg, log, month_start)
                df_clean = transform_month(df_raw, df_rates, cfg, log, month_start)

                (
                    DataQualityChecker(df_clean, job_name=_JOB_NAME, cfg=cfg)
                    .expect_no_nulls(["invoice_line_id", "rsp_id"])
                    .run()
                )

                load_month(df_clean, cfg, log, month_start)
                month_rows = df_clean.count()
                total_rows += month_rows
                log.info("Month complete", extra={"month": month_str, "rows": month_rows})

            except Exception as month_exc:
                log.error(
                    "Month failed — skipping",
                    extra={"month": month_str, "error": str(month_exc)},
                )
                errors.append((month_str, str(month_exc)))

            # Clear plan cache every 6 months to bound memory growth across many partitions
            if i % _CHECKPOINT_INTERVAL_MONTHS == 0:
                log.info("Clearing catalog cache", extra={"after_months": i})
                spark.catalog.clearCache()

        if errors:
            log.warning(
                "Backfill completed with month errors",
                extra={"error_count": len(errors), "errors": errors},
            )

        publish_job_success(
            _JOB_NAME,
            row_count=total_rows,
            duration_secs=time.time() - t0,
            cfg=cfg,
        )

    except Exception as exc:
        publish_job_failure(_JOB_NAME, error=exc, cfg=cfg)
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=_JOB_NAME)
    parser.add_argument("--run-date", required=True, help="YYYY-MM-DD (logical run date)")
    parser.add_argument("--start-date", required=True, help="YYYY-MM-DD backfill start month (inclusive)")
    parser.add_argument("--end-date", required=True, help="YYYY-MM-DD backfill end month (inclusive)")
    parser.add_argument("--env", default="prod")
    main(parser.parse_args())
