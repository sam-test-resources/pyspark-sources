from __future__ import annotations

import boto3
from pyspark.sql import DataFrame, SparkSession


def s3_partition_path(
    bucket: str, domain: str, table: str, run_date: str
) -> str:
    """Return the canonical S3 path for a daily partition."""
    return f"s3://{bucket}/{domain}/{table}/run_date={run_date}/"


def read_parquet(spark: SparkSession, path: str) -> DataFrame:
    """Read Parquet files from an S3 path into a DataFrame."""
    return spark.read.parquet(path)


def write_parquet(
    df: DataFrame,
    path: str,
    *,
    partition_cols: list[str] | None = None,
    mode: str = "overwrite",
) -> None:
    """Write a DataFrame as Parquet to S3, optionally partitioned."""
    writer = df.write.mode(mode).format("parquet")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.save(path)


def list_s3_prefixes(bucket: str, prefix: str) -> list[str]:
    """List immediate child prefixes under bucket/prefix and return full s3:// URIs."""
    s3 = boto3.client("s3")
    # Ensure the prefix has a trailing slash so we list one level down.
    normalised_prefix = prefix if prefix.endswith("/") else f"{prefix}/"
    paginator = s3.get_paginator("list_objects_v2")
    pages = paginator.paginate(
        Bucket=bucket, Prefix=normalised_prefix, Delimiter="/"
    )
    prefixes: list[str] = []
    for page in pages:
        for common_prefix in page.get("CommonPrefixes", []):
            key = common_prefix["Prefix"]
            prefixes.append(f"s3://{bucket}/{key}")
    return prefixes
