from __future__ import annotations

from pyspark.sql import SparkSession


_DEFAULT_CONF: dict[str, str] = {
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.sources.partitionOverwriteMode": "dynamic",
    "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
    "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    "spark.hadoop.fs.s3a.fast.upload": "true",
    # Hive catalog implementation enables Glue Data Catalog on EMR.
    "spark.sql.catalogImplementation": "hive",
}


def build_spark_session(
    app_name: str, extra_conf: dict[str, str] | None = None
) -> SparkSession:
    """Create or retrieve a SparkSession with NNN standard settings."""
    merged = {**_DEFAULT_CONF, **(extra_conf or {})}
    builder = SparkSession.builder.appName(app_name)
    for key, value in merged.items():
        builder = builder.config(key, value)
    return builder.enableHiveSupport().getOrCreate()
