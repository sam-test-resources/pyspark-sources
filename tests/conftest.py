"""Shared pytest fixtures for nnn_spark_jobs tests."""
from __future__ import annotations

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import FloatType, StringType, StructField, StructType

# ---------------------------------------------------------------------------
# Attempt to import project types; fall back to simple stubs when the full
# library is not installed (e.g. lightweight CI environments).
# ---------------------------------------------------------------------------
try:
    from lib.config import JobConfig  # type: ignore[import]
    from lib.spark_session import build_spark_session  # type: ignore[import]
except ImportError:
    import dataclasses

    @dataclasses.dataclass
    class JobConfig:  # type: ignore[no-redef]
        env: str
        run_date: str
        s3_bucket: str

    def build_spark_session(app_name: str) -> SparkSession:  # type: ignore[misc]
        return (
            SparkSession.builder.master("local[1]")
            .appName(app_name)
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.default.parallelism", "1")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Long-lived SparkSession shared across the entire test session."""
    session = build_spark_session("NNN_TEST")
    yield session
    session.stop()


@pytest.fixture()
def mock_cfg() -> JobConfig:
    """Minimal JobConfig for unit tests targeting the dev environment."""
    return JobConfig(env="dev", run_date="2024-01-15", s3_bucket="test-bucket")


@pytest.fixture()
def sample_cvc_df(spark: SparkSession):
    """Small CVC DataFrame with 5 rows for use in DQ / transformation tests."""
    schema = StructType(
        [
            StructField("poi_id", StringType(), nullable=False),
            StructField("rsp_id", StringType(), nullable=False),
            StructField("run_date", StringType(), nullable=False),
            StructField("gbps", FloatType(), nullable=True),
        ]
    )
    data = [
        ("POI001", "RSP01", "2024-01-15", 1.0),
        ("POI002", "RSP01", "2024-01-15", 2.5),
        ("POI003", "RSP02", "2024-01-15", 0.5),
        ("POI004", "RSP02", "2024-01-15", 10.0),
        ("POI005", "RSP03", "2024-01-15", None),
    ]
    return spark.createDataFrame(data, schema=schema)
