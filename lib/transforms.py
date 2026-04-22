from __future__ import annotations

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, Window
from pyspark.sql.types import TimestampType


def melt(
    df: DataFrame,
    id_vars: list[str],
    value_vars: list[str],
    var_name: str = "variable",
    value_name: str = "value",
) -> DataFrame:
    """Reshape a wide DataFrame to long format (pandas-style melt)."""
    # Build an array of (variable_name, value) structs then explode it once —
    # more efficient than multiple unions.
    struct_exprs = [
        F.struct(F.lit(col_name).alias(var_name), F.col(col_name).alias(value_name))
        for col_name in value_vars
    ]
    return (
        df.select(*id_vars, F.explode(F.array(*struct_exprs)).alias("_kv"))
        .select(*id_vars, F.col(f"_kv.{var_name}"), F.col(f"_kv.{value_name}"))
    )


def deduplicate(
    df: DataFrame,
    key_cols: list[str],
    order_col: str,
    descending: bool = True,
) -> DataFrame:
    """Keep one row per key_cols group, selecting the top row by order_col."""
    direction = F.desc(order_col) if descending else F.asc(order_col)
    window = Window.partitionBy(*key_cols).orderBy(direction)
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def add_audit_columns(
    df: DataFrame, *, job_name: str, run_id: str
) -> DataFrame:
    """Append standard audit columns to a DataFrame."""
    return (
        df.withColumn("_loaded_at", F.current_timestamp())
        .withColumn("_job_name", F.lit(job_name))
        .withColumn("_run_id", F.lit(run_id))
    )


def add_scd2_columns(
    df: DataFrame, key_cols: list[str], ts_col: str
) -> DataFrame:
    """Add SCD Type-2 tracking columns for an initial dimension load."""
    # valid_to is null for the current row; downstream merge logic will close it.
    return (
        df.withColumn("valid_from", F.col(ts_col))
        .withColumn("valid_to", F.lit(None).cast(TimestampType()))
        .withColumn("is_current", F.lit(True))
    )


def compute_rolling_aggregates(
    df: DataFrame,
    group_cols: list[str],
    metric_col: str,
    order_col: str,
    windows: list[int],
) -> DataFrame:
    """Add rolling average columns for each window size (in days) to df."""
    result = df
    for w in windows:
        # rowsBetween(-w, 0) looks back w rows relative to the current row.
        # For time-ordered daily data this corresponds to a w-day trailing window.
        window_spec = (
            Window.partitionBy(*group_cols)
            .orderBy(F.col(order_col).cast("long"))
            .rowsBetween(-(w - 1), 0)
        )
        result = result.withColumn(
            f"{metric_col}_avg_{w}d",
            F.avg(F.col(metric_col)).over(window_spec),
        )
    return result
