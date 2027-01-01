"""Reusable PySpark data quality checks for Commerce Lake."""

from __future__ import annotations

import logging
from typing import Iterable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("CommerceLake-DataQuality")


class DataQualityException(Exception):
    """Custom exception raised when a critical data quality check fails."""


def _as_list(columns: str | Iterable[str]) -> list[str]:
    if isinstance(columns, str):
        return [columns]
    return list(columns)


def check_row_count_positive(df: DataFrame, table_name: str) -> int:
    """Verifies that a table contains at least one record."""
    row_count = df.count()
    if row_count <= 0:
        msg = f"Data Quality Check Failed: Table '{table_name}' is empty (0 rows)."
        logger.error(msg)
        raise DataQualityException(msg)
    logger.info("[PASSED] Table '%s' contains %s rows.", table_name, f"{row_count:,}")
    return row_count


def check_no_null_primary_keys(
    df: DataFrame, pk_column: str | Iterable[str], table_name: str
) -> None:
    """Verifies primary key column(s) contain zero NULL values or empty strings."""
    pk_cols = _as_list(pk_column)
    schema_map = {f.name: f.dataType for f in df.schema.fields}

    condition = None
    for col_name in pk_cols:
        col_expr = F.col(col_name).isNull()
        if isinstance(schema_map.get(col_name), StringType):
            col_expr = col_expr | (F.trim(F.col(col_name)) == "")
        condition = col_expr if condition is None else (condition | col_expr)

    null_count = df.filter(condition).count()
    if null_count > 0:
        msg = (
            f"Data Quality Check Failed: Found {null_count:,} NULL/empty "
            f"primary keys in '{table_name}({', '.join(pk_cols)})'."
        )
        logger.error(msg)
        raise DataQualityException(msg)
    logger.info(
        "[PASSED] Primary key '%s.%s' has zero NULL/empty values.",
        table_name,
        ",".join(pk_cols),
    )


def check_primary_key_uniqueness(
    df: DataFrame, pk_column: str | Iterable[str], table_name: str
) -> None:
    """Verifies single or composite primary key uniqueness."""
    pk_cols = _as_list(pk_column)
    total_rows = df.count()
    distinct_keys = df.select(*pk_cols).distinct().count()

    if total_rows != distinct_keys:
        duplicates = total_rows - distinct_keys
        msg = (
            f"Data Quality Check Failed: Found {duplicates:,} duplicate "
            f"primary keys in '{table_name}({', '.join(pk_cols)})'."
        )
        logger.error(msg)
        raise DataQualityException(msg)
    logger.info(
        "[PASSED] Primary key '%s.%s' is unique across all %s rows.",
        table_name,
        ",".join(pk_cols),
        f"{total_rows:,}",
    )


def check_non_negative_columns(
    df: DataFrame, columns: Iterable[str], table_name: str
) -> None:
    """Verifies numeric columns contain no negative values (NULLs allowed)."""
    for col_name in columns:
        neg_count = df.filter(F.col(col_name) < 0).count()
        if neg_count > 0:
            msg = (
                f"Data Quality Check Failed: Found {neg_count:,} negative "
                f"values in '{table_name}.{col_name}'."
            )
            logger.error(msg)
            raise DataQualityException(msg)
        logger.info("[PASSED] '%s.%s' has no negative values.", table_name, col_name)


def check_accepted_values(
    df: DataFrame, column: str, allowed_values: Iterable[str], table_name: str
) -> None:
    """Verifies non-null values belong to an allowed domain set."""
    allowed = list(allowed_values)
    invalid_count = df.filter(
        F.col(column).isNotNull() & (~F.col(column).isin(allowed))
    ).count()
    if invalid_count > 0:
        msg = (
            f"Data Quality Check Failed: Found {invalid_count:,} invalid values "
            f"in '{table_name}.{column}' (allowed: {allowed})."
        )
        logger.error(msg)
        raise DataQualityException(msg)
    logger.info("[PASSED] '%s.%s' values are within allowed set.", table_name, column)


def check_referential_integrity(
    child_df: DataFrame,
    parent_df: DataFrame,
    fk_col: str,
    pk_col: str,
    child_name: str,
    parent_name: str,
) -> None:
    """Verifies non-null foreign keys in child_df exist in parent_df."""
    orphan_count = (
        child_df.filter(F.col(fk_col).isNotNull())
        .select(F.col(fk_col).alias("_fk"))
        .join(
            parent_df.select(F.col(pk_col).alias("_pk")).distinct(),
            on=F.col("_fk") == F.col("_pk"),
            how="left_anti",
        )
        .count()
    )
    if orphan_count > 0:
        msg = (
            f"Data Quality Check Failed: Found {orphan_count:,} orphan keys in "
            f"'{child_name}.{fk_col}' missing from '{parent_name}.{pk_col}'."
        )
        logger.error(msg)
        raise DataQualityException(msg)
    logger.info(
        "[PASSED] Referential integrity '%s.%s' -> '%s.%s'.",
        child_name,
        fk_col,
        parent_name,
        pk_col,
    )


def run_table_quality_checks(
    df: DataFrame, pk_column: str | Iterable[str], table_name: str
) -> None:
    """Runs baseline mandatory data quality assertions on a DataFrame."""
    check_row_count_positive(df, table_name)
    check_no_null_primary_keys(df, pk_column, table_name)
    check_primary_key_uniqueness(df, pk_column, table_name)
