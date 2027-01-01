"""Unit tests for the Commerce Lake Data Quality framework."""

from __future__ import annotations

import pytest
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from data_quality import (
    DataQualityException,
    check_accepted_values,
    check_non_negative_columns,
    check_referential_integrity,
    run_table_quality_checks,
)


def test_quality_checks_pass_on_valid_data(spark):
    schema = StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("order_status", StringType(), True),
            StructField("price", DoubleType(), True),
        ]
    )
    df = spark.createDataFrame(
        [("O1", "delivered", 10.0), ("O2", "shipped", 0.0)], schema
    )
    run_table_quality_checks(df, "order_id", "orders")
    check_accepted_values(df, "order_status", ["delivered", "shipped"], "orders")
    check_non_negative_columns(df, ["price"], "orders")


def test_quality_check_catches_null_primary_key(spark):
    schema = StructType([StructField("order_id", StringType(), True)])
    df = spark.createDataFrame([(None,), ("ORD_100",)], schema)
    with pytest.raises(DataQualityException):
        run_table_quality_checks(df, pk_column="order_id", table_name="test_table")


def test_quality_check_catches_duplicate_composite_key(spark):
    schema = StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("order_item_id", StringType(), True),
        ]
    )
    df = spark.createDataFrame([("O1", "1"), ("O1", "1")], schema)
    with pytest.raises(DataQualityException):
        run_table_quality_checks(df, ["order_id", "order_item_id"], "order_items")


def test_quality_check_catches_negative_values(spark):
    schema = StructType([StructField("price", DoubleType(), True)])
    df = spark.createDataFrame([(-5.0,)], schema)
    with pytest.raises(DataQualityException):
        check_non_negative_columns(df, ["price"], "order_items")


def test_quality_check_catches_invalid_domain_value(spark):
    schema = StructType([StructField("order_status", StringType(), True)])
    df = spark.createDataFrame([("bogus_status",)], schema)
    with pytest.raises(DataQualityException):
        check_accepted_values(df, "order_status", ["delivered", "shipped"], "orders")


def test_quality_check_catches_orphan_foreign_key(spark):
    child = spark.createDataFrame(
        [("O1", "C1"), ("O2", "C_MISSING")], ["order_id", "customer_id"]
    )
    parent = spark.createDataFrame([("C1",)], ["customer_id"])
    with pytest.raises(DataQualityException):
        check_referential_integrity(
            child, parent, "customer_id", "customer_id", "orders", "customers"
        )
