"""Unit tests for the Gold Star Schema builders."""

from __future__ import annotations

from datetime import datetime

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from gold_star_schema import (
    build_dim_date,
    build_fact_order_items,
    build_fact_orders,
)


def test_gold_dim_date_and_fact_tables(spark):
    orders_schema = StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("order_status", StringType(), True),
            StructField("order_purchase_timestamp", TimestampType(), True),
            StructField("order_approved_at", TimestampType(), True),
            StructField("order_delivered_carrier_date", TimestampType(), True),
            StructField("order_delivered_customer_date", TimestampType(), True),
            StructField("order_estimated_delivery_date", TimestampType(), True),
        ]
    )
    df_orders = spark.createDataFrame(
        [
            (
                "O1",
                "C1",
                "delivered",
                datetime(2023, 1, 1, 10, 0),
                datetime(2023, 1, 1, 10, 30),
                datetime(2023, 1, 2, 10, 0),
                datetime(2023, 1, 8, 10, 0),
                datetime(2023, 1, 5, 0, 0),
            ),
            (
                "O2",
                "C2",
                "delivered",
                datetime(2023, 1, 3, 12, 0),
                datetime(2023, 1, 3, 12, 30),
                datetime(2023, 1, 4, 10, 0),
                datetime(2023, 1, 6, 10, 0),
                datetime(2023, 1, 10, 0, 0),
            ),
        ],
        orders_schema,
    )

    items_schema = StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("order_item_id", IntegerType(), True),
            StructField("product_id", StringType(), True),
            StructField("seller_id", StringType(), True),
            StructField("shipping_limit_date", TimestampType(), True),
            StructField("price", DoubleType(), True),
            StructField("freight_value", DoubleType(), True),
        ]
    )
    df_items = spark.createDataFrame(
        [
            ("O1", 1, "P1", "S1", datetime(2023, 1, 3, 0, 0), 50.0, 10.0),
            ("O1", 2, "P2", "S1", datetime(2023, 1, 3, 0, 0), 30.0, 5.0),
        ],
        items_schema,
    )

    payments_schema = StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("payment_sequential", IntegerType(), True),
            StructField("payment_type", StringType(), True),
            StructField("payment_installments", IntegerType(), True),
            StructField("payment_value", DoubleType(), True),
        ]
    )
    df_payments = spark.createDataFrame(
        [("O1", 1, "credit_card", 2, 95.0)], payments_schema
    )

    reviews_schema = StructType(
        [
            StructField("review_id", StringType(), True),
            StructField("order_id", StringType(), True),
            StructField("review_score", IntegerType(), True),
        ]
    )
    df_reviews = spark.createDataFrame(
        [("R1", "O1", 4), ("R2", "O1", 2)], reviews_schema
    )

    # dim_date spans Jan 1..Jan 3 inclusive (3 days)
    df_date = build_dim_date(spark, df_orders)
    assert df_date.count() == 3
    date_keys = {r["date_key"] for r in df_date.collect()}
    assert date_keys == {20230101, 20230102, 20230103}

    # fact_orders aggregates items, payments, reviews, and delivery lateness
    df_fact_orders = build_fact_orders(df_orders, df_items, df_payments, df_reviews)
    fact_map = {r["order_id"]: r for r in df_fact_orders.collect()}

    assert fact_map["O1"]["delivery_delay_days"] == 3
    assert fact_map["O1"]["is_delivered_late"] is True
    assert fact_map["O1"]["item_count"] == 2
    assert fact_map["O1"]["total_items_price"] == 80.0
    assert fact_map["O1"]["total_freight_value"] == 15.0
    assert fact_map["O1"]["total_payment_value"] == 95.0
    assert fact_map["O1"]["avg_review_score"] == 3.0

    assert fact_map["O2"]["delivery_delay_days"] == -4
    assert fact_map["O2"]["is_delivered_late"] is False
    assert fact_map["O2"]["item_count"] == 0
    assert fact_map["O2"]["total_payment_value"] == 0.0

    # fact_order_items calculates item_total_value and attaches keys
    df_fact_items = build_fact_order_items(df_items, df_orders)
    assert df_fact_items.count() == 2
    totals = {r["order_item_id"]: r["item_total_value"] for r in df_fact_items.collect()}
    assert totals == {1: 60.0, 2: 35.0}
