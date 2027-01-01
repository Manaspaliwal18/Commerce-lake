"""Unit tests exercising the real production Silver transformation functions."""

from __future__ import annotations

from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType, TimestampType

from silver_transforms import (
    transform_customers,
    transform_order_items,
    transform_orders,
    transform_products,
)


def test_transform_orders_cleans_casts_and_deduplicates(spark):
    schema = StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("order_status", StringType(), True),
            StructField("order_purchase_timestamp", StringType(), True),
            StructField("order_approved_at", StringType(), True),
            StructField("order_delivered_carrier_date", StringType(), True),
            StructField("order_delivered_customer_date", StringType(), True),
            StructField("order_estimated_delivery_date", StringType(), True),
        ]
    )
    rows = [
        (
            "ORD_001",
            "CUST_A",
            "  DELIVERED  ",
            "2023-01-01 10:00:00",
            "2023-01-01 10:30:00",
            "2023-01-02 08:00:00",
            "2023-01-04 12:00:00",
            "2023-01-05 00:00:00",
        ),
        (
            "ORD_001",
            "CUST_A",
            "delivered",
            "2023-01-01 10:00:00",
            "2023-01-01 10:30:00",
            "2023-01-02 08:00:00",
            "2023-01-04 12:00:00",
            "2023-01-05 00:00:00",
        ),
        (
            "ORD_002",
            "CUST_B",
            " Shipped ",
            "2023-01-02 12:00:00",
            None,
            None,
            None,
            "2023-01-06 00:00:00",
        ),
    ]
    df_out = transform_orders(spark.createDataFrame(rows, schema))

    assert df_out.count() == 2
    fields = {f.name: f.dataType for f in df_out.schema}
    assert isinstance(fields["order_purchase_timestamp"], TimestampType)
    assert isinstance(fields["order_estimated_delivery_date"], TimestampType)

    statuses = {r["order_id"]: r["order_status"] for r in df_out.collect()}
    assert statuses == {"ORD_001": "delivered", "ORD_002": "shipped"}


def test_transform_order_items_composite_dedup_and_types(spark):
    schema = StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("order_item_id", StringType(), True),
            StructField("product_id", StringType(), True),
            StructField("seller_id", StringType(), True),
            StructField("shipping_limit_date", StringType(), True),
            StructField("price", StringType(), True),
            StructField("freight_value", StringType(), True),
        ]
    )
    rows = [
        ("O1", "1", "P1", "S1", "2023-01-10 00:00:00", "49.90", "10.10"),
        ("O1", "1", "P1", "S1", "2023-01-10 00:00:00", "49.90", "10.10"),
        ("O1", "2", "P2", "S1", "2023-01-10 00:00:00", "20.00", "5.00"),
    ]
    df_out = transform_order_items(spark.createDataFrame(rows, schema))
    assert df_out.count() == 2
    fields = {f.name: f.dataType for f in df_out.schema}
    assert isinstance(fields["order_item_id"], IntegerType)
    assert isinstance(fields["price"], DoubleType)
    assert isinstance(fields["freight_value"], DoubleType)


def test_transform_products_fixes_typos_and_joins_translation(spark):
    prod_schema = StructType(
        [
            StructField("product_id", StringType(), True),
            StructField("product_category_name", StringType(), True),
            StructField("product_name_lenght", StringType(), True),
            StructField("product_description_lenght", StringType(), True),
            StructField("product_photos_qty", StringType(), True),
            StructField("product_weight_g", StringType(), True),
            StructField("product_length_cm", StringType(), True),
            StructField("product_height_cm", StringType(), True),
            StructField("product_width_cm", StringType(), True),
        ]
    )
    trans_schema = StructType(
        [
            StructField("product_category_name", StringType(), True),
            StructField("product_category_name_english", StringType(), True),
        ]
    )
    df_prod = spark.createDataFrame(
        [
            ("P1", "beleza_saude", "40.0", "200.0", "2.0", "250.0", "15", "10", "12"),
            ("P2", None, "10.0", "50.0", "1.0", "100.0", "10", "5", "5"),
        ],
        prod_schema,
    )
    df_trans = spark.createDataFrame([("beleza_saude", "health_beauty")], trans_schema)

    df_out = transform_products(df_prod, df_trans)
    assert "product_name_length" in df_out.columns
    assert "product_name_lenght" not in df_out.columns

    rows = {r["product_id"]: r for r in df_out.collect()}
    assert rows["P1"]["product_category_name_english"] == "health_beauty"
    assert rows["P1"]["product_name_length"] == 40
    assert rows["P2"]["product_category_name"] == "unknown"
    assert rows["P2"]["product_category_name_english"] == "unknown"


def test_transform_customers_normalizes_zip_city_state(spark):
    schema = StructType(
        [
            StructField("customer_id", StringType(), True),
            StructField("customer_unique_id", StringType(), True),
            StructField("customer_zip_code_prefix", StringType(), True),
            StructField("customer_city", StringType(), True),
            StructField("customer_state", StringType(), True),
        ]
    )
    df_out = transform_customers(
        spark.createDataFrame([("C1", "U1", "1037", "  Sao Paulo ", " sp ")], schema)
    )
    row = df_out.first()
    assert row["customer_zip_code_prefix"] == "01037"
    assert row["customer_city"] == "sao paulo"
    assert row["customer_state"] == "SP"
