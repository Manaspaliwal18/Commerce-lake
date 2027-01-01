"""Pure PySpark transformation functions for the Silver layer.

Each function accepts Bronze DataFrame(s) and returns a cleaned, typed,
deduplicated Silver DataFrame so unit tests exercise exact production logic.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType


def _clean_text(col_name: str, case: str = "lower"):
    trimmed = F.trim(F.col(col_name))
    if case == "upper":
        return F.upper(trimmed)
    return F.lower(trimmed)


def _to_int_safe(col_name: str):
    """Parse strings like '40.0' or '40' into IntegerType safely."""
    return F.col(col_name).cast(DoubleType()).cast(IntegerType())


def transform_orders(df_bronze: DataFrame) -> DataFrame:
    """Cast timestamps, normalize status text, and deduplicate orders on order_id."""
    return (
        df_bronze.withColumn("order_id", F.trim(F.col("order_id")))
        .withColumn("customer_id", F.trim(F.col("customer_id")))
        .withColumn("order_status", _clean_text("order_status", "lower"))
        .withColumn(
            "order_purchase_timestamp", F.to_timestamp("order_purchase_timestamp")
        )
        .withColumn("order_approved_at", F.to_timestamp("order_approved_at"))
        .withColumn(
            "order_delivered_carrier_date",
            F.to_timestamp("order_delivered_carrier_date"),
        )
        .withColumn(
            "order_delivered_customer_date",
            F.to_timestamp("order_delivered_customer_date"),
        )
        .withColumn(
            "order_estimated_delivery_date",
            F.to_timestamp("order_estimated_delivery_date"),
        )
        .dropDuplicates(["order_id"])
    )


def transform_order_items(df_bronze: DataFrame) -> DataFrame:
    """Cast numeric/date fields and deduplicate on (order_id, order_item_id)."""
    return (
        df_bronze.withColumn("order_id", F.trim(F.col("order_id")))
        .withColumn("order_item_id", _to_int_safe("order_item_id"))
        .withColumn("product_id", F.trim(F.col("product_id")))
        .withColumn("seller_id", F.trim(F.col("seller_id")))
        .withColumn("shipping_limit_date", F.to_timestamp("shipping_limit_date"))
        .withColumn("price", F.col("price").cast(DoubleType()))
        .withColumn("freight_value", F.col("freight_value").cast(DoubleType()))
        .dropDuplicates(["order_id", "order_item_id"])
    )


def transform_order_payments(df_bronze: DataFrame) -> DataFrame:
    """Cast numeric payment fields, normalize payment_type, and deduplicate."""
    return (
        df_bronze.withColumn("order_id", F.trim(F.col("order_id")))
        .withColumn("payment_sequential", _to_int_safe("payment_sequential"))
        .withColumn("payment_type", _clean_text("payment_type", "lower"))
        .withColumn("payment_installments", _to_int_safe("payment_installments"))
        .withColumn("payment_value", F.col("payment_value").cast(DoubleType()))
        .dropDuplicates(["order_id", "payment_sequential"])
    )


def transform_order_reviews(df_bronze: DataFrame) -> DataFrame:
    """Cast review score/timestamps and deduplicate on (review_id, order_id)."""
    return (
        df_bronze.withColumn("review_id", F.trim(F.col("review_id")))
        .withColumn("order_id", F.trim(F.col("order_id")))
        .withColumn("review_score", _to_int_safe("review_score"))
        .withColumn("review_creation_date", F.to_timestamp("review_creation_date"))
        .withColumn(
            "review_answer_timestamp", F.to_timestamp("review_answer_timestamp")
        )
        .filter(F.col("review_id").isNotNull() & F.col("order_id").isNotNull())
        .dropDuplicates(["review_id", "order_id"])
    )


def transform_customers(df_bronze: DataFrame) -> DataFrame:
    """Standardize city/state/zip formatting and deduplicate on customer_id."""
    return (
        df_bronze.withColumn("customer_id", F.trim(F.col("customer_id")))
        .withColumn("customer_unique_id", F.trim(F.col("customer_unique_id")))
        .withColumn(
            "customer_zip_code_prefix",
            F.lpad(F.trim(F.col("customer_zip_code_prefix")), 5, "0"),
        )
        .withColumn("customer_city", _clean_text("customer_city", "lower"))
        .withColumn("customer_state", _clean_text("customer_state", "upper"))
        .dropDuplicates(["customer_id"])
    )


def transform_category_translation(df_bronze: DataFrame) -> DataFrame:
    """Normalize Portuguese-to-English product category mapping."""
    return (
        df_bronze.withColumn(
            "product_category_name", _clean_text("product_category_name", "lower")
        )
        .withColumn(
            "product_category_name_english",
            _clean_text("product_category_name_english", "lower"),
        )
        .dropDuplicates(["product_category_name"])
    )


def transform_products(
    df_bronze: DataFrame, df_category_translation: DataFrame | None = None
) -> DataFrame:
    """Fix Olist typo column names, cast dimensions, and enrich English category."""
    df_clean = (
        df_bronze.withColumn("product_id", F.trim(F.col("product_id")))
        .withColumn(
            "product_category_name",
            F.coalesce(
                F.when(
                    F.trim(F.col("product_category_name")) == "", F.lit(None)
                ).otherwise(_clean_text("product_category_name", "lower")),
                F.lit("unknown"),
            ),
        )
        .withColumn("product_name_length", _to_int_safe("product_name_lenght"))
        .withColumn(
            "product_description_length", _to_int_safe("product_description_lenght")
        )
        .withColumn("product_photos_qty", _to_int_safe("product_photos_qty"))
        .withColumn("product_weight_g", F.col("product_weight_g").cast(DoubleType()))
        .withColumn("product_length_cm", F.col("product_length_cm").cast(DoubleType()))
        .withColumn("product_height_cm", F.col("product_height_cm").cast(DoubleType()))
        .withColumn("product_width_cm", F.col("product_width_cm").cast(DoubleType()))
        .drop("product_name_lenght", "product_description_lenght")
        .dropDuplicates(["product_id"])
    )

    if df_category_translation is not None:
        df_trans = transform_category_translation(df_category_translation).select(
            "product_category_name", "product_category_name_english"
        )
        df_clean = df_clean.join(
            df_trans, on="product_category_name", how="left"
        ).withColumn(
            "product_category_name_english",
            F.coalesce(
                F.col("product_category_name_english"),
                F.col("product_category_name"),
            ),
        )
    else:
        df_clean = df_clean.withColumn(
            "product_category_name_english", F.col("product_category_name")
        )

    return df_clean


def transform_sellers(df_bronze: DataFrame) -> DataFrame:
    """Standardize city/state/zip formatting and deduplicate on seller_id."""
    return (
        df_bronze.withColumn("seller_id", F.trim(F.col("seller_id")))
        .withColumn(
            "seller_zip_code_prefix",
            F.lpad(F.trim(F.col("seller_zip_code_prefix")), 5, "0"),
        )
        .withColumn("seller_city", _clean_text("seller_city", "lower"))
        .withColumn("seller_state", _clean_text("seller_state", "upper"))
        .dropDuplicates(["seller_id"])
    )
