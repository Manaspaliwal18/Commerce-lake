"""PySpark Gold Star Schema builder for Commerce Lake.

Builds 4 dimension tables and 2 fact tables from Silver Parquet:
  - dim_date
  - dim_customers
  - dim_products
  - dim_sellers
  - fact_orders
  - fact_order_items
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

from config import GOLD_DIR, SILVER_DIR

# Ordered so dimensions always precede facts
STAR_SCHEMA_LOAD_ORDER = [
    "dim_date",
    "dim_customers",
    "dim_products",
    "dim_sellers",
    "fact_orders",
    "fact_order_items",
]


def build_dim_date(spark: SparkSession, df_orders: DataFrame) -> DataFrame:
    """Generate a calendar date dimension spanning min..max order purchase dates."""
    bounds = df_orders.select(
        F.to_date(F.min("order_purchase_timestamp")).alias("min_date"),
        F.to_date(F.max("order_purchase_timestamp")).alias("max_date"),
    ).first()

    if bounds is None or bounds["min_date"] is None or bounds["max_date"] is None:
        raise ValueError("Cannot build dim_date: order_purchase_timestamp has no valid dates.")

    min_date = bounds["min_date"].isoformat()
    max_date = bounds["max_date"].isoformat()

    return (
        spark.sql(
            f"SELECT explode(sequence(to_date('{min_date}'), to_date('{max_date}'), interval 1 day)) AS full_date"
        )
        .withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast(IntegerType()))
        .withColumn("year", F.year("full_date"))
        .withColumn("quarter", F.quarter("full_date"))
        .withColumn("month", F.month("full_date"))
        .withColumn("month_name", F.date_format("full_date", "MMMM"))
        .withColumn("day", F.dayofmonth("full_date"))
        .withColumn("day_of_week", F.dayofweek("full_date"))
        .withColumn("is_weekend", F.col("day_of_week").isin([1, 7]))
        .select(
            "date_key",
            "full_date",
            "year",
            "quarter",
            "month",
            "month_name",
            "day",
            "day_of_week",
            "is_weekend",
        )
    )


def build_dim_customers(df_customers: DataFrame) -> DataFrame:
    return df_customers.select(
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
    ).dropDuplicates(["customer_id"])


def build_dim_products(df_products: DataFrame) -> DataFrame:
    return df_products.select(
        "product_id",
        "product_category_name",
        "product_category_name_english",
        "product_name_length",
        "product_description_length",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
    ).dropDuplicates(["product_id"])


def build_dim_sellers(df_sellers: DataFrame) -> DataFrame:
    return df_sellers.select(
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state",
    ).dropDuplicates(["seller_id"])


def build_fact_orders(
    df_orders: DataFrame,
    df_order_items: DataFrame,
    df_order_payments: DataFrame,
    df_order_reviews: DataFrame,
) -> DataFrame:
    """Build order-grain fact table enriched with delivery, payment, item & review metrics."""
    items_agg = df_order_items.groupBy("order_id").agg(
        F.count("order_item_id").cast(IntegerType()).alias("item_count"),
        F.round(F.sum("price"), 2).alias("total_items_price"),
        F.round(F.sum("freight_value"), 2).alias("total_freight_value"),
    )

    payments_agg = df_order_payments.groupBy("order_id").agg(
        F.round(F.sum("payment_value"), 2).alias("total_payment_value"),
        F.count("payment_sequential").cast(IntegerType()).alias("payment_count"),
    )

    reviews_agg = df_order_reviews.groupBy("order_id").agg(
        F.round(F.avg("review_score"), 2).alias("avg_review_score"),
    )

    return (
        df_orders.join(items_agg, on="order_id", how="left")
        .join(payments_agg, on="order_id", how="left")
        .join(reviews_agg, on="order_id", how="left")
        .withColumn(
            "order_date_key",
            F.date_format("order_purchase_timestamp", "yyyyMMdd").cast(IntegerType()),
        )
        .withColumn(
            "delivery_delay_days",
            F.when(
                F.col("order_delivered_customer_date").isNotNull()
                & F.col("order_estimated_delivery_date").isNotNull(),
                F.datediff(
                    F.col("order_delivered_customer_date"),
                    F.col("order_estimated_delivery_date"),
                ),
            ).otherwise(F.lit(None).cast(IntegerType())),
        )
        .withColumn(
            "is_delivered_late",
            F.when(F.col("delivery_delay_days").isNotNull(), F.col("delivery_delay_days") > 0)
            .otherwise(F.lit(False)),
        )
        .withColumn("item_count", F.coalesce(F.col("item_count"), F.lit(0)))
        .withColumn("total_items_price", F.coalesce(F.col("total_items_price"), F.lit(0.0)))
        .withColumn("total_freight_value", F.coalesce(F.col("total_freight_value"), F.lit(0.0)))
        .withColumn("total_payment_value", F.coalesce(F.col("total_payment_value"), F.lit(0.0)))
        .withColumn("payment_count", F.coalesce(F.col("payment_count"), F.lit(0)))
        .select(
            "order_id",
            "customer_id",
            "order_date_key",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
            "delivery_delay_days",
            "is_delivered_late",
            "item_count",
            "total_items_price",
            "total_freight_value",
            "total_payment_value",
            "payment_count",
            "avg_review_score",
        )
    )


def build_fact_order_items(
    df_order_items: DataFrame, df_orders: DataFrame
) -> DataFrame:
    """Build line-item grain fact table referencing orders, customers, products, sellers, dates."""
    order_keys = df_orders.select(
        "order_id",
        "customer_id",
        F.date_format("order_purchase_timestamp", "yyyyMMdd")
        .cast(IntegerType())
        .alias("order_date_key"),
    )

    return (
        df_order_items.join(order_keys, on="order_id", how="inner")
        .withColumn(
            "item_total_value",
            F.round(
                F.coalesce(F.col("price"), F.lit(0.0))
                + F.coalesce(F.col("freight_value"), F.lit(0.0)),
                2,
            ),
        )
        .select(
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "customer_id",
            "order_date_key",
            "shipping_limit_date",
            "price",
            "freight_value",
            "item_total_value",
        )
    )


def build_star_schema(
    spark: SparkSession,
    silver_dir: Path = SILVER_DIR,
    gold_dir: Path = GOLD_DIR,
) -> dict[str, int]:
    """Reads Silver Parquet tables, constructs all Gold tables, and saves Parquet outputs."""
    gold_dir.mkdir(parents=True, exist_ok=True)

    df_orders = spark.read.parquet(str(silver_dir / "orders"))
    df_order_items = spark.read.parquet(str(silver_dir / "order_items"))
    df_order_payments = spark.read.parquet(str(silver_dir / "order_payments"))
    df_order_reviews = spark.read.parquet(str(silver_dir / "order_reviews"))
    df_customers = spark.read.parquet(str(silver_dir / "customers"))
    df_products = spark.read.parquet(str(silver_dir / "products"))
    df_sellers = spark.read.parquet(str(silver_dir / "sellers"))

    gold_tables: dict[str, DataFrame] = {
        "dim_date": build_dim_date(spark, df_orders),
        "dim_customers": build_dim_customers(df_customers),
        "dim_products": build_dim_products(df_products),
        "dim_sellers": build_dim_sellers(df_sellers),
        "fact_orders": build_fact_orders(
            df_orders, df_order_items, df_order_payments, df_order_reviews
        ),
        "fact_order_items": build_fact_order_items(df_order_items, df_orders),
    }

    counts: dict[str, int] = {}
    for table_name in STAR_SCHEMA_LOAD_ORDER:
        target_path = gold_dir / table_name
        print(f"[GOLD] Writing '{table_name}' -> '{target_path}'")
        gold_tables[table_name].write.mode("overwrite").parquet(str(target_path))
        row_count = spark.read.parquet(str(target_path)).count()
        counts[table_name] = row_count
        print(f"[SUCCESS] Gold table '{table_name}' written with {row_count:,} rows.")

    return counts


def get_spark_session(app_name: str = "CommerceLake-GoldStarSchema") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .getOrCreate()
    )


if __name__ == "__main__":
    spark = get_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    try:
        build_star_schema(spark)
    finally:
        spark.stop()
