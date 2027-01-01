"""PySpark Bronze ingestion layer for all core Olist e-commerce datasets.

Reads CSVs from the landing zone using explicit schemas, attaches audit columns
(`_ingested_at`, `_source_file`, `_batch_id`), and writes idempotent Parquet
tables under `data/lake/bronze/<table>`.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from config import BRONZE_DIR, LANDING_DIR


def _str_schema(columns: list[str]) -> StructType:
    """Build an all-string Bronze schema so raw values are preserved losslessly."""
    return StructType([StructField(col, StringType(), True) for col in columns])


# Mapping: logical table name -> (CSV filename, explicit StructType schema)
BRONZE_TABLES: dict[str, tuple[str, StructType]] = {
    "orders": (
        "olist_orders_dataset.csv",
        _str_schema(
            [
                "order_id",
                "customer_id",
                "order_status",
                "order_purchase_timestamp",
                "order_approved_at",
                "order_delivered_carrier_date",
                "order_delivered_customer_date",
                "order_estimated_delivery_date",
            ]
        ),
    ),
    "order_items": (
        "olist_order_items_dataset.csv",
        _str_schema(
            [
                "order_id",
                "order_item_id",
                "product_id",
                "seller_id",
                "shipping_limit_date",
                "price",
                "freight_value",
            ]
        ),
    ),
    "order_payments": (
        "olist_order_payments_dataset.csv",
        _str_schema(
            [
                "order_id",
                "payment_sequential",
                "payment_type",
                "payment_installments",
                "payment_value",
            ]
        ),
    ),
    "order_reviews": (
        "olist_order_reviews_dataset.csv",
        _str_schema(
            [
                "review_id",
                "order_id",
                "review_score",
                "review_comment_title",
                "review_comment_message",
                "review_creation_date",
                "review_answer_timestamp",
            ]
        ),
    ),
    "customers": (
        "olist_customers_dataset.csv",
        _str_schema(
            [
                "customer_id",
                "customer_unique_id",
                "customer_zip_code_prefix",
                "customer_city",
                "customer_state",
            ]
        ),
    ),
    "products": (
        "olist_products_dataset.csv",
        _str_schema(
            [
                "product_id",
                "product_category_name",
                "product_name_lenght",
                "product_description_lenght",
                "product_photos_qty",
                "product_weight_g",
                "product_length_cm",
                "product_height_cm",
                "product_width_cm",
            ]
        ),
    ),
    "sellers": (
        "olist_sellers_dataset.csv",
        _str_schema(
            [
                "seller_id",
                "seller_zip_code_prefix",
                "seller_city",
                "seller_state",
            ]
        ),
    ),
    "category_translation": (
        "product_category_name_translation.csv",
        _str_schema(
            [
                "product_category_name",
                "product_category_name_english",
            ]
        ),
    ),
}


def get_spark_session(app_name: str = "CommerceLake-BronzeIngestion") -> SparkSession:
    """Initializes a local PySpark session."""
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .getOrCreate()
    )


def ingest_table_to_bronze(
    spark: SparkSession,
    table_name: str,
    landing_dir: Path = LANDING_DIR,
    bronze_dir: Path = BRONZE_DIR,
    batch_id: str | None = None,
) -> int:
    """Ingests a single landing CSV into Bronze Parquet format."""
    if table_name not in BRONZE_TABLES:
        raise ValueError(
            f"Unknown table '{table_name}'. Expected one of: {sorted(BRONZE_TABLES)}"
        )

    csv_name, schema = BRONZE_TABLES[table_name]
    input_path = landing_dir / csv_name
    if not input_path.exists():
        raise FileNotFoundError(f"Landing CSV not found: {input_path}")

    output_path = bronze_dir / table_name
    run_batch_id = batch_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    print(f"[BRONZE] Reading '{csv_name}' -> '{output_path}'")
    df_raw = (
        spark.read.option("header", "true")
        .option("multiLine", "true")
        .option("escape", '"')
        .schema(schema)
        .csv(str(input_path))
    )

    df_bronze = (
        df_raw.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.lit(csv_name))
        .withColumn("_batch_id", F.lit(run_batch_id))
    )

    df_bronze.write.mode("overwrite").parquet(str(output_path))
    row_count = spark.read.parquet(str(output_path)).count()
    print(f"[SUCCESS] Bronze table '{table_name}' written with {row_count:,} rows.")
    return row_count


def ingest_all_to_bronze(
    spark: SparkSession,
    landing_dir: Path = LANDING_DIR,
    bronze_dir: Path = BRONZE_DIR,
) -> dict[str, int]:
    """Ingests all configured core Olist tables into the Bronze layer."""
    bronze_dir.mkdir(parents=True, exist_ok=True)
    batch_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    counts: dict[str, int] = {}
    for table_name in BRONZE_TABLES:
        counts[table_name] = ingest_table_to_bronze(
            spark,
            table_name=table_name,
            landing_dir=landing_dir,
            bronze_dir=bronze_dir,
            batch_id=batch_id,
        )
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Commerce Lake Bronze Ingestion")
    parser.add_argument(
        "--table",
        default="all",
        help=f"Table to ingest or 'all'. Options: {sorted(BRONZE_TABLES)}",
    )
    args = parser.parse_args()

    spark = get_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    try:
        BRONZE_DIR.mkdir(parents=True, exist_ok=True)
        if args.table == "all":
            ingest_all_to_bronze(spark)
        else:
            ingest_table_to_bronze(spark, args.table)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
