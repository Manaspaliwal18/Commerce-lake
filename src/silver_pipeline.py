"""PySpark Silver pipeline runner for all core Olist tables."""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import SparkSession

from config import BRONZE_DIR, SILVER_DIR
from silver_transforms import (
    transform_category_translation,
    transform_customers,
    transform_order_items,
    transform_order_payments,
    transform_order_reviews,
    transform_orders,
    transform_products,
    transform_sellers,
)

SIMPLE_TRANSFORMS = {
    "orders": transform_orders,
    "order_items": transform_order_items,
    "order_payments": transform_order_payments,
    "order_reviews": transform_order_reviews,
    "customers": transform_customers,
    "sellers": transform_sellers,
    "category_translation": transform_category_translation,
}

ALL_SILVER_TABLES = [*SIMPLE_TRANSFORMS.keys(), "products"]


def get_spark_session(app_name: str = "CommerceLake-SilverPipeline") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .getOrCreate()
    )


def process_silver_table(
    spark: SparkSession,
    table_name: str,
    bronze_dir: Path = BRONZE_DIR,
    silver_dir: Path = SILVER_DIR,
) -> int:
    """Reads Bronze Parquet for a table, transforms it, and writes Silver Parquet."""
    bronze_path = bronze_dir / table_name
    silver_path = silver_dir / table_name

    if not bronze_path.exists():
        raise FileNotFoundError(f"Bronze table not found: {bronze_path}")

    print(f"[SILVER] Transforming '{table_name}' -> '{silver_path}'")
    df_bronze = spark.read.parquet(str(bronze_path))

    if table_name == "products":
        trans_path = bronze_dir / "category_translation"
        df_trans = spark.read.parquet(str(trans_path)) if trans_path.exists() else None
        df_silver = transform_products(df_bronze, df_trans)
    elif table_name in SIMPLE_TRANSFORMS:
        df_silver = SIMPLE_TRANSFORMS[table_name](df_bronze)
    else:
        raise ValueError(
            f"Unknown Silver table '{table_name}'. Expected one of: {ALL_SILVER_TABLES}"
        )

    df_silver.write.mode("overwrite").parquet(str(silver_path))
    row_count = spark.read.parquet(str(silver_path)).count()
    print(f"[SUCCESS] Silver table '{table_name}' written with {row_count:,} rows.")
    return row_count


def process_all_silver_tables(
    spark: SparkSession,
    bronze_dir: Path = BRONZE_DIR,
    silver_dir: Path = SILVER_DIR,
) -> dict[str, int]:
    silver_dir.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}
    for table_name in ALL_SILVER_TABLES:
        counts[table_name] = process_silver_table(
            spark,
            table_name=table_name,
            bronze_dir=bronze_dir,
            silver_dir=silver_dir,
        )
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Commerce Lake Silver Pipeline")
    parser.add_argument(
        "--table",
        default="all",
        help=f"Table to transform or 'all'. Options: {sorted(ALL_SILVER_TABLES)}",
    )
    args = parser.parse_args()

    spark = get_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    try:
        SILVER_DIR.mkdir(parents=True, exist_ok=True)
        if args.table == "all":
            process_all_silver_tables(spark)
        else:
            process_silver_table(spark, args.table)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
