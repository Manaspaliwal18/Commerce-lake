"""Backwards-compatible entrypoint for processing only the Silver orders table."""

from __future__ import annotations

from pyspark.sql import SparkSession

from config import SILVER_DIR
from silver_pipeline import get_spark_session, process_silver_table


def process_silver_orders(spark: SparkSession) -> int:
    return process_silver_table(spark, table_name="orders")


if __name__ == "__main__":
    spark = get_spark_session("CommerceLake-SilverOrders")
    spark.sparkContext.setLogLevel("WARN")
    try:
        SILVER_DIR.mkdir(parents=True, exist_ok=True)
        process_silver_orders(spark)
    finally:
        spark.stop()
