"""CLI Quality Gate validating Silver layer Parquet tables and writing a JSON report."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession

from config import LOGS_DIR, SILVER_DIR
from data_quality import (
    check_accepted_values,
    check_non_negative_columns,
    check_referential_integrity,
    run_table_quality_checks,
)

ALLOWED_ORDER_STATUSES = [
    "delivered",
    "shipped",
    "canceled",
    "unavailable",
    "invoiced",
    "processing",
    "created",
    "approved",
]


def get_spark_session(app_name: str = "CommerceLake-QualityGate") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .getOrCreate()
    )


def run_silver_quality_gate(
    spark: SparkSession,
    silver_dir: Path = SILVER_DIR,
    logs_dir: Path = LOGS_DIR,
) -> Path:
    """Validates all Silver tables and saves a structured JSON quality report."""
    logs_dir.mkdir(parents=True, exist_ok=True)

    orders = spark.read.parquet(str(silver_dir / "orders"))
    order_items = spark.read.parquet(str(silver_dir / "order_items"))
    order_payments = spark.read.parquet(str(silver_dir / "order_payments"))
    order_reviews = spark.read.parquet(str(silver_dir / "order_reviews"))
    customers = spark.read.parquet(str(silver_dir / "customers"))
    products = spark.read.parquet(str(silver_dir / "products"))
    sellers = spark.read.parquet(str(silver_dir / "sellers"))

    checks = [
        ("orders_pk", lambda: run_table_quality_checks(orders, "order_id", "orders")),
        (
            "orders_status_domain",
            lambda: check_accepted_values(
                orders, "order_status", ALLOWED_ORDER_STATUSES, "orders"
            ),
        ),
        (
            "order_items_pk",
            lambda: run_table_quality_checks(
                order_items, ["order_id", "order_item_id"], "order_items"
            ),
        ),
        (
            "order_items_non_negative",
            lambda: check_non_negative_columns(
                order_items, ["price", "freight_value"], "order_items"
            ),
        ),
        (
            "order_payments_pk",
            lambda: run_table_quality_checks(
                order_payments, ["order_id", "payment_sequential"], "order_payments"
            ),
        ),
        (
            "order_payments_non_negative",
            lambda: check_non_negative_columns(
                order_payments, ["payment_value"], "order_payments"
            ),
        ),
        (
            "order_reviews_pk",
            lambda: run_table_quality_checks(
                order_reviews, ["review_id", "order_id"], "order_reviews"
            ),
        ),
        (
            "customers_pk",
            lambda: run_table_quality_checks(customers, "customer_id", "customers"),
        ),
        (
            "products_pk",
            lambda: run_table_quality_checks(products, "product_id", "products"),
        ),
        (
            "sellers_pk",
            lambda: run_table_quality_checks(sellers, "seller_id", "sellers"),
        ),
        (
            "fk_orders_customers",
            lambda: check_referential_integrity(
                orders, customers, "customer_id", "customer_id", "orders", "customers"
            ),
        ),
        (
            "fk_order_items_orders",
            lambda: check_referential_integrity(
                order_items, orders, "order_id", "order_id", "order_items", "orders"
            ),
        ),
        (
            "fk_order_items_products",
            lambda: check_referential_integrity(
                order_items, products, "product_id", "product_id", "order_items", "products"
            ),
        ),
        (
            "fk_order_items_sellers",
            lambda: check_referential_integrity(
                order_items, sellers, "seller_id", "seller_id", "order_items", "sellers"
            ),
        ),
    ]

    results = []
    for name, fn in checks:
        fn()
        results.append({"check": name, "status": "PASSED"})

    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "total_checks": len(results),
        "status": "PASSED",
        "results": results,
    }
    report_path = (
        logs_dir
        / f"quality_report_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.json"
    )
    report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"[SUCCESS] All {len(results)} quality checks passed. Report: {report_path}")
    return report_path


if __name__ == "__main__":
    spark = get_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    try:
        run_silver_quality_gate(spark)
    finally:
        spark.stop()
