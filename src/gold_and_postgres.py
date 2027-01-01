"""Loads Gold Star Schema Parquet tables into PostgreSQL using DDL + Spark JDBC.

Ensures tables/PKs/FKs/indexes exist via `sql/init_star_schema.sql`, then performs
an idempotent reload (truncating in reverse FK order before reloading dimensions
followed by facts) so foreign key constraints stay intact.
"""

from __future__ import annotations

from pathlib import Path

import psycopg2
from pyspark.sql import SparkSession

from config import (
    GOLD_DIR,
    POSTGRES_JDBC_JAR,
    POSTGRES_JDBC_PACKAGE,
    SQL_DIR,
    get_postgres_config,
)
from gold_star_schema import STAR_SCHEMA_LOAD_ORDER


def get_spark_session(app_name: str = "CommerceLake-GoldAndPostgres") -> SparkSession:
    builder = SparkSession.builder.appName(app_name).master("local[*]")
    jar_path = Path(POSTGRES_JDBC_JAR)
    if jar_path.exists():
        builder = builder.config("spark.jars", str(jar_path))
    else:
        builder = builder.config("spark.jars.packages", POSTGRES_JDBC_PACKAGE)
    return builder.getOrCreate()


def init_schema_and_truncate() -> None:
    """Executes star schema DDL and truncates tables cleanly before reload."""
    cfg = get_postgres_config()
    ddl_path = SQL_DIR / "init_star_schema.sql"
    if not ddl_path.exists():
        raise FileNotFoundError(f"DDL file not found: {ddl_path}")

    conn = psycopg2.connect(
        host=cfg.host,
        port=cfg.port,
        dbname=cfg.database,
        user=cfg.user,
        password=cfg.password,
    )
    try:
        with conn.cursor() as cursor:
            cursor.execute(ddl_path.read_text(encoding="utf-8"))
            tables_sql = ", ".join(reversed(STAR_SCHEMA_LOAD_ORDER))
            cursor.execute(f"TRUNCATE TABLE {tables_sql} CASCADE;")
        conn.commit()
        print("[POSTGRES] Star schema initialized and existing rows truncated.")
    finally:
        conn.close()


def load_gold_to_postgres(spark: SparkSession, gold_dir: Path = GOLD_DIR) -> dict[str, int]:
    """Reads all Gold Parquet tables and appends them into PostgreSQL in FK order."""
    cfg = get_postgres_config()
    init_schema_and_truncate()

    counts: dict[str, int] = {}
    for table_name in STAR_SCHEMA_LOAD_ORDER:
        table_path = gold_dir / table_name
        if not table_path.exists():
            raise FileNotFoundError(f"Gold Parquet table not found: {table_path}")

        df = spark.read.parquet(str(table_path))
        row_count = df.count()
        print(f"[POSTGRES] Loading '{table_name}' ({row_count:,} rows) -> {cfg.jdbc_url}")
        df.write.jdbc(
            url=cfg.jdbc_url,
            table=table_name,
            mode="append",
            properties=cfg.jdbc_properties,
        )
        counts[table_name] = row_count
        print(f"[SUCCESS] Loaded '{table_name}' into PostgreSQL.")

    return counts


if __name__ == "__main__":
    spark = get_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    try:
        load_gold_to_postgres(spark)
    finally:
        spark.stop()
