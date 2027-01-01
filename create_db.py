"""Helper to create the local `commercelake` PostgreSQL database if missing."""

from __future__ import annotations

import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT

from src.config import get_postgres_config


def create_commercelake_db() -> None:
    cfg = get_postgres_config()
    try:
        conn = psycopg2.connect(
            dbname="postgres",
            user=cfg.user,
            password=cfg.password,
            host=cfg.host,
            port=cfg.port,
        )
        conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT 1 FROM pg_catalog.pg_database WHERE datname = %s",
                (cfg.database,),
            )
            if not cursor.fetchone():
                cursor.execute(f'CREATE DATABASE "{cfg.database}";')
                print(f"[SUCCESS] Database '{cfg.database}' created successfully.")
            else:
                print(f"[INFO] Database '{cfg.database}' already exists.")
        conn.close()
    except Exception as exc:
        print(f"[ERROR] Could not connect or create database: {exc}")
        raise


if __name__ == "__main__":
    create_commercelake_db()
