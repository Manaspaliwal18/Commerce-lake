"""Centralized configuration for Commerce Lake.

Reads paths, PostgreSQL warehouse settings, and AWS/LocalStack storage
settings from environment variables (with `.env` auto-loading when present).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent


def _load_dotenv(env_path: Path) -> None:
    """Minimal .env loader that avoids hard failure if python-dotenv isn't installed."""
    if not env_path.exists():
        return
    try:
        from dotenv import load_dotenv

        load_dotenv(env_path, override=False)
        return
    except ImportError:
        pass

    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        os.environ.setdefault(key, value)


_load_dotenv(BASE_DIR / ".env")

RAW_DIR = Path(os.getenv("RAW_DIR", str(BASE_DIR / "data" / "raw")))
LANDING_DIR = Path(os.getenv("LANDING_DIR", str(BASE_DIR / "data" / "landing")))
LAKE_DIR = Path(os.getenv("LAKE_DIR", str(BASE_DIR / "data" / "lake")))
BRONZE_DIR = LAKE_DIR / "bronze"
SILVER_DIR = LAKE_DIR / "silver"
GOLD_DIR = LAKE_DIR / "gold"
LOGS_DIR = Path(os.getenv("LOGS_DIR", str(BASE_DIR / "logs")))
SQL_DIR = BASE_DIR / "sql"

# Optional pre-baked JDBC jar path (used in Docker container)
POSTGRES_JDBC_JAR = os.getenv(
    "POSTGRES_JDBC_JAR", "/opt/airflow/jars/postgresql-42.7.2.jar"
)
POSTGRES_JDBC_PACKAGE = "org.postgresql:postgresql:42.7.2"


@dataclass(frozen=True)
class PostgresConfig:
    host: str
    port: str
    database: str
    user: str
    password: str

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.host}:{self.port}/{self.database}"

    @property
    def jdbc_properties(self) -> dict[str, str]:
        return {
            "user": self.user,
            "password": self.password,
            "driver": "org.postgresql.Driver",
        }


def get_postgres_config() -> PostgresConfig:
    return PostgresConfig(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        database=os.getenv("POSTGRES_DB", "commercelake"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("POSTGRES_PASSWORD", "password"),
    )


@dataclass(frozen=True)
class StorageConfig:
    backend: str  # "local" or "s3"
    bucket: str
    region: str
    endpoint_url: str | None


def get_storage_config() -> StorageConfig:
    endpoint = os.getenv("AWS_ENDPOINT_URL", "").strip() or None
    return StorageConfig(
        backend=os.getenv("STORAGE_BACKEND", "local").strip().lower(),
        bucket=os.getenv("S3_BUCKET", "commerce-lake-dev").strip(),
        region=os.getenv("AWS_REGION", os.getenv("AWS_DEFAULT_REGION", "us-east-1")),
        endpoint_url=endpoint,
    )
