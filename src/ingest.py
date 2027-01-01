"""Python ingestion engine: validates raw CSVs, copies to landing, logs audit manifest."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import pandas as pd

from config import LANDING_DIR, LOGS_DIR, RAW_DIR


def setup_directories() -> None:
    """Ensure target data and log directories exist."""
    LANDING_DIR.mkdir(parents=True, exist_ok=True)
    LOGS_DIR.mkdir(parents=True, exist_ok=True)


def ingest_dataset(file_path: Path, landing_dir: Path = LANDING_DIR) -> dict:
    """Validates, copies a raw dataset to landing, and returns execution metadata."""
    table_name = file_path.stem
    start_time = datetime.now()

    try:
        df = pd.read_csv(file_path)

        if df.empty:
            raise ValueError(f"File {file_path.name} contains no records.")

        row_count = len(df)
        col_count = len(df.columns)

        target_path = landing_dir / f"{table_name}.csv"
        df.to_csv(target_path, index=False)

        duration_sec = round((datetime.now() - start_time).total_seconds(), 3)
        return {
            "table_name": table_name,
            "source_file": file_path.name,
            "status": "SUCCESS",
            "rows_ingested": row_count,
            "columns_count": col_count,
            "duration_seconds": duration_sec,
            "timestamp": start_time.isoformat(),
            "error": None,
        }
    except Exception as exc:
        return {
            "table_name": table_name,
            "source_file": file_path.name,
            "status": "FAILED",
            "rows_ingested": 0,
            "columns_count": 0,
            "duration_seconds": 0,
            "timestamp": start_time.isoformat(),
            "error": str(exc),
        }


def run_ingestion_pipeline() -> Path | None:
    """Executes ingestion across all source files and produces an audit manifest."""
    setup_directories()

    raw_files = sorted(RAW_DIR.glob("*.csv"))
    if not raw_files:
        print(f"No CSV files found in {RAW_DIR}")
        return None

    print("=" * 60)
    print("COMMERCE LAKE — INGESTION ENGINE")
    print("=" * 60)

    manifest = []
    for file_path in raw_files:
        metadata = ingest_dataset(file_path)
        manifest.append(metadata)
        print(
            f"[{metadata['status']}] {metadata['table_name']:<35} | "
            f"Rows: {metadata['rows_ingested']:>8,} | Time: {metadata['duration_seconds']}s"
        )

    manifest_filename = (
        f"ingestion_manifest_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    )
    manifest_path = LOGS_DIR / manifest_filename
    manifest_path.write_text(json.dumps(manifest, indent=4), encoding="utf-8")

    print("-" * 60)
    print(f"Ingestion Run Complete. Manifest written to: {manifest_path}")
    return manifest_path


if __name__ == "__main__":
    run_ingestion_pipeline()
