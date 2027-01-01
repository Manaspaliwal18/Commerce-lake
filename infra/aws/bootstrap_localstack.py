"""Bootstrap script for LocalStack S3 emulation (creates bucket and verifies R/W)."""

from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
SRC_DIR = ROOT_DIR / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from config import get_storage_config  # noqa: E402
from storage import ensure_bucket_exists, get_s3_client, list_prefix  # noqa: E402


def main() -> None:
    # Default to LocalStack endpoint when running this helper directly
    os.environ.setdefault("AWS_ENDPOINT_URL", "http://localhost:4566")
    os.environ.setdefault("AWS_ACCESS_KEY_ID", "test")
    os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "test")
    os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")

    cfg = get_storage_config()
    bucket = ensure_bucket_exists(cfg.bucket)

    s3 = get_s3_client()
    probe_key = "landing/.bootstrap_ok"
    s3.put_object(Bucket=bucket, Key=probe_key, Body=b"ok")
    keys = list_prefix("landing/", bucket=bucket)
    print(f"[SUCCESS] LocalStack S3 ready at {cfg.endpoint_url} | bucket={bucket}")
    print(f"[INFO] Keys under landing/: {keys}")


if __name__ == "__main__":
    main()
