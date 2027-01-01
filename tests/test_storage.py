"""Unit tests for the S3 storage adapter (no network or live AWS required)."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

from storage import (
    download_prefix_from_s3,
    ensure_bucket_exists,
    list_prefix,
    upload_directory_to_s3,
)


def test_ensure_bucket_exists_creates_when_missing(monkeypatch):
    monkeypatch.setenv("S3_BUCKET", "test-commerce-lake")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    mock_s3 = MagicMock()
    mock_s3.head_bucket.side_effect = RuntimeError("404 Not Found")

    result = ensure_bucket_exists(client=mock_s3)
    assert result == "test-commerce-lake"
    mock_s3.create_bucket.assert_called_once_with(Bucket="test-commerce-lake")


def test_upload_directory_to_s3_skips_crc_files(tmp_path: Path):
    (tmp_path / "orders").mkdir()
    (tmp_path / "orders" / "part-00000.parquet").write_bytes(b"parquet")
    (tmp_path / "orders" / ".part-00000.parquet.crc").write_bytes(b"crc")
    mock_s3 = MagicMock()

    count = upload_directory_to_s3(
        tmp_path, "bronze/", bucket="test-bucket", client=mock_s3
    )
    assert count == 1
    mock_s3.upload_file.assert_called_once_with(
        str(tmp_path / "orders" / "part-00000.parquet"),
        "test-bucket",
        "bronze/orders/part-00000.parquet",
    )


def test_download_prefix_and_list_prefix(tmp_path: Path):
    mock_s3 = MagicMock()
    mock_s3.list_objects_v2.return_value = {
        "Contents": [{"Key": "landing/olist_orders_dataset.csv"}],
        "IsTruncated": False,
    }

    keys = list_prefix("landing/", bucket="test-bucket", client=mock_s3)
    assert keys == ["landing/olist_orders_dataset.csv"]

    count = download_prefix_from_s3(
        "landing/", tmp_path, bucket="test-bucket", client=mock_s3
    )
    assert count == 1
    mock_s3.download_file.assert_called_once_with(
        "test-bucket",
        "landing/olist_orders_dataset.csv",
        str(tmp_path / "olist_orders_dataset.csv"),
    )
