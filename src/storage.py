"""AWS S3 / LocalStack storage adapter for Commerce Lake (powered by boto3).

Uses the standard AWS credential chain for real AWS deployments and respects
`AWS_ENDPOINT_URL` for zero-cost LocalStack testing.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from config import get_storage_config


def get_s3_client(client: Any | None = None):
    """Returns a boto3 S3 client (or passes through an injected mock client)."""
    if client is not None:
        return client

    import boto3

    cfg = get_storage_config()
    kwargs: dict[str, Any] = {"region_name": cfg.region}
    if cfg.endpoint_url:
        kwargs["endpoint_url"] = cfg.endpoint_url
    return boto3.client("s3", **kwargs)


def ensure_bucket_exists(bucket: str | None = None, client: Any | None = None) -> str:
    """Creates the target S3 bucket if it does not already exist."""
    cfg = get_storage_config()
    target_bucket = bucket or cfg.bucket
    s3 = get_s3_client(client)

    try:
        s3.head_bucket(Bucket=target_bucket)
        return target_bucket
    except Exception:
        create_kwargs: dict[str, Any] = {"Bucket": target_bucket}
        if cfg.region != "us-east-1":
            create_kwargs["CreateBucketConfiguration"] = {
                "LocationConstraint": cfg.region
            }
        s3.create_bucket(**create_kwargs)
        print(f"[S3] Created bucket '{target_bucket}' in region '{cfg.region}'.")
        return target_bucket


def upload_directory_to_s3(
    local_dir: Path,
    prefix: str,
    bucket: str | None = None,
    client: Any | None = None,
) -> int:
    """Recursively uploads files from a local directory to an S3 prefix."""
    cfg = get_storage_config()
    target_bucket = bucket or cfg.bucket
    s3 = get_s3_client(client)

    if not local_dir.exists():
        raise FileNotFoundError(f"Local directory does not exist: {local_dir}")

    normalized_prefix = prefix.strip("/")
    uploaded = 0
    for file_path in sorted(local_dir.rglob("*")):
        if not file_path.is_file():
            continue
        rel_posix = file_path.relative_to(local_dir).as_posix()
        # Skip Hadoop CRC checksum files when syncing Parquet folders
        if file_path.name.startswith(".") and file_path.name.endswith(".crc"):
            continue
        key = f"{normalized_prefix}/{rel_posix}" if normalized_prefix else rel_posix
        s3.upload_file(str(file_path), target_bucket, key)
        uploaded += 1

    return uploaded


def download_prefix_from_s3(
    prefix: str,
    local_dir: Path,
    bucket: str | None = None,
    client: Any | None = None,
) -> int:
    """Downloads all objects under an S3 prefix into a local directory."""
    cfg = get_storage_config()
    target_bucket = bucket or cfg.bucket
    s3 = get_s3_client(client)

    local_dir.mkdir(parents=True, exist_ok=True)
    normalized_prefix = prefix.strip("/")
    downloaded = 0
    continuation_token = None

    while True:
        list_kwargs: dict[str, Any] = {
            "Bucket": target_bucket,
            "Prefix": normalized_prefix,
        }
        if continuation_token:
            list_kwargs["ContinuationToken"] = continuation_token
        resp = s3.list_objects_v2(**list_kwargs)

        for obj in resp.get("Contents", []):
            key = obj["Key"]
            if key.endswith("/"):
                continue
            rel_key = (
                key[len(normalized_prefix) :].lstrip("/")
                if normalized_prefix and key.startswith(normalized_prefix)
                else key
            )
            dest = local_dir / rel_key
            dest.parent.mkdir(parents=True, exist_ok=True)
            s3.download_file(target_bucket, key, str(dest))
            downloaded += 1

        if not resp.get("IsTruncated"):
            break
        continuation_token = resp.get("NextContinuationToken")

    return downloaded


def list_prefix(
    prefix: str = "",
    bucket: str | None = None,
    client: Any | None = None,
) -> list[str]:
    """Lists object keys under an S3 prefix."""
    cfg = get_storage_config()
    target_bucket = bucket or cfg.bucket
    s3 = get_s3_client(client)
    resp = s3.list_objects_v2(Bucket=target_bucket, Prefix=prefix.strip("/"))
    return [obj["Key"] for obj in resp.get("Contents", [])]
