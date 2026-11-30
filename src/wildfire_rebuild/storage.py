
"""S3/MinIO storage boundary for Wildfire Lakehouse V3.

Bronze is managed manually and is never modified by publishing.
All object comparisons use SHA-256 of content, not S3 ETag.
Publishing must be single-writer: no concurrent publish tasks.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from pathlib import Path

from botocore.config import Config
from botocore.exceptions import ClientError

LOG = logging.getLogger(__name__)

SOURCES = (
    "geography/",
    "gridmet/",
    "landfire/",
    "noaa_hms/",
)

BUCKETS = (
    "wildfire-bronze",
    "wildfire-silver",
    "wildfire-gold",
    "wildfire-metadata",
    "wildfire-artifacts",
)

CHUNK_SIZE = 8 * 1024 * 1024


def client():
    import boto3

    return boto3.client(
        "s3",
        endpoint_url=os.getenv(
            "S3_ENDPOINT", "http://minio:9000"
        ),
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
        config=Config(
            connect_timeout=15,
            read_timeout=120,
            retries={
                "max_attempts": 5,
                "mode": "standard",
            },
            s3={"addressing_style": "path"},
        ),
    )


def objects(s3, bucket, prefix=""):
    pager = s3.get_paginator("list_objects_v2")
    for page in pager.paginate(
        Bucket=bucket, Prefix=prefix
    ):
        for item in page.get("Contents", []):
            if not item["Key"].endswith("/"):
                yield item


def _digest(stream):
    h = hashlib.sha256()
    while True:
        block = stream.read(CHUNK_SIZE)
        if not block:
            break
        h.update(block)
    return h.hexdigest()


def sha(path):
    with Path(path).open("rb") as stream:
        return _digest(stream)


def remote_sha(s3, bucket, key):
    response = s3.get_object(
        Bucket=bucket, Key=key
    )
    body = response["Body"]
    try:
        return _digest(body)
    finally:
        body.close()


def head_or_none(s3, bucket, key):
    try:
        return s3.head_object(
            Bucket=bucket, Key=key
        )
    except ClientError as exc:
        code = str(
            exc.response.get("Error", {}).get("Code", "")
        )
        status = exc.response.get(
            "ResponseMetadata", {}
        ).get("HTTPStatusCode")

        if code in ("404", "NoSuchKey", "NotFound") or status == 404:
            return None
        raise


def _validate_key(bucket, key):
    if bucket not in BUCKETS:
        raise ValueError(f"Unsupported bucket: {bucket}")

    if (
        not isinstance(key, str)
        or not key
        or key.startswith("/")
        or "\\" in key
        or any(
            part in ("", ".", "..")
            for part in key.split("/")
        )
    ):
        raise ValueError(f"Unsafe object key: {key!r}")


def verify_object(
    s3, path, bucket, key, expected_sha256=None
):
    """Verify an existing object against local content."""
    path = Path(path)
    _validate_key(bucket, key)

    if not path.is_file():
        raise FileNotFoundError(path)

    info = head_or_none(s3, bucket, key)

    if info is None:
        return False

    if int(info["ContentLength"]) != path.stat().st_size:
        raise RuntimeError(
            f"Object size conflict: s3://{bucket}/{key}"
        )

    digest = expected_sha256 or sha(path)

    if remote_sha(s3, bucket, key) != digest:
        raise RuntimeError(
            f"Object SHA-256 conflict: s3://{bucket}/{key}"
        )

    return True


def upload_atomic_file(
    s3,
    path,
    bucket,
    key,
    *,
    if_exists="error",
    expected_sha256=None,
):
    """Upload or verify an immutable object.

    if_exists='error': reject any existing key.
    if_exists='verify': skip if content is identical.

    This is idempotent but is NOT a cross-process atomic lock.
    """
    path = Path(path)
    _validate_key(bucket, key)

    if if_exists not in ("error", "verify"):
        raise ValueError("Invalid if_exists policy")

    if not path.is_file():
        raise FileNotFoundError(path)

    size = path.stat().st_size
    digest = expected_sha256 or sha(path)

    existing = head_or_none(s3, bucket, key)

    if existing is not None:
        if if_exists == "error":
            raise RuntimeError(
                f"Object already exists: s3://{bucket}/{key}"
            )

        verify_object(
            s3, path, bucket, key, digest
        )

        return {
            "bucket": bucket,
            "key": key,
            "size": size,
            "sha256": digest,
            "status": "unchanged",
        }

    # S3 upload_file does not provide conditional creation.
    # Only one publisher may write these destinations.
    s3.upload_file(
        str(path),
        bucket,
        key,
        ExtraArgs={
            "Metadata": {"sha256": digest}
        },
    )

    info = head_or_none(s3, bucket, key)
    if info is None:
        raise IOError(f"Missing uploaded object: {key}")

    if int(info["ContentLength"]) != size:
        raise IOError(
            f"Upload size verification failed: {key}"
        )

    metadata_digest = info.get(
        "Metadata", {}
    ).get("sha256")

    if metadata_digest != digest:
        raise IOError(
            f"Upload checksum metadata mismatch: {key}"
        )

    if os.getenv(
        "REBUILD_VERIFY_REMOTE_SHA", "1"
    ) == "1":
        if remote_sha(s3, bucket, key) != digest:
            raise IOError(
                f"Upload readback SHA-256 mismatch: {key}"
            )

    LOG.info("Uploaded s3://%s/%s", bucket, key)

    return {
        "bucket": bucket,
        "key": key,
        "size": size,
        "sha256": digest,
        "status": "uploaded",
    }


def read_json_object(s3, bucket, key):
    """Read JSON metadata or return None if absent."""
    _validate_key(bucket, key)

    if head_or_none(s3, bucket, key) is None:
        return None

    response = s3.get_object(
        Bucket=bucket, Key=key
    )
    body = response["Body"]
    try:
        return json.loads(body.read())
    finally:
        body.close()


def json_object(s3, bucket, key, data):
    """Write operational metadata.

    This function permits overwriting metadata keys.
    Callers must only use it for intentionally mutable state.
    """
    if bucket != "wildfire-metadata":
        raise ValueError(
            "JSON metadata requires wildfire-metadata"
        )

    _validate_key(bucket, key)

    payload = json.dumps(
        data,
        ensure_ascii=False,
        sort_keys=True,
        default=str,
        separators=(",", ":"),
    ).encode("utf-8")

    return s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=payload,
        ContentType="application/json",
    )
