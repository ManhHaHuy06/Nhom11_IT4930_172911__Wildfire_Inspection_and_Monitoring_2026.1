"""Small, non-destructive S3 integration check for V2 test_fixture namespace."""

from __future__ import annotations

import hashlib
import os
import tempfile
from pathlib import Path

from dotenv import load_dotenv

from wildfire_lakehouse_v2.bootstrap.copier import ObjectConflictError, S3BootstrapCopier
from wildfire_lakehouse_v2.bootstrap.inventory import InventoryRecord


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    load_dotenv(root / ".env")
    import boto3

    endpoint = os.environ.get("V2_MINIO_ENDPOINT", "http://127.0.0.1:9000")
    access = os.environ["V2_MINIO_RUNTIME_ACCESS_KEY"]
    secret = os.environ["V2_MINIO_RUNTIME_SECRET_KEY"]
    run_id = os.environ.get("V2_SMOKE_RUN_ID", "minio-smoke-v1")
    if not run_id or any(c in run_id for c in "/\\"):
        raise ValueError("V2_SMOKE_RUN_ID must be a single safe path segment")

    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access,
        aws_secret_access_key=secret,
        region_name=os.environ.get("V2_MINIO_REGION", "us-east-1"),
    )
    bucket = "wildfire-test-metadata"
    client.head_bucket(Bucket=bucket)
    run_key = f"test_fixture/minio-smoke/run_id={run_id}/payload.bin"
    payload = b"wildfire-v2-minio-fixture\x00checksum-readback\n"
    with tempfile.TemporaryDirectory(prefix="wildfire-v2-minio-smoke-") as temp:
        source = Path(temp) / "payload.bin"
        source.write_bytes(payload)
        stat = source.stat()
        record = InventoryRecord(
            layer="metadata",
            source_path=str(source),
            relative_path=source.name,
            bucket=bucket,
            object_key=run_key,
            size_bytes=stat.st_size,
            source_mtime_ns=stat.st_mtime_ns,
            sha256=hashlib.sha256(payload).hexdigest(),
        )
        copier = S3BootstrapCopier(
            client,
            Path(temp) / "state",
            multipart_threshold=1024,
            part_size=5 * 1024 * 1024,
        )
        first = copier.copy(record, provenance="test_fixture", execute=True, readback=True)
        second = copier.copy(record, provenance="test_fixture", execute=True, readback=True)
        conflicting = InventoryRecord(
            layer="metadata",
            source_path=str(source),
            relative_path=source.name,
            bucket=bucket,
            object_key=run_key,
            size_bytes=stat.st_size + 1,
            source_mtime_ns=stat.st_mtime_ns,
            sha256=hashlib.sha256(payload + b"x").hexdigest(),
        )
        try:
            copier.copy(conflicting, provenance="test_fixture", execute=True, readback=True)
        except ObjectConflictError:
            conflict_rejected = True
        else:
            raise AssertionError("create-only conflict was not rejected")
        metadata = client.head_object(Bucket=bucket, Key=run_key)
        assert metadata["ContentLength"] == len(payload)
        assert metadata["Metadata"]["sha256"] == hashlib.sha256(payload).hexdigest()
        assert metadata["Metadata"]["provenance"] == "test_fixture"

    print(
        "MINIO_S3_SMOKE_PASS "
        f"first={first['status']} second={second['status']} "
        f"conflict_rejected={conflict_rejected} bytes={len(payload)} bucket={bucket}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
