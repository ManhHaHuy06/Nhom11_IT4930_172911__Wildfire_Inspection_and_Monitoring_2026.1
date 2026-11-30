"""Exercise resumable multipart recovery against the V2 MinIO test bucket."""
from __future__ import annotations

import hashlib
import os
from pathlib import Path

from dotenv import load_dotenv

from wildfire_lakehouse_v2.bootstrap.copier import ObjectConflictError, S3BootstrapCopier
from wildfire_lakehouse_v2.bootstrap.inventory import InventoryRecord, sha256_file


ROOT = Path(__file__).resolve().parents[1]
RUN_ID = "minio-recovery-20261118-v1"
BUCKET = "wildfire-test-gold"
KEY = f"test_fixture/run_id={RUN_ID}/version=v1/staged/recovery_payload.bin"


class FailSecondPartOnce:
    def __init__(self, client):
        self.client = client
        self.failed = False

    def __getattr__(self, name):
        return getattr(self.client, name)

    def upload_part(self, **kwargs):
        if kwargs["PartNumber"] == 2 and not self.failed:
            self.failed = True
            raise ConnectionError("intentional one-time interruption after multipart checkpoint")
        return self.client.upload_part(**kwargs)


def record_for(path: Path) -> InventoryRecord:
    stat = path.stat()
    return InventoryRecord("gold", str(path), path.name, BUCKET, KEY, stat.st_size, stat.st_mtime_ns, sha256_file(path))


def main() -> int:
    load_dotenv(ROOT / ".env", override=False)
    endpoint = os.environ["V2_MINIO_ENDPOINT"]
    access = os.environ["V2_MINIO_RUNTIME_ACCESS_KEY"]
    secret = os.environ["V2_MINIO_RUNTIME_SECRET_KEY"]
    import boto3

    client = boto3.client("s3", endpoint_url=endpoint, aws_access_key_id=access,
                          aws_secret_access_key=secret, region_name=os.getenv("V2_MINIO_REGION", "us-east-1"))
    try:
        client.head_bucket(Bucket=BUCKET)
    except Exception as exc:
        raise RuntimeError(f"dedicated MinIO test bucket is unavailable: {BUCKET}") from exc

    fixture = ROOT / "outputs" / "minio_recovery" / "multipart_fixture.bin"
    fixture.parent.mkdir(parents=True, exist_ok=True)
    block = hashlib.sha256(b"wildfire-v2-test-fixture").digest() * (1024 * 1024 // 32)
    with fixture.open("wb") as stream:
        for _ in range(12):
            stream.write(block)
    record = record_for(fixture)
    state = ROOT / "outputs" / "minio_recovery" / "checkpoint"
    interrupted = S3BootstrapCopier(FailSecondPartOnce(client), state,
                                    multipart_threshold=5 * 1024 * 1024,
                                    part_size=5 * 1024 * 1024)
    try:
        interrupted.copy(record, provenance="test_fixture", execute=True, readback=True)
        raise AssertionError("injected interrupted multipart copy unexpectedly completed")
    except ConnectionError:
        checkpoint_files = list(state.glob("*.json"))
        if len(checkpoint_files) != 1:
            raise AssertionError(f"multipart resume checkpoint missing: {checkpoint_files}")

    copier = S3BootstrapCopier(client, state, multipart_threshold=5 * 1024 * 1024,
                               part_size=5 * 1024 * 1024)
    resumed = copier.copy(record, provenance="test_fixture", execute=True, readback=True)
    if resumed.get("readback_verified") is not True:
        raise AssertionError(f"multipart resume/readback did not verify: {resumed}")
    idem = copier.copy(record, provenance="test_fixture", execute=True, readback=True)
    if idem.get("status") != "already_present_verified":
        raise AssertionError(f"idempotent retry failed: {idem}")

    conflict_file = fixture.with_name("conflicting_payload.bin")
    conflict_file.write_bytes(b"different content; must never overwrite the test object")
    try:
        copier.copy(record_for(conflict_file), provenance="test_fixture", execute=True, readback=True)
    except ObjectConflictError:
        pass
    else:
        raise AssertionError("create-only conflict was not rejected")
    copier.verify_readback(record)
    print(f"MINIO_MULTIPART_RECOVERY_PASS bytes={record.size_bytes} sha256={record.sha256} resumed=true readback=true idempotent=true overwrite_rejected=true bucket={BUCKET} namespace=test_fixture")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
