"""Verify the completed legacy import manifest and query migrated Gold metadata."""

from __future__ import annotations

import json
import os
from pathlib import Path

from dotenv import load_dotenv


ROOT = Path(__file__).resolve().parents[1]
PROJECT = ROOT.parent
INVENTORY = ROOT / "outputs" / "legacy_inventory" / "legacy_inventory_metadata.json"
MANIFEST = ROOT / "outputs" / "bootstrap" / "legacy_import_audit-initial.jsonl"


def main() -> int:
    load_dotenv(ROOT / ".env", override=False)
    import boto3
    import pyarrow.parquet as pq
    from pyarrow.fs import S3FileSystem

    inventory = json.loads(INVENTORY.read_text(encoding="utf-8"))
    events = [json.loads(line) for line in MANIFEST.read_text(encoding="utf-8").splitlines()]
    summaries = [row for row in events if row.get("event") == "import_complete"]
    if len(summaries) != 1:
        raise RuntimeError("Expected exactly one final import_complete manifest event")
    summary = summaries[0]
    if (
        summary["file_count"] != inventory["total_file_count"]
        or summary["total_bytes"] != inventory["total_bytes"]
        or summary["failures"] != 0
    ):
        raise RuntimeError("Final manifest totals do not match the source inventory")

    latest: dict[str, dict] = {}
    for row in events:
        if row.get("event") == "object":
            latest[str(Path(row["source_path"]).resolve()).casefold()] = row
    expected = [row for row in inventory["files"] if "mtbs" not in (row["source_path"] + row["relative_path"]).lower()]
    if len(expected) != inventory["total_file_count"] or len(latest) != len(expected):
        raise RuntimeError("Inventory and manifest object cardinality do not match or contain MTBS")

    client = boto3.client(
        "s3",
        endpoint_url=os.environ.get("V2_MINIO_ENDPOINT", "http://127.0.0.1:9000"),
        aws_access_key_id=os.environ["V2_MINIO_BOOTSTRAP_ACCESS_KEY"],
        aws_secret_access_key=os.environ["V2_MINIO_BOOTSTRAP_SECRET_KEY"],
        region_name=os.environ.get("V2_MINIO_REGION", "us-east-1"),
    )
    for row in expected:
        event = latest.get(str(Path(row["source_path"]).resolve()).casefold())
        if not event or event.get("status") not in {"copied_verified", "already_present_verified"}:
            raise RuntimeError(f"No verified manifest record for source {row['source_path']}")
        if event["size_bytes"] != row["size_bytes"]:
            raise RuntimeError("Source inventory size differs from final manifest")
        key = (event["bucket"], event["object_key"])
        head = client.head_object(Bucket=key[0], Key=key[1])
        metadata = {str(k).lower(): str(v) for k, v in head.get("Metadata", {}).items()}
        if (
            head["ContentLength"] != row["size_bytes"]
            or metadata.get("sha256") != event["sha256"]
            or metadata.get("provenance") != "legacy_import"
        ):
            raise RuntimeError(f"Remote object metadata mismatch: s3://{key[0]}/{key[1]}")

    fs = S3FileSystem(
        access_key=os.environ["V2_MINIO_BOOTSTRAP_ACCESS_KEY"],
        secret_key=os.environ["V2_MINIO_BOOTSTRAP_SECRET_KEY"],
        endpoint_override=os.environ.get("V2_MINIO_ENDPOINT", "http://127.0.0.1:9000").removeprefix("http://").removeprefix("https://"),
        scheme="http",
        region=os.environ.get("V2_MINIO_REGION", "us-east-1"),
        force_virtual_addressing=False,
    )
    samples = [
        "wildfire-gold/legacy_import/import_id=audit-initial/gold/dashboard/gold_fire_daily.parquet",
        "wildfire-gold/legacy_import/import_id=audit-initial/gold/ml/gold_ml_station_day_features.parquet",
        "wildfire-gold/legacy_import/import_id=audit-initial/gold/serving_v2/gold_prediction_region.parquet",
    ]
    metadata_rows = []
    for key in samples:
        with fs.open_input_file(key) as source:
            metadata = pq.read_metadata(source)
            metadata_rows.append((key.split("/")[-1], metadata.num_rows, metadata.num_columns))

    total_imported = sum(int(row["size_bytes"]) for row in expected)
    print(
        f"LEGACY_MIGRATION_VERIFIED files={len(expected)} bytes={total_imported} "
        "remote_head_sha_metadata=PASS provenance=legacy_import"
    )
    for filename, rows, columns in metadata_rows:
        print(f"GOLD_PARQUET_READABLE file={filename} rows_metadata={rows} columns={columns}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
