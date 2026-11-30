"""Copy one small existing non-MTBS Gold artifact without transforming it."""

from __future__ import annotations

import json
from pathlib import Path

from wildfire_lakehouse_v2.bootstrap.cli import _new_s3_client
from wildfire_lakehouse_v2.bootstrap.copier import S3BootstrapCopier
from wildfire_lakehouse_v2.bootstrap.inventory import InventoryRecord, sha256_file


ROOT = Path(__file__).resolve().parents[1]
INVENTORY = ROOT / "outputs" / "legacy_inventory" / "legacy_inventory_metadata.json"
STATE = ROOT / "outputs" / "bootstrap" / "state" / "real-copy-smoke"


def main() -> int:
    inventory = json.loads(INVENTORY.read_text(encoding="utf-8"))
    rows = [
        row for row in inventory["files"]
        if row["layer"] == "gold" and row["relative_path"] == "dashboard/gold_fire_daily.parquet"
    ]
    if len(rows) != 1:
        raise RuntimeError("Expected exactly one inventoried small dashboard Gold file")
    row = rows[0]
    if "mtbs" in (row["source_path"] + row["relative_path"]).lower():
        raise RuntimeError("Refusing to process MTBS")
    source = Path(row["source_path"])
    before = source.stat()
    if before.st_size != row["size_bytes"]:
        raise RuntimeError("Source file size no longer matches metadata inventory")
    item = InventoryRecord(
        layer=row["layer"],
        source_path=str(source),
        relative_path=row["relative_path"],
        bucket=row["bucket"],
        object_key=row["object_key"],
        size_bytes=before.st_size,
        source_mtime_ns=before.st_mtime_ns,
        sha256=sha256_file(source),
    )
    result = S3BootstrapCopier(_new_s3_client(), STATE).copy(
        item, provenance="legacy_import", execute=True, readback=True
    )
    if source.stat().st_mtime_ns != before.st_mtime_ns:
        raise RuntimeError("Source mtime changed during copy verification")
    print(
        f"REAL_COPY_SMOKE_PASS status={result['status']} bytes={item.size_bytes} "
        f"sha256={item.sha256} uri=s3://{item.bucket}/{item.object_key}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
