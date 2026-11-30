"""Low-cost, read-only inventory for planning a legacy object-store import.

This module records filesystem metadata only. It deliberately does not read file
contents or compute checksums; those are deferred to the explicitly approved
streaming copy operation.
"""
from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from wildfire_lakehouse_v2.bootstrap.config import ImportRoot, load_roots, object_key, validate_run_id

_SECRET_NAMES = {".env", "credentials.json", "secrets.json", "id_rsa", "id_ed25519"}


def build_metadata_inventory(roots: list[ImportRoot], *, run_id: str, provenance: str = "legacy_import") -> dict[str, Any]:
    """Return a deterministic file inventory using stat metadata only."""
    run_id = validate_run_id(run_id)
    if provenance not in {"legacy_import", "test_fixture"}:
        raise ValueError("provenance must be legacy_import or test_fixture")

    records: list[dict[str, Any]] = []
    targets: set[tuple[str, str]] = set()
    for root in roots:
        for dirpath, dirnames, filenames in os.walk(root.source_root, followlinks=False):
            base = Path(dirpath)
            dirnames[:] = sorted(name for name in dirnames if not (base / name).is_symlink())
            for filename in sorted(filenames):
                if filename.lower() in _SECRET_NAMES or filename.lower().startswith(".env."):
                    continue
                path = base / filename
                if path.is_symlink() or not path.is_file():
                    continue
                before = path.stat()
                relative = path.relative_to(root.source_root).as_posix()
                key = object_key(root, relative, run_id, provenance)
                target = (root.bucket, key)
                if target in targets:
                    raise ValueError(f"duplicate target object mapping: s3://{root.bucket}/{key}")
                targets.add(target)
                records.append({
                    "layer": root.layer,
                    "source_path": str(path),
                    "relative_path": relative,
                    "bucket": root.bucket,
                    "object_key": key,
                    "object_uri": f"s3://{root.bucket}/{key}",
                    "size_bytes": before.st_size,
                    "source_mtime_ns": before.st_mtime_ns,
                    "checksum_status": "NOT_COMPUTED_METADATA_ONLY",
                    "migration_status": "PENDING",
                })
    records.sort(key=lambda row: (row["layer"], row["source_path"].casefold()))
    totals: dict[str, dict[str, int]] = {}
    for row in records:
        summary = totals.setdefault(row["layer"], {"file_count": 0, "total_bytes": 0})
        summary["file_count"] += 1
        summary["total_bytes"] += row["size_bytes"]
    return {
        "inventory_type": "filesystem_metadata_only",
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "provenance": provenance,
        "run_id": run_id,
        "content_read": False,
        "checksums_computed": False,
        "layer_totals": totals,
        "total_file_count": len(records),
        "total_bytes": sum(row["size_bytes"] for row in records),
        "files": records,
    }


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mapping", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--provenance", choices=("legacy_import", "test_fixture"), default="legacy_import")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    output = args.output.resolve()
    v2_root = Path(__file__).resolve().parents[3]
    if output.exists():
        raise FileExistsError(f"Refusing to overwrite inventory: {output}")
    if output != v2_root and v2_root not in output.parents:
        raise ValueError(f"Inventory output must stay inside V2: {v2_root}")
    inventory = build_metadata_inventory(load_roots(args.mapping), run_id=args.run_id, provenance=args.provenance)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(inventory, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({key: inventory[key] for key in ("inventory_type", "total_file_count", "total_bytes", "layer_totals")}, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
