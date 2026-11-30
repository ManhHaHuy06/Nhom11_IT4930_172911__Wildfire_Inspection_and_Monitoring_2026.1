"""Validate existing metadata-only inventory without reading dataset contents."""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
INVENTORY = ROOT / "outputs" / "legacy_inventory" / "legacy_inventory_metadata.json"


def main() -> int:
    payload = json.loads(INVENTORY.read_text(encoding="utf-8"))
    rows = payload["files"]
    mtbs = [row for row in rows if "mtbs" in (row["source_path"] + row["relative_path"]).lower()]
    mtbs_existing = [row for row in mtbs if Path(row["source_path"]).exists()]
    safe_rows = [row for row in rows if row not in mtbs]
    missing = [row for row in safe_rows if not Path(row["source_path"]).is_file()]
    size_mismatch = [
        row for row in safe_rows
        if Path(row["source_path"]).is_file()
        and Path(row["source_path"]).stat().st_size != row["size_bytes"]
    ]
    counts = Counter(row["layer"] for row in safe_rows)
    totals: Counter[str] = Counter()
    for row in safe_rows:
        totals[row["layer"]] += int(row["size_bytes"])

    print(f"inventory_files={len(rows)} inventory_bytes={payload['total_bytes']}")
    print(f"mtbs_inventory_refs={len(mtbs)} mtbs_files_present={len(mtbs_existing)}")
    for row in mtbs_existing:
        # Do not read, hash, or otherwise process any MTBS file.
        print(f"MTBS_PRESENT layer={row['layer']} path={row['source_path']}")
    for layer in sorted(counts):
        print(f"layer={layer} files={counts[layer]} bytes={totals[layer]}")
    print(f"missing_non_mtbs_files={len(missing)} size_mismatches={len(size_mismatch)}")
    for row in missing[:20]:
        print(f"MISSING layer={row['layer']} path={row['source_path']}")
    for row in size_mismatch[:20]:
        print(f"SIZE_MISMATCH layer={row['layer']} path={row['source_path']}")
    return 2 if mtbs_existing or missing or size_mismatch else 0


if __name__ == "__main__":
    raise SystemExit(main())
