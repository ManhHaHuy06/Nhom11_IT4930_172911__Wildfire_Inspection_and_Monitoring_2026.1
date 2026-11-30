"""Create an explicit, non-overwriting mapping from verified inventory roots."""

from __future__ import annotations

import json
import os
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
INVENTORY = ROOT / "outputs" / "legacy_inventory" / "legacy_inventory_metadata.json"
TARGET = ROOT / "outputs" / "bootstrap" / "legacy_roots.json"
PROJECT = ROOT.parent
LAYERS = {
    "bronze": ("data/bronze", "wildfire-bronze", "bronze"),
    "silver": ("data/silver", "wildfire-silver", "silver"),
    "gold": ("data/gold", "wildfire-gold", "gold"),
    "model_artifacts": ("models/wildfire_xgboost", "wildfire-model-artifacts", "models/wildfire_xgboost"),
}


def main() -> int:
    if TARGET.exists():
        raise FileExistsError(f"Refusing to overwrite existing mapping: {TARGET}")
    inventory = json.loads(INVENTORY.read_text(encoding="utf-8"))
    rows = inventory["files"]
    mtbs = [r for r in rows if "mtbs" in (r["source_path"] + r["relative_path"]).lower()]
    if mtbs:
        raise RuntimeError("Inventory contains MTBS references; refusing to prepare a mapping")

    roots: list[dict[str, str]] = []
    for layer, (relative, bucket, prefix) in LAYERS.items():
        source = (PROJECT / Path(relative)).resolve(strict=True)
        expected = [r for r in rows if r["layer"] == layer]
        if not expected or any(not Path(r["source_path"]).is_relative_to(source) for r in expected):
            raise RuntimeError(f"Current inventory does not match expected source root for {layer}")
        roots.append(
            {
                "layer": layer,
                "source_root": str(source),
                "bucket": bucket,
                "key_prefix": prefix,
            }
        )

    TARGET.parent.mkdir(parents=True, exist_ok=True)
    TARGET.write_text(json.dumps({"roots": roots}, indent=2) + "\n", encoding="utf-8")
    total = sum(r["size_bytes"] for r in rows)
    print(f"MAPPING_READY roots={len(roots)} inventory_files={len(rows)} bytes={total} target={TARGET}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
