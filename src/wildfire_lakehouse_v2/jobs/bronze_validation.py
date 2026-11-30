"""Read-only fixture Bronze artifact validation handler."""
from __future__ import annotations

from pathlib import Path
from typing import Any, Mapping

from wildfire_lakehouse_v2.validation.artifact import validate_artifact


def validate_bronze_fixture(conf: Mapping[str, Any]) -> dict[str, Any]:
    artifacts = conf.get("artifacts")
    if not isinstance(artifacts, list) or not artifacts:
        raise ValueError("bronze_validation requires a non-empty artifacts list in fixture configuration")
    results = []
    for item in artifacts:
        if not isinstance(item, Mapping) or not item.get("path") or not item.get("format"):
            raise ValueError("each Bronze artifact requires explicit path and format")
        path = Path(str(item["path"])).expanduser().resolve()
        if not path.is_file():
            raise FileNotFoundError(f"fixture Bronze artifact does not exist: {path}")
        result = validate_artifact(
            path,
            str(item["format"]),
            compute_sha256=bool(item.get("compute_sha256", False)),
            max_json_bytes=int(item.get("max_json_bytes", 128 * 1024 * 1024)),
        )
        results.append({
            "path": result.path,
            "format": result.format,
            "method": result.method,
            "size_bytes": result.size_bytes,
            "valid": result.valid,
            "row_count": result.row_count,
            "columns": list(result.columns),
            "sha256": result.sha256,
            "errors": list(result.errors),
        })
    return {"status": "validated" if all(row["valid"] for row in results) else "quality_failed", "artifacts": results}
