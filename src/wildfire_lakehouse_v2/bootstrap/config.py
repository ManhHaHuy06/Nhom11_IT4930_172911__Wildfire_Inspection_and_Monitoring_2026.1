"""Explicit local-to-object mapping configuration for bootstrap imports."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$")
_LAYERS = {"bronze", "silver", "gold", "model_artifacts", "prediction_outputs"}


@dataclass(frozen=True, slots=True)
class ImportRoot:
    layer: str
    source_root: Path
    bucket: str
    key_prefix: str = ""

    def __post_init__(self) -> None:
        if self.layer not in _LAYERS:
            raise ValueError(f"Unsupported layer: {self.layer}")
        if not self.bucket or "/" in self.bucket:
            raise ValueError("bucket must be a non-empty bucket name")
        if self.key_prefix.startswith("/") or ".." in self.key_prefix.split("/"):
            raise ValueError("key_prefix must be relative and cannot traverse directories")
        if not self.source_root.is_dir():
            raise ValueError(f"Source root is not an existing directory: {self.source_root}")


def validate_run_id(value: str) -> str:
    if not _ID.fullmatch(value):
        raise ValueError("run/import ID must be 1-80 safe ASCII letters, digits, dot, underscore, or hyphen")
    return value


def object_key(root: ImportRoot, relative_path: str, run_id: str, provenance: str) -> str:
    validate_run_id(run_id)
    if provenance not in {"legacy_import", "test_fixture"}:
        raise ValueError("provenance must be legacy_import or test_fixture")
    parts = Path(relative_path).parts
    if not parts or any(part in ("", ".", "..") for part in parts):
        raise ValueError("relative path is invalid")
    namespace = f"{provenance}/import_id={run_id}" if provenance == "legacy_import" else f"{provenance}/run_id={run_id}"
    suffix = "/".join(parts)
    pieces = [namespace]
    if root.key_prefix:
        pieces.append(root.key_prefix.strip("/"))
    pieces.append(suffix)
    return "/".join(pieces)


def load_roots(path: Path) -> list[ImportRoot]:
    """Load caller-authored JSON mappings; paths are never inferred from repo names."""
    payload: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    roots = payload.get("roots")
    if not isinstance(roots, list) or not roots:
        raise ValueError("mapping JSON must contain a non-empty 'roots' array")
    result = []
    seen = set()
    for row in roots:
        root = ImportRoot(
            layer=row["layer"],
            source_root=Path(row["source_root"]).expanduser().resolve(strict=True),
            bucket=row["bucket"],
            key_prefix=row.get("key_prefix", ""),
        )
        canonical = str(root.source_root).casefold()
        if canonical in seen:
            raise ValueError(f"duplicate source root in mapping: {root.source_root}")
        seen.add(canonical)
        result.append(root)
    return result
