"""Atomic local manifest/checkpoint writes outside source roots."""

from __future__ import annotations

import json
import os
import tempfile
import time
from pathlib import Path
from typing import Any


def ensure_outside_sources(path: Path, source_roots: list[Path]) -> Path:
    target = path.expanduser().resolve()
    for root in source_roots:
        resolved_root = root.resolve(strict=True)
        if target == resolved_root or resolved_root in target.parents:
            raise ValueError(f"Manifest/state output cannot be inside a source root: {resolved_root}")
    return target


def atomic_json_write(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
            json.dump(payload, stream, ensure_ascii=False, indent=2, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        # Windows scanners and sync clients can briefly hold either pathname.
        # Retain atomic replace semantics, but retry transient sharing violations.
        for attempt in range(7):
            try:
                Path(temp_name).replace(path)
                break
            except PermissionError:
                if attempt == 6:
                    raise
                time.sleep(min(0.1 * (2**attempt), 2.0))
    except Exception:
        try:
            os.unlink(temp_name)
        except FileNotFoundError:
            pass
        raise
