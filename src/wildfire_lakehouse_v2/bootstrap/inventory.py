"""Streaming, read-only local inventory and SHA-256 calculation."""

from __future__ import annotations

import hashlib
import os
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Iterator

from wildfire_lakehouse_v2.bootstrap.config import ImportRoot, object_key

CHUNK_BYTES = 8 * 1024 * 1024
SECRET_FILE_NAMES = {"credentials.json", "secrets.json", "id_rsa", "id_ed25519"}


@dataclass(frozen=True, slots=True)
class InventoryRecord:
    layer: str
    source_path: str
    relative_path: str
    bucket: str
    object_key: str
    size_bytes: int
    source_mtime_ns: int
    sha256: str

    def as_dict(self) -> dict[str, object]:
        return asdict(self)


def sha256_file(path: Path, chunk_bytes: int = CHUNK_BYTES) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(chunk_bytes), b""):
            digest.update(chunk)
    return digest.hexdigest()


def iter_inventory(roots: list[ImportRoot], run_id: str, provenance: str = "legacy_import") -> Iterator[InventoryRecord]:
    """Walk explicit roots; skip symlinks and fail on unreadable or changing files."""
    for root in roots:
        for dirpath, dirnames, filenames in os.walk(root.source_root, followlinks=False):
            base = Path(dirpath)
            dirnames[:] = sorted(d for d in dirnames if not (base / d).is_symlink())
            for filename in sorted(filenames):
                path = base / filename
                # Never include dotenv/credential files even if a caller maps a broad root by mistake.
                if filename == ".env" or filename.startswith(".env.") or filename.lower() in SECRET_FILE_NAMES:
                    continue
                if path.is_symlink() or not path.is_file():
                    continue
                before = path.stat()
                relative = path.relative_to(root.source_root).as_posix()
                digest = sha256_file(path)
                after = path.stat()
                if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
                    raise RuntimeError(f"Source changed while hashing; inventory aborted: {path}")
                yield InventoryRecord(
                    layer=root.layer,
                    source_path=str(path),
                    relative_path=relative,
                    bucket=root.bucket,
                    object_key=object_key(root, relative, run_id, provenance),
                    size_bytes=before.st_size,
                    source_mtime_ns=before.st_mtime_ns,
                    sha256=digest,
                )
