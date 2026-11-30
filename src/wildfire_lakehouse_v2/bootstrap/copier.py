"""Resumable, non-overwriting S3 upload and read-back verification."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, Callable

from wildfire_lakehouse_v2.bootstrap.inventory import InventoryRecord, CHUNK_BYTES, sha256_file
from wildfire_lakehouse_v2.bootstrap.manifest import atomic_json_write


class ObjectConflictError(RuntimeError):
    """Raised when an object key exists with content other than this source."""


def _error_code(exc: Exception) -> str | None:
    return getattr(exc, "response", {}).get("Error", {}).get("Code")


class S3BootstrapCopier:
    def __init__(
        self,
        client: Any,
        state_dir: Path,
        *,
        multipart_threshold: int = 64 * 1024 * 1024,
        part_size: int = 16 * 1024 * 1024,
        chunk_bytes: int = CHUNK_BYTES,
        progress: Callable[[str], None] | None = None,
    ) -> None:
        if part_size < 5 * 1024 * 1024:
            raise ValueError("S3 multipart part_size must be at least 5 MiB")
        self.client = client
        self.state_dir = state_dir
        self.multipart_threshold = multipart_threshold
        self.part_size = part_size
        self.chunk_bytes = chunk_bytes
        self.progress = progress or (lambda _message: None)
        self.state_dir.mkdir(parents=True, exist_ok=True)

    def _require_conditional_create(self, operation: str) -> None:
        """Fail closed unless the installed S3 SDK can send a create-only precondition."""
        service_model = getattr(getattr(self.client, "meta", None), "service_model", None)
        if service_model is None:
            return  # Injected test doubles may implement the precondition directly.
        members = service_model.operation_model(operation).input_shape.members
        if "IfNoneMatch" not in members:
            raise RuntimeError(f"Installed S3 client lacks {operation}.IfNoneMatch; refusing a non-conditional write")

    def _state_path(self, item: InventoryRecord) -> Path:
        identity = hashlib.sha256(f"{item.bucket}/{item.object_key}".encode()).hexdigest()
        return self.state_dir / f"{identity}.json"

    def _head_or_none(self, item: InventoryRecord) -> dict[str, Any] | None:
        try:
            return self.client.head_object(Bucket=item.bucket, Key=item.object_key)
        except Exception as exc:
            if _error_code(exc) in {"404", "NoSuchKey", "NotFound"}:
                return None
            raise

    def _verify_existing(self, item: InventoryRecord, head: dict[str, Any], *, provenance: str, readback: bool) -> dict[str, Any]:
        metadata = {str(k).lower(): str(v) for k, v in head.get("Metadata", {}).items()}
        if (int(head.get("ContentLength", -1)) != item.size_bytes
                or metadata.get("sha256") != item.sha256
                or metadata.get("provenance") != provenance
                or metadata.get("layer") != item.layer):
            raise ObjectConflictError(f"Existing object differs; refusing overwrite: s3://{item.bucket}/{item.object_key}")
        if readback:
            self.verify_readback(item)
        return {"status": "already_present_verified", "readback_verified": readback}

    def verify_readback(self, item: InventoryRecord) -> None:
        response = self.client.get_object(Bucket=item.bucket, Key=item.object_key)
        body = response["Body"]
        digest = hashlib.sha256()
        size = 0
        try:
            while True:
                chunk = body.read(self.chunk_bytes)
                if not chunk:
                    break
                digest.update(chunk)
                size += len(chunk)
        finally:
            body.close()
        if size != item.size_bytes or digest.hexdigest() != item.sha256:
            raise IOError(f"Read-back checksum mismatch: s3://{item.bucket}/{item.object_key}")

    def copy(self, item: InventoryRecord, *, provenance: str = "legacy_import", execute: bool = False, readback: bool = True) -> dict[str, Any]:
        if provenance not in {"legacy_import", "test_fixture"}:
            raise ValueError("Unsupported provenance")
        if provenance == "legacy_import" and not item.object_key.startswith("legacy_import/"):
            raise ValueError("legacy_import objects must use a legacy_import/ key namespace")
        if provenance == "test_fixture" and not item.object_key.startswith("test_fixture/"):
            raise ValueError("test_fixture objects must use a test_fixture/ key namespace")

        head = self._head_or_none(item)
        if head is not None:
            return self._verify_existing(item, head, provenance=provenance, readback=readback)
        if not execute:
            return {"status": "dry_run", "readback_verified": False}

        source = Path(item.source_path)
        before = source.stat()
        if (before.st_size, before.st_mtime_ns) != (item.size_bytes, item.source_mtime_ns):
            raise RuntimeError(f"Source changed since inventory: {source}")
        if sha256_file(source, self.chunk_bytes) != item.sha256:
            raise RuntimeError(f"Source checksum changed since inventory: {source}")
        metadata = {"sha256": item.sha256, "provenance": provenance, "layer": item.layer}
        if item.size_bytes < self.multipart_threshold:
            self._require_conditional_create("PutObject")
            with source.open("rb") as stream:
                try:
                    self.client.put_object(
                        Bucket=item.bucket,
                        Key=item.object_key,
                        Body=stream,
                        ContentLength=item.size_bytes,
                        Metadata=metadata,
                        IfNoneMatch="*",
                    )
                except Exception:
                    raced = self._head_or_none(item)
                    if raced is None:
                        raise
                    self._verify_existing(item, raced, provenance=provenance, readback=readback)
        else:
            self._require_conditional_create("CompleteMultipartUpload")
            self._multipart_copy(item, metadata)

        after = source.stat()
        if ((after.st_size, after.st_mtime_ns) != (item.size_bytes, item.source_mtime_ns)
                or sha256_file(source, self.chunk_bytes) != item.sha256):
            raise RuntimeError(f"Source changed while uploading: {source}")
        written = self._head_or_none(item)
        if written is None:
            raise IOError(f"Uploaded object is not readable by HEAD: s3://{item.bucket}/{item.object_key}")
        self._verify_existing(item, written, provenance=provenance, readback=readback)
        return {"status": "copied_verified", "readback_verified": readback}

    def _multipart_copy(self, item: InventoryRecord, metadata: dict[str, str]) -> None:
        state_path = self._state_path(item)
        identity = {"bucket": item.bucket, "key": item.object_key, "source_path": item.source_path, "size_bytes": item.size_bytes, "sha256": item.sha256}
        state = json.loads(state_path.read_text(encoding="utf-8")) if state_path.exists() else None
        if state is not None and any(state.get(k) != v for k, v in identity.items()):
            raise RuntimeError(f"Multipart checkpoint does not match current source: {state_path}")
        if not state or not state.get("upload_id"):
            response = self.client.create_multipart_upload(Bucket=item.bucket, Key=item.object_key, Metadata=metadata)
            state = {**identity, "upload_id": response["UploadId"], "parts": {}}
            atomic_json_write(state_path, state)

        uploaded_parts: dict[int, str] = {}
        try:
            paginator = self.client.get_paginator("list_parts")
            for page in paginator.paginate(Bucket=item.bucket, Key=item.object_key, UploadId=state["upload_id"]):
                for part in page.get("Parts", []):
                    uploaded_parts[int(part["PartNumber"])] = str(part["ETag"])
        except Exception as exc:
            if _error_code(exc) not in {"NoSuchUpload", "404", "NotFound"}:
                raise
            response = self.client.create_multipart_upload(Bucket=item.bucket, Key=item.object_key, Metadata=metadata)
            state = {**identity, "upload_id": response["UploadId"], "parts": {}}
            atomic_json_write(state_path, state)
            uploaded_parts = {}

        effective_part_size = max(self.part_size, (item.size_bytes + 9999) // 10000)
        if effective_part_size > 5 * 1024 * 1024 * 1024:
            raise ValueError("Object exceeds S3 multipart maximum with configured part size")
        part_count = (item.size_bytes + effective_part_size - 1) // effective_part_size
        with Path(item.source_path).open("rb") as stream:
            for part_number in range(1, part_count + 1):
                if part_number in uploaded_parts:
                    continue
                stream.seek((part_number - 1) * effective_part_size)
                body = stream.read(effective_part_size)
                response = self.client.upload_part(
                    Bucket=item.bucket,
                    Key=item.object_key,
                    UploadId=state["upload_id"],
                    PartNumber=part_number,
                    Body=body,
                )
                uploaded_parts[part_number] = response["ETag"]
                state["parts"] = {str(k): v for k, v in uploaded_parts.items()}
                atomic_json_write(state_path, state)
                self.progress(f"Uploaded part {part_number}/{part_count} for {item.relative_path}")

        ordered = [{"PartNumber": number, "ETag": uploaded_parts[number]} for number in sorted(uploaded_parts)]
        try:
            self.client.complete_multipart_upload(
                Bucket=item.bucket,
                Key=item.object_key,
                UploadId=state["upload_id"],
                MultipartUpload={"Parts": ordered},
                IfNoneMatch="*",
            )
        except Exception:
            raced = self._head_or_none(item)
            if raced is None:
                raise
            self._verify_existing(item, raced, provenance=metadata["provenance"], readback=False)
            try:
                self.client.abort_multipart_upload(Bucket=item.bucket, Key=item.object_key, UploadId=state["upload_id"])
            except Exception:
                pass
