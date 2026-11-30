"""Create-only, test-bucket Parquet publication using the verified bootstrap copier."""
from __future__ import annotations

import json
import os
import time
import uuid
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Mapping

from wildfire_lakehouse_v2.bootstrap.copier import ObjectConflictError, S3BootstrapCopier
from wildfire_lakehouse_v2.bootstrap.inventory import InventoryRecord, sha256_file
from wildfire_lakehouse_v2.storage.uri import ObjectURI


class S3FixturePublisher:
    """Publishes versioned test objects; complete manifest is the commit marker.

    Uploaded artifacts remain uncommitted until the final manifest is written.
    Local staging files persist under `state_dir` so retries can resume multipart
    checkpoints without changing source identity.
    """

    def __init__(self, client, state_dir: str | Path, *, bucket: str,
                 multipart_threshold: int = 64 * 1024 * 1024,
                 part_size: int = 16 * 1024 * 1024, retries: int = 3,
                 retry_delay_seconds: float = 0.1):
        if not bucket.startswith("wildfire-test-"):
            raise ValueError("transformation publication is restricted to wildfire-test-* buckets")
        if retries < 1:
            raise ValueError("retries must be positive")
        self.client = client
        self.bucket = bucket
        self.retries = retries
        self.retry_delay = retry_delay_seconds
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.copier = S3BootstrapCopier(
            client, self.state_dir, multipart_threshold=multipart_threshold,
            part_size=part_size,
        )

    @staticmethod
    def _safe(value: str, name: str):
        if not value or "/" in value or "\\" in value or value in {".", ".."}:
            raise ValueError(f"{name} must be a safe path segment")

    def _copy_retry(self, item: InventoryRecord):
        for attempt in range(self.retries):
            try:
                return self.copier.copy(item, provenance="test_fixture", execute=True, readback=True)
            except ObjectConflictError:
                raise
            except Exception:
                if attempt + 1 == self.retries:
                    raise
                time.sleep(self.retry_delay * (2 ** attempt))

    def _record(self, path: Path, key: str, layer: str) -> InventoryRecord:
        stat = path.stat()
        return InventoryRecord(
            layer=layer, source_path=str(path), relative_path=path.name,
            bucket=self.bucket, object_key=key, size_bytes=stat.st_size,
            source_mtime_ns=stat.st_mtime_ns, sha256=sha256_file(path),
        )

    @staticmethod
    def _stage_frame(frame, target: Path) -> Path:
        target.parent.mkdir(parents=True, exist_ok=True)
        temp = target.with_name(target.name + f".{uuid.uuid4().hex}.partial")
        try:
            frame.to_parquet(temp, index=False)
            if target.exists():
                if sha256_file(target) != sha256_file(temp):
                    raise ObjectConflictError(f"Local staged output differs for immutable version: {target}")
                return target
            # Atomic create-only publication on the same local volume.
            try:
                os.link(temp, target)
            except FileExistsError:
                if sha256_file(target) != sha256_file(temp):
                    raise ObjectConflictError(f"Concurrent local staging conflict: {target}")
            return target
        finally:
            temp.unlink(missing_ok=True)

    @staticmethod
    def _stage_manifest(target: Path, content: bytes) -> Path:
        target.parent.mkdir(parents=True, exist_ok=True)
        temp = target.with_name(target.name + f".{uuid.uuid4().hex}.partial")
        try:
            temp.write_bytes(content)
            if target.exists():
                if target.read_bytes() != content:
                    raise ObjectConflictError(f"Local run manifest differs for immutable version: {target}")
                return target
            try:
                os.link(temp, target)
            except FileExistsError:
                if target.read_bytes() != content:
                    raise ObjectConflictError(f"Concurrent local manifest conflict: {target}")
            return target
        finally:
            temp.unlink(missing_ok=True)

    def _manifest_body(self, *, run_id, job_name, job_version, output_version, input_versions, input_uris, staged):
        return {
            "status": "complete", "provenance": "test_fixture", "run_id": run_id,
            "job_name": job_name, "job_version": job_version,
            "output_version": output_version,
            "input_versions": dict(sorted(input_versions.items())),
            "input_uris": dict(sorted(input_uris.items())),
            "artifacts": {
                name: {
                    "uri": f"s3://{self.bucket}/{record.object_key}",
                    "rows": metadata["rows"], "columns": metadata["columns"],
                    "dtypes": metadata["dtypes"], "size_bytes": record.size_bytes,
                    "sha256": record.sha256,
                }
                for name, record, metadata in staged
            },
        }

    def publish(self, tables: Mapping[str, object], *, run_id: str,
                input_versions: Mapping[str, str], input_uris: Mapping[str, str],
                job_name: str, job_version: str, output_version: str,
                dry_run: bool = True) -> dict:
        self._safe(run_id, "run_id")
        self._safe(output_version, "output_version")
        self._safe(job_version, "job_version")
        if not tables:
            raise ValueError("at least one output table is required")
        if not input_versions or set(input_versions) != set(input_uris):
            raise ValueError("each explicit input URI requires a matching input version")
        for name in tables:
            self._safe(name, "table name")

        prefix = f"test_fixture/run_id={run_id}/version={output_version}"
        manifest_key = f"{prefix}/manifest.json"
        manifest_uri = f"s3://{self.bucket}/{manifest_key}"
        if dry_run:
            with TemporaryDirectory(prefix="wildfire_v2_transform_dryrun_") as td:
                staged=[]
                for name,frame in sorted(tables.items()):
                    local=Path(td)/f"{name}.parquet"
                    frame.to_parquet(local,index=False)
                    key=f"{prefix}/staged/{name}.parquet"
                    record=self._record(local,key,"gold" if name.startswith("gold_") else "silver")
                    staged.append((name,record,{"rows":len(frame),"columns":list(frame.columns),"dtypes":{column:str(dtype) for column,dtype in frame.dtypes.items()}}))
                body=self._manifest_body(run_id=run_id,job_name=job_name,job_version=job_version,output_version=output_version,input_versions=input_versions,input_uris=input_uris,staged=staged)
                return {"status":"dry_run","manifest_uri":manifest_uri,"objects":[f"s3://{self.bucket}/{record.object_key}" for _,record,_ in staged],"manifest":body}
        stage_root = self.state_dir / "_staging" / run_id / output_version
        staged = []
        # Local staging is versioned and create-only. The copier streams from
        # these files and uses multipart/resume where needed.
        for name, frame in sorted(tables.items()):
            local = self._stage_frame(frame, stage_root / f"{name}.parquet")
            key = f"{prefix}/staged/{name}.parquet"
            record = self._record(local, key, "gold" if name.startswith("gold_") else "silver")
            metadata = {
                "rows": len(frame), "columns": list(frame.columns),
                "dtypes": {column: str(dtype) for column, dtype in frame.dtypes.items()},
            }
            staged.append((name, record, metadata))

        body = self._manifest_body(run_id=run_id,job_name=job_name,job_version=job_version,output_version=output_version,input_versions=input_versions,input_uris=input_uris,staged=staged)
        manifest_bytes = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")

        # Existing complete versions are accepted only when the semantic
        # manifest and all artifact checksums match exactly.
        try:
            self.client.head_object(Bucket=self.bucket, Key=manifest_key)
            response = self.client.get_object(Bucket=self.bucket, Key=manifest_key)
            try:
                existing = json.loads(response["Body"].read().decode("utf-8"))
            finally:
                response["Body"].close()
            if existing != body:
                raise ObjectConflictError(f"Published run manifest differs: {manifest_uri}")
            for _, record, _ in staged:
                self._copy_retry(record)
            return {"status": "already_published_verified", "manifest_uri": manifest_uri, "manifest": body}
        except ObjectConflictError:
            raise
        except Exception as exc:
            code = getattr(exc, "response", {}).get("Error", {}).get("Code")
            if code not in {"404", "NoSuchKey", "NotFound"}:
                raise

        # All immutable objects are uploaded and read-back verified before the
        # manifest commit object makes this version consumable.
        for _, record, _ in staged:
            self._copy_retry(record)
        local_manifest = self._stage_manifest(stage_root / "manifest.json", manifest_bytes)
        manifest_record = self._record(local_manifest, manifest_key, "metadata")
        self._copy_retry(manifest_record)
        return {"status": "published_verified", "manifest_uri": manifest_uri, "manifest": body}


class S3PartitionCommitter:
    """Stage immutable partition objects and publish one manifest last."""

    def __init__(self, client, state_dir: str | Path, *, bucket: str, run_id: str,
                 output_version: str, job_name: str, job_version: str,
                 input_versions: Mapping[str, str], input_uris: Mapping[str, str],
                 multipart_threshold: int = 64 * 1024 * 1024,
                 part_size: int = 16 * 1024 * 1024, retries: int = 3):
        if not bucket.startswith("wildfire-test-"):
            raise ValueError("partition publication is restricted to wildfire-test-* buckets")
        for value, label in ((run_id, "run_id"), (output_version, "output_version"), (job_version, "job_version"), (job_name, "job_name")):
            S3FixturePublisher._safe(value, label)
        if not input_versions or set(input_versions) != set(input_uris):
            raise ValueError("partition committer requires explicit matching input versions and URIs")
        self.client = client
        self.bucket = bucket
        self.run_id = run_id
        self.output_version = output_version
        self.job_name = job_name
        self.job_version = job_version
        self.input_versions = dict(sorted(input_versions.items()))
        self.input_uris = dict(sorted(input_uris.items()))
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.publisher = S3FixturePublisher(client, self.state_dir, bucket=bucket,
                                             multipart_threshold=multipart_threshold,
                                             part_size=part_size, retries=retries)

    def stage_partition(self, frame, partition_id: int, *, table_name: str):
        S3FixturePublisher._safe(table_name, "table_name")
        if partition_id < 0:
            raise ValueError("partition_id cannot be negative")
        stage_root = self.state_dir / "_partition_staging" / self.run_id / self.output_version
        path = self.publisher._stage_frame(frame, stage_root / table_name / f"partition={partition_id:05d}.parquet")
        key = f"test_fixture/run_id={self.run_id}/version={self.output_version}/staged/{table_name}/partition={partition_id:05d}.parquet"
        record = self.publisher._record(path, key, "gold")
        copied = self.publisher._copy_retry(record)
        return {
            "table": table_name,
            "partition_id": partition_id,
            "uri": f"s3://{self.bucket}/{key}",
            "rows": len(frame),
            "size_bytes": record.size_bytes,
            "sha256": record.sha256,
            "readback_verified": copied.get("readback_verified", False),
        }

    def commit_manifest(self, runner_manifest: Mapping[str, Any]):
        if runner_manifest.get("status") != "complete":
            raise ValueError("only a complete, quality-gated partition run can be committed")
        partition_outputs = runner_manifest.get("staged_outputs")
        if not isinstance(partition_outputs, list) or not partition_outputs:
            raise ValueError("cannot publish an empty partition run")
        artifacts = []
        for entry in partition_outputs:
            if isinstance(entry, list):
                artifacts.extend(entry)
            elif isinstance(entry, Mapping):
                artifacts.append(entry)
            else:
                raise ValueError("partition manifest contains malformed staged output records")
        if not artifacts:
            raise ValueError("partition run has no staged output artifacts")
        expected_prefix = f"test_fixture/run_id={self.run_id}/version={self.output_version}/staged/"
        for artifact in artifacts:
            if not isinstance(artifact, Mapping) or artifact.get("readback_verified") is not True:
                raise ValueError("every staged partition must pass upload read-back verification")
            address = ObjectURI.parse(str(artifact.get("uri", "")))
            if address.bucket != self.bucket or not address.key.startswith(expected_prefix):
                raise ValueError("staged output URI escaped its immutable test run/version prefix")
            head = self.client.head_object(Bucket=address.bucket, Key=address.key)
            metadata = {str(k).lower(): str(v) for k, v in head.get("Metadata", {}).items()}
            if (int(head.get("ContentLength", -1)) != int(artifact.get("size_bytes", -2))
                    or metadata.get("sha256") != artifact.get("sha256")
                    or metadata.get("provenance") != "test_fixture"):
                raise ObjectConflictError(f"staged partition object metadata mismatch: {artifact['uri']}")
        body = {
            "status": "complete",
            "provenance": "test_fixture",
            "run_id": self.run_id,
            "job_name": self.job_name,
            "job_version": self.job_version,
            "output_version": self.output_version,
            "input_versions": self.input_versions,
            "input_uris": self.input_uris,
            "runner_manifest": runner_manifest,
        }
        key = f"test_fixture/run_id={self.run_id}/version={self.output_version}/manifest.json"
        uri = f"s3://{self.bucket}/{key}"
        content = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        try:
            self.client.head_object(Bucket=self.bucket, Key=key)
            response = self.client.get_object(Bucket=self.bucket, Key=key)
            try:
                existing = json.loads(response["Body"].read().decode("utf-8"))
            finally:
                response["Body"].close()
            if existing != body:
                raise ObjectConflictError(f"Published partition manifest differs: {uri}")
            return {"status": "already_published_verified", "manifest_uri": uri}
        except ObjectConflictError:
            raise
        except Exception as exc:
            code = getattr(exc, "response", {}).get("Error", {}).get("Code")
            if code not in {"404", "NoSuchKey", "NotFound"}:
                raise
        local = self.publisher._stage_manifest(
            self.state_dir / "_partition_staging" / self.run_id / self.output_version / "manifest.json",
            content,
        )
        record = self.publisher._record(local, key, "metadata")
        copied = self.publisher._copy_retry(record)
        return {"status": "published_verified", "manifest_uri": uri,
                "readback_verified": copied.get("readback_verified", False)}

