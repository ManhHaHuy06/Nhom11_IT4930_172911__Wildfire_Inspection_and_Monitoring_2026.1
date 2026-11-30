import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from contextlib import redirect_stdout
from io import StringIO
from argparse import Namespace

from wildfire_lakehouse_v2.bootstrap.config import ImportRoot, object_key
from wildfire_lakehouse_v2.bootstrap.copier import ObjectConflictError, S3BootstrapCopier
from wildfire_lakehouse_v2.bootstrap.inventory import iter_inventory
from wildfire_lakehouse_v2.bootstrap.cli import run as run_bootstrap


class FakeNotFound(Exception):
    response = {"Error": {"Code": "404"}}


class FakePaginator:
    def __init__(self, client):
        self.client = client

    def paginate(self, **kwargs):
        upload = self.client.uploads.get(kwargs["UploadId"])
        if upload is None:
            raise FakeNotFound()
        yield {"Parts": [{"PartNumber": n, "ETag": etag} for n, etag in upload["parts"].items()]}


class FakeS3:
    def __init__(self):
        self.objects = {}
        self.uploads = {}
        self.next_upload = 0
        self.fail_part_number = None

    def head_object(self, Bucket, Key):
        item = self.objects.get((Bucket, Key))
        if item is None:
            raise FakeNotFound()
        return {"ContentLength": len(item["body"]), "Metadata": item["metadata"]}

    def get_object(self, Bucket, Key):
        from io import BytesIO
        return {"Body": BytesIO(self.objects[(Bucket, Key)]["body"])}

    def put_object(self, Bucket, Key, Body, ContentLength, Metadata, IfNoneMatch=None):
        if IfNoneMatch != "*":
            raise AssertionError("single-part writes must be create-only")
        if (Bucket, Key) in self.objects:
            raise FakeNotFound()
        self.objects[(Bucket, Key)] = {"body": Body.read(), "metadata": Metadata}

    def create_multipart_upload(self, Bucket, Key, Metadata):
        self.next_upload += 1
        upload_id = str(self.next_upload)
        self.uploads[upload_id] = {"bucket": Bucket, "key": Key, "metadata": Metadata, "parts": {}}
        return {"UploadId": upload_id}

    def get_paginator(self, operation):
        self.assert_operation = operation
        return FakePaginator(self)

    def upload_part(self, Bucket, Key, UploadId, PartNumber, Body):
        upload = self.uploads[UploadId]
        if self.fail_part_number == PartNumber:
            self.fail_part_number = None
            raise OSError("simulated interruption")
        etag = hashlib.md5(Body).hexdigest()
        upload["parts"][PartNumber] = etag
        upload.setdefault("bytes", {})[PartNumber] = Body
        return {"ETag": etag}

    def complete_multipart_upload(self, Bucket, Key, UploadId, MultipartUpload, IfNoneMatch=None):
        if IfNoneMatch != "*":
            raise AssertionError("multipart completion must be create-only")
        if (Bucket, Key) in self.objects:
            raise FakeNotFound()
        upload = self.uploads.pop(UploadId)
        body = b"".join(upload["bytes"][part["PartNumber"]] for part in MultipartUpload["Parts"])
        self.objects[(Bucket, Key)] = {"body": body, "metadata": upload["metadata"]}

    def abort_multipart_upload(self, Bucket, Key, UploadId):
        self.uploads.pop(UploadId, None)


class BootstrapTests(unittest.TestCase):
    def test_inventory_hashes_files_and_skips_dotenv(self):
        with tempfile.TemporaryDirectory() as tmp:
            root_path = Path(tmp) / "source"
            root_path.mkdir()
            (root_path / "part.txt").write_bytes(b"fixture")
            (root_path / ".env").write_text("NEVER-INVENTORY", encoding="utf-8")
            root = ImportRoot("bronze", root_path, "wildfire-bronze", "gridmet")
            items = list(iter_inventory([root], "test01"))
            self.assertEqual(len(items), 1)
            self.assertEqual(items[0].sha256, hashlib.sha256(b"fixture").hexdigest())
            self.assertEqual(items[0].object_key, "legacy_import/import_id=test01/gridmet/part.txt")

    def test_key_namespaces_are_explicit(self):
        root = ImportRoot("gold", Path("."), "wildfire-test-gold")
        self.assertEqual(object_key(root, "x.parquet", "run-1", "test_fixture"), "test_fixture/run_id=run-1/x.parquet")

    def test_dry_run_does_not_write_object(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "x.bin"
            path.write_bytes(b"small")
            root = ImportRoot("gold", path.parent, "wildfire-test-gold")
            item = next(iter(iter_inventory([root], "try", "test_fixture")))
            client = FakeS3()
            copier = S3BootstrapCopier(client, Path(tmp) / "state")
            result = copier.copy(item, provenance="test_fixture", execute=False)
            self.assertEqual(result["status"], "dry_run")
            self.assertEqual(client.objects, {})

    def test_copy_and_readback_verification(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "x.bin"
            path.write_bytes(b"small")
            root = ImportRoot("gold", path.parent, "wildfire-test-gold")
            item = next(iter_inventory([root], "try", "test_fixture"))
            client = FakeS3()
            copier = S3BootstrapCopier(client, Path(tmp) / "state")
            result = copier.copy(item, provenance="test_fixture", execute=True)
            self.assertEqual(result["status"], "copied_verified")
            self.assertEqual(client.objects[(item.bucket, item.object_key)]["body"], b"small")

    def test_existing_mismatch_is_never_overwritten(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "x.bin"
            path.write_bytes(b"small")
            root = ImportRoot("gold", path.parent, "wildfire-test-gold")
            item = next(iter_inventory([root], "try", "test_fixture"))
            client = FakeS3()
            client.objects[(item.bucket, item.object_key)] = {"body": b"other", "metadata": {"sha256": "wrong"}}
            copier = S3BootstrapCopier(client, Path(tmp) / "state")
            with self.assertRaises(ObjectConflictError):
                copier.copy(item, provenance="test_fixture", execute=True)
            self.assertEqual(client.objects[(item.bucket, item.object_key)]["body"], b"other")

    def test_multipart_resumes_from_saved_server_parts(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "large.bin"
            part_size = 5 * 1024 * 1024
            path.write_bytes(b"a" * (part_size + 23))
            root = ImportRoot("gold", path.parent, "wildfire-test-gold")
            item = next(iter_inventory([root], "resume1", "test_fixture"))
            client = FakeS3()
            client.fail_part_number = 2
            state_dir = Path(tmp) / "state"
            copier = S3BootstrapCopier(client, state_dir, multipart_threshold=1, part_size=part_size)
            with self.assertRaises(OSError):
                copier.copy(item, provenance="test_fixture", execute=True, readback=False)
            upload = next(iter(client.uploads.values()))
            self.assertIn(1, upload["parts"])
            result = copier.copy(item, provenance="test_fixture", execute=True)
            self.assertEqual(result["status"], "copied_verified")
            self.assertEqual(client.objects[(item.bucket, item.object_key)]["body"], path.read_bytes())

    def test_cli_dry_run_needs_no_credentials_and_writes_no_manifest(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "source"
            source.mkdir()
            (source / "fixture.txt").write_text("hello", encoding="utf-8")
            mapping = Path(tmp) / "mapping.json"
            mapping.write_text(json.dumps({"roots": [{"layer": "gold", "source_root": str(source), "bucket": "wildfire-test-gold"}]}), encoding="utf-8")
            v2_root = Path(__file__).resolve().parents[1]
            output_root = v2_root / "outputs"
            output_preexisted = output_root.exists()
            args = Namespace(
                mapping=mapping,
                run_id="fixture-run",
                provenance="test_fixture",
                manifest=None,
                state_dir=None,
                metadata_bucket=None,
                part_size_mib=16,
                execute=False,
                no_readback=False,
                resume=False,
            )
            captured = StringIO()
            with redirect_stdout(captured):
                result = run_bootstrap(args)
            self.assertEqual(result, 0)
            self.assertIn("DRY_RUN s3://wildfire-test-gold/test_fixture/run_id=fixture-run/fixture.txt", captured.getvalue())
            self.assertEqual(output_root.exists(), output_preexisted)


if __name__ == "__main__":
    unittest.main()
