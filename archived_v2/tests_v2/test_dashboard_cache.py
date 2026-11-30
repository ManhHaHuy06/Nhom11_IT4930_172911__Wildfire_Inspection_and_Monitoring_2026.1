from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from wildfire_lakehouse_v2.dashboard_cache import dashboard_object_contract, prepare_dashboard_cache


class _FakeS3:
    def __init__(self, payload: bytes):
        self.payload = payload
        self.downloads = 0

    def download_fileobj(self, bucket, key, output):
        self.downloads += 1
        self.assert_target = (bucket, key)
        output.write(self.payload)


class DashboardCacheTests(unittest.TestCase):
    def test_contract_covers_dashboard_tables_and_excludes_ml_feature_matrix(self):
        contract = dashboard_object_contract()
        sources = [source for source, _ in contract]
        self.assertEqual(len(sources), 14)
        self.assertTrue(any(source.endswith("gold_fire_hotspots.parquet") for source in sources))
        self.assertFalse(any("gold_ml_station_day_features" in source for source in sources))
        self.assertTrue(all(path.startswith("data/") and ".." not in path.split("/") for _, path in contract))

    def test_copy_is_checksum_verified_and_reuses_existing_cache_file(self):
        payload = b"dashboard fixture object"
        entry = {
            "event": "object", "status": "copied_verified", "layer": "gold",
            "relative_path": "serving_v2/gold_system_overview.parquet",
            "bucket": "wildfire-gold",
            "object_key": "legacy_import/import_id=audit-initial/gold/serving_v2/gold_system_overview.parquet",
            "size_bytes": len(payload), "sha256": hashlib.sha256(payload).hexdigest(),
            "source_path": "legacy/gold_system_overview.parquet",
        }
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            manifest = root / "manifest.jsonl"
            manifest.write_text(json.dumps(entry) + "\n", encoding="utf-8")
            client = _FakeS3(payload)
            with patch("boto3.client", return_value=client):
                cache = prepare_dashboard_cache(
                    cache_root=root / "cache", manifest_path=manifest,
                    required=(("gold/serving_v2/gold_system_overview.parquet", "data/gold/table.parquet"),),
                )
                target = cache / "data/gold/table.parquet"
                self.assertEqual(target.read_bytes(), payload)
                prepare_dashboard_cache(
                    cache_root=root / "cache", manifest_path=manifest,
                    required=(("gold/serving_v2/gold_system_overview.parquet", "data/gold/table.parquet"),),
                )
            self.assertEqual(client.downloads, 1)

    def test_checksum_conflict_fails_closed_without_overwrite(self):
        payload = b"expected"
        entry = {
            "event": "object", "status": "copied_verified", "layer": "gold",
            "relative_path": "serving_v2/table.parquet", "bucket": "wildfire-gold",
            "object_key": "legacy_import/import_id=x/gold/serving_v2/table.parquet",
            "size_bytes": len(payload), "sha256": hashlib.sha256(payload).hexdigest(),
            "source_path": "legacy/table.parquet",
        }
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            manifest = root / "manifest.jsonl"
            manifest.write_text(json.dumps(entry) + "\n", encoding="utf-8")
            target = root / "cache/data/gold/table.parquet"
            target.parent.mkdir(parents=True)
            target.write_bytes(b"bad-data")
            with patch("boto3.client", return_value=_FakeS3(payload)):
                with self.assertRaisesRegex(RuntimeError, "checksum mismatch"):
                    prepare_dashboard_cache(
                        cache_root=root / "cache", manifest_path=manifest,
                        required=(("gold/serving_v2/table.parquet", "data/gold/table.parquet"),),
                    )
            self.assertEqual(target.read_bytes(), b"bad-data")


if __name__ == "__main__":
    unittest.main()
