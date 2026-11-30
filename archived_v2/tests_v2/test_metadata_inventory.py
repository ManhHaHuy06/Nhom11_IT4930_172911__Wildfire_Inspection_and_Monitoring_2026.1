import tempfile
import unittest
from pathlib import Path

from wildfire_lakehouse_v2.bootstrap.config import ImportRoot
from wildfire_lakehouse_v2.bootstrap.metadata_inventory import build_metadata_inventory


class MetadataInventoryTests(unittest.TestCase):
    def test_inventory_is_metadata_only_and_excludes_secret_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "part-000.parquet").write_bytes(b"fixture payload")
            (root / ".env").write_text("not a data artifact", encoding="utf-8")
            (root / "credentials.json").write_text("not a data artifact", encoding="utf-8")
            inventory = build_metadata_inventory(
                [ImportRoot("gold", root, "wildfire-gold", "gold")],
                run_id="inventory-fixture",
            )

        self.assertFalse(inventory["content_read"])
        self.assertFalse(inventory["checksums_computed"])
        self.assertEqual(inventory["total_file_count"], 1)
        self.assertEqual(inventory["total_bytes"], len(b"fixture payload"))
        row = inventory["files"][0]
        self.assertEqual(row["object_uri"], "s3://wildfire-gold/legacy_import/import_id=inventory-fixture/gold/part-000.parquet")
        self.assertEqual(row["checksum_status"], "NOT_COMPUTED_METADATA_ONLY")
        self.assertEqual(row["migration_status"], "PENDING")


if __name__ == "__main__":
    unittest.main()
