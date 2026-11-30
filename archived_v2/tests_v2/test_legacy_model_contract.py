import json
import tempfile
import unittest
from pathlib import Path

from wildfire_lakehouse_v2.ml.legacy_model import load_ordered_feature_schema


class LegacyModelContractTests(unittest.TestCase):
    def test_loads_ordered_207_feature_schema(self):
        features = [f"feature_{index:03d}" for index in range(207)]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "features.json"
            path.write_text(json.dumps(features), encoding="utf-8")
            self.assertEqual(load_ordered_feature_schema(path), features)

    def test_rejects_target_in_feature_schema(self):
        features = [f"feature_{index:03d}" for index in range(206)] + ["y_fire_next_7d"]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "features.json"
            path.write_text(json.dumps(features), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "forbidden"):
                load_ordered_feature_schema(path)


if __name__ == "__main__":
    unittest.main()
