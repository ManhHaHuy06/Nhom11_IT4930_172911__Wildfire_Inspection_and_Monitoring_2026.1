import unittest
from io import BytesIO

from wildfire_lakehouse_v2.storage.client import S3ObjectStore, S3Settings
from wildfire_lakehouse_v2.storage.uri import ObjectURI


class FakePaginator:
    def paginate(self, **kwargs):
        self.kwargs = kwargs
        yield {"Contents": [{"Key": "a.parquet", "Size": 5}]}
        yield {"Contents": [{"Key": "b.parquet", "Size": 8}]}


class FakeS3Client:
    def __init__(self):
        self.body = BytesIO(b"small-object")
        self.calls = []
        self.paginator = FakePaginator()

    def head_object(self, **kwargs):
        self.calls.append(("head", kwargs))
        return {"ContentLength": 12}

    def get_object(self, **kwargs):
        self.calls.append(("get", kwargs))
        return {"Body": self.body}

    def get_paginator(self, operation):
        self.calls.append(("paginator", operation))
        return self.paginator


class ObjectURITests(unittest.TestCase):
    def test_parses_bucket_and_partitioned_key(self):
        uri = ObjectURI.parse("s3://wildfire-bronze/source/year=2025/part-000.parquet")
        self.assertEqual(uri.bucket, "wildfire-bronze")
        self.assertEqual(uri.key, "source/year=2025/part-000.parquet")
        self.assertEqual(str(uri), "s3://wildfire-bronze/source/year=2025/part-000.parquet")

    def test_rejects_missing_key(self):
        with self.assertRaises(ValueError):
            ObjectURI.parse("s3://wildfire-bronze/")

    def test_rejects_path_traversal(self):
        with self.assertRaises(ValueError):
            ObjectURI.parse("s3://wildfire-bronze/a/../secret")

    def test_rejects_non_s3_scheme(self):
        with self.assertRaises(ValueError):
            ObjectURI.parse("https://wildfire-bronze/object")


class S3ObjectStoreTests(unittest.TestCase):
    def setUp(self):
        self.client = FakeS3Client()
        self.store = S3ObjectStore(
            S3Settings("http://localhost:9000", "fixture", "fixture-secret"),
            client=self.client,
        )

    def test_head_uses_parsed_bucket_and_key(self):
        self.assertEqual(self.store.head("s3://wildfire-bronze/a.parquet"), {"ContentLength": 12})
        self.assertEqual(self.client.calls[-1], ("head", {"Bucket": "wildfire-bronze", "Key": "a.parquet"}))

    def test_read_streams_chunks_and_closes_body(self):
        chunks = list(self.store.read("s3://wildfire-bronze/a.parquet"))
        self.assertEqual(b"".join(chunks), b"small-object")
        self.assertTrue(self.client.body.closed)

    def test_list_yields_pages_without_aggregation(self):
        objects = list(self.store.list("wildfire-bronze", prefix="year=2025/"))
        self.assertEqual([item["Key"] for item in objects], ["a.parquet", "b.parquet"])
        self.assertEqual(self.client.paginator.kwargs, {"Bucket": "wildfire-bronze", "Prefix": "year=2025/"})


if __name__ == "__main__":
    unittest.main()
