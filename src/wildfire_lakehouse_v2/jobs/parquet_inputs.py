"""Small-snapshot Parquet readers with row and uncompressed-byte guards."""
from __future__ import annotations

import os
from typing import Mapping

from wildfire_lakehouse_v2.storage.uri import ObjectURI


def read_bounded_fixture_parquet(uri: str, *, max_rows: int, max_uncompressed_bytes: int) :
    if max_rows < 1 or max_uncompressed_bytes < 1:
        raise ValueError("positive Parquet row and uncompressed-byte bounds are required")
    try:
        import pyarrow.parquet as pq
        import pyarrow.fs as fs
    except ImportError as exc:
        raise RuntimeError("Parquet job requires PyArrow") from exc
    filesystem = None
    path = uri
    if uri.startswith("s3://"):
        address = ObjectURI.parse(uri)
        if not address.bucket.startswith("wildfire-test-") or not address.key.startswith("test_fixture/"):
            raise ValueError("fixture Parquet input must use a wildfire-test-* bucket and test_fixture/ prefix")
        endpoint = os.environ.get("V2_MINIO_ENDPOINT")
        filesystem = fs.S3FileSystem(
            access_key=os.environ.get("V2_MINIO_RUNTIME_ACCESS_KEY"),
            secret_key=os.environ.get("V2_MINIO_RUNTIME_SECRET_KEY"),
            endpoint_override=endpoint,
            region=os.environ.get("V2_MINIO_REGION", "us-east-1"),
            scheme="https" if str(endpoint or "").startswith("https://") else "http",
        )
        path = f"{address.bucket}/{address.key}"
    parquet = pq.ParquetFile(path, filesystem=filesystem)
    metadata = parquet.metadata
    if metadata.num_rows > max_rows:
        raise MemoryError(f"fixture Parquet input has {metadata.num_rows} rows; configured limit is {max_rows}")
    uncompressed = sum(
        metadata.row_group(group).column(column).total_uncompressed_size
        for group in range(metadata.num_row_groups)
        for column in range(metadata.row_group(group).num_columns)
    )
    if uncompressed > max_uncompressed_bytes:
        raise MemoryError(f"fixture Parquet input uncompressed bytes {uncompressed} exceed bound {max_uncompressed_bytes}")
    return parquet.read().to_pandas()


def read_fixture_relations(conf: Mapping, *, required: set[str], optional: set[str] = frozenset()):
    uris = dict(conf.get("input_uris", {}))
    versions = dict(conf.get("input_versions", {}))
    if not required.issubset(uris) or set(uris) - required - optional:
        raise ValueError(f"Gold job requires input relations in {sorted(required)} with optional {sorted(optional)}")
    if set(versions) != set(uris):
        raise ValueError("every Gold input URI requires an explicit snapshot version")
    row_bound = int(conf.get("max_input_rows", 100_000))
    byte_bound = int(conf.get("max_uncompressed_bytes", 256 * 1024 * 1024))
    relations = {name: read_bounded_fixture_parquet(uri, max_rows=row_bound, max_uncompressed_bytes=byte_bound)
                 for name, uri in sorted(uris.items())}
    return relations, versions, uris
