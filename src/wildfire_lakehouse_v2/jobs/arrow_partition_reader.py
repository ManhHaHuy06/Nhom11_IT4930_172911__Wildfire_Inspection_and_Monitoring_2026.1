"""Bounded Arrow reader for immutable, complete station-keyed snapshots.

This reader deliberately rejects null station keys: unmatched HMS detections
belong to global detection aggregates and cannot silently disappear into a
station-hash partition. Use a separately designed global job for those rows.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping

from wildfire_lakehouse_v2.jobs.partition_runner import PartitionInput, _stable_partition
from wildfire_lakehouse_v2.storage.uri import ObjectURI


@dataclass(frozen=True)
class ArrowStationPartitionReader:
    input_uris: Mapping[str, str]
    input_versions: Mapping[str, str]
    complete_snapshot_dependencies: frozenset[str]
    partition_count: int
    s3_options: Mapping[str, str]
    batch_size: int = 32768

    def __post_init__(self):
        if not self.input_uris or set(self.input_uris) != set(self.input_versions):
            raise ValueError("reader requires a version for every explicit input URI")
        if set(self.input_uris) != set(self.complete_snapshot_dependencies):
            raise ValueError("each partitioned input must be attested as a complete immutable snapshot")
        if self.partition_count < 1 or self.batch_size < 1:
            raise ValueError("partition_count and batch_size must be positive")
        for uri in self.input_uris.values():
            if uri.startswith("s3://"):
                ObjectURI.parse(uri)

    def read(self, partition_id: int, max_rows: int) -> PartitionInput:
        if max_rows < 1 or not 0 <= partition_id < self.partition_count:
            raise ValueError("valid partition id and positive max_rows are required")
        try:
            import pyarrow as pa
            import pyarrow.dataset as ds
            import pyarrow.fs as fs
        except ImportError as exc:
            raise RuntimeError("bounded S3/local partition reading requires PyArrow") from exc

        frames = {}
        for dependency, uri in sorted(self.input_uris.items()):
            filesystem = None
            source = uri
            if uri.startswith("s3://"):
                address = ObjectURI.parse(uri)
                options = dict(self.s3_options)
                filesystem = fs.S3FileSystem(
                    access_key=options.get("access_key"),
                    secret_key=options.get("secret_key"),
                    endpoint_override=options.get("endpoint_url"),
                    region=options.get("region", "us-east-1"),
                    scheme=options.get("scheme", "http"),
                )
                source = f"{address.bucket}/{address.key}"
            dataset = ds.dataset(source, filesystem=filesystem, format="parquet", partitioning="hive")
            if "station_id" not in dataset.schema.names:
                raise ValueError(f"station-hash reader requires station_id in {dependency}")
            scanner = dataset.scanner(batch_size=min(self.batch_size, max_rows + 1))
            kept = []
            row_count = 0
            for batch in scanner.to_batches():
                key_array = batch.column(batch.schema.get_field_index("station_id"))
                if key_array.null_count:
                    raise ValueError(f"{dependency} contains null station_id; global/unmatched semantics require a separate path")
                values = key_array.to_pylist()
                selected = [
                    _stable_partition(value, self.partition_count) == partition_id
                    for value in values
                ]
                if not any(selected):
                    continue
                filtered = batch.filter(pa.array(selected, type=pa.bool_()))
                row_count += filtered.num_rows
                if row_count > max_rows:
                    raise MemoryError(f"{dependency} partition {partition_id} exceeds configured row bound {max_rows}")
                kept.append(filtered.to_pandas())
            if kept:
                import pandas as pd
                frames[dependency] = pd.concat(kept, ignore_index=True)
            else:
                import pandas as pd
                frames[dependency] = dataset.head(0).to_pandas()
        return PartitionInput(frames=frames, key_complete=True, bounded_read=True)
