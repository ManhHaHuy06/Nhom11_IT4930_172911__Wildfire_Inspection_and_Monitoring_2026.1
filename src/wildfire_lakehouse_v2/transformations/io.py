"""Read-only, batch-oriented Parquet readers for local paths and S3 URIs."""
from __future__ import annotations

from pathlib import Path
from typing import Any, Iterator, Sequence

from wildfire_lakehouse_v2.storage.uri import ObjectURI


def parquet_batches(uri: str, *, batch_size: int = 65536, columns: Sequence[str] | None = None, filters: Any = None, s3_options: dict[str, Any] | None = None) -> Iterator[Any]:
    """Yield Arrow record batches; supports explicit projection and predicate pushdown.

    S3 credentials/endpoint are supplied by caller and never logged or persisted.
    This reader is read-only. S3 support depends on PyArrow's S3 filesystem build.
    """
    try:
        import pyarrow.dataset as ds
        import pyarrow.fs as fs
    except ImportError as exc:
        raise RuntimeError("Parquet batch reading requires PyArrow") from exc
    if uri.startswith("s3://"):
        address=ObjectURI.parse(uri)
        opts=dict(s3_options or {})
        filesystem=fs.S3FileSystem(
            access_key=opts.get("access_key"), secret_key=opts.get("secret_key"),
            endpoint_override=opts.get("endpoint_url"), region=opts.get("region", "us-east-1"),
            scheme=opts.get("scheme", "http"),
        )
        source=f"{address.bucket}/{address.key}"
    else:
        filesystem=None
        source=str(Path(uri).resolve())
    dataset=ds.dataset(source, filesystem=filesystem, format="parquet", partitioning="hive")
    scanner=dataset.scanner(columns=list(columns) if columns else None, filter=filters, batch_size=batch_size)
    yield from scanner.to_batches()

