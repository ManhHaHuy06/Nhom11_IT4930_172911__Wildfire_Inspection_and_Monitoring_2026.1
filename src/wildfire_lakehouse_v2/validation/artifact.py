"""Metadata/signature-level Bronze artifact checks, not business-rule cleaning."""

from __future__ import annotations

import csv
import hashlib
import json
import zipfile
from dataclasses import dataclass
from pathlib import Path
from wildfire_lakehouse_v2.contracts.schema import TableContract, SchemaDifference


@dataclass(frozen=True, slots=True)
class ArtifactValidation:
    path: str
    format: str
    method: str
    size_bytes: int
    valid: bool
    row_count: int | None = None
    columns: tuple[tuple[str, str], ...] = ()
    sha256: str | None = None
    errors: tuple[str, ...] = ()


def _hash(path: Path, chunk_size: int = 8 * 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(chunk_size), b""):
            digest.update(chunk)
    return digest.hexdigest()


def validate_artifact(
    path: Path,
    file_format: str,
    *,
    contract: TableContract | None = None,
    compute_sha256: bool = False,
    max_json_bytes: int = 128 * 1024 * 1024,
) -> ArtifactValidation:
    """Validate file/container structure and optional explicit columns.

    Methods are intentionally metadata-only or header-only except ZIP CRC and
    bounded JSON parsing. No domain schema is inferred.
    """
    path = Path(path)
    if not path.is_file() or path.is_symlink():
        return ArtifactValidation(str(path), file_format, "metadata_only", 0, False, errors=("missing_or_not_regular_file",))
    size = path.stat().st_size
    errors: list[str] = []
    row_count: int | None = None
    columns: tuple[tuple[str, str], ...] = ()
    method = "signature_only"
    try:
        if size == 0:
            errors.append("empty_file")
        elif file_format == "zip":
            method = "full_archive_crc_scan"
            if not zipfile.is_zipfile(path):
                errors.append("invalid_zip_container")
            else:
                with zipfile.ZipFile(path) as archive:
                    member = archive.testzip()
                    if member:
                        errors.append(f"zip_crc_error:{member}")
        elif file_format == "netcdf":
            method = "signature_only"
            with path.open("rb") as stream:
                signature = stream.read(8)
            if not (signature.startswith(b"CDF") or signature == b"\x89HDF\r\n\x1a\n"):
                errors.append("unrecognized_netcdf_signature")
        elif file_format == "csv":
            method = "header_only"
            with path.open("r", encoding="utf-8-sig", newline="") as stream:
                header = next(csv.reader(stream), [])
            if not header or any(not name for name in header):
                errors.append("missing_or_empty_csv_header")
            columns = tuple((name, "unknown_header_only") for name in header)
            if contract is not None:
                expected_names = {field.name for field in contract.fields}
                actual_names = set(header)
                errors.extend(f"schema:missing_column:{name}" for name in expected_names - actual_names)
                errors.extend(f"schema:unexpected_column:{name}" for name in actual_names - expected_names)
        elif file_format == "json":
            method = "bounded_json_parse"
            if size > max_json_bytes:
                errors.append(f"json_size_over_limit:{max_json_bytes}")
            else:
                with path.open("r", encoding="utf-8") as stream:
                    json.load(stream)
        elif file_format == "parquet":
            method = "parquet_footer_metadata_only"
            import pyarrow.parquet as pq

            parquet_file = pq.ParquetFile(path)
            row_count = parquet_file.metadata.num_rows
            schema = parquet_file.schema_arrow
            columns = tuple((field.name, str(field.type)) for field in schema)
            if contract is not None:
                actual = dict(columns)
                differences = []
                expected = {field.name: field.data_type for field in contract.fields}
                for name in expected.keys() - actual.keys():
                    differences.append(SchemaDifference("missing_column", name, expected[name], None))
                for name in actual.keys() - expected.keys():
                    differences.append(SchemaDifference("unexpected_column", name, None, actual[name]))
                for name in expected.keys() & actual.keys():
                    if expected[name].casefold() != actual[name].casefold():
                        differences.append(SchemaDifference("type_mismatch", name, expected[name], actual[name]))
                errors.extend(f"schema:{difference.category}:{difference.field}" for difference in differences)
        elif file_format == "geotiff":
            method = "raster_metadata_only"
            import rasterio

            with rasterio.open(path) as raster:
                if raster.width <= 0 or raster.height <= 0 or raster.count <= 0:
                    errors.append("invalid_raster_dimensions")
        elif file_format == "opaque":
            method = "size_only"
        else:
            errors.append(f"unsupported_format:{file_format}")
    except Exception as exc:
        # Avoid serializing exception text, which may include URLs or configuration details.
        errors.append(f"read_error:{type(exc).__name__}")
    sha = _hash(path) if compute_sha256 and not errors else None
    return ArtifactValidation(str(path), file_format, method, size, not errors, row_count, columns, sha, tuple(errors))
