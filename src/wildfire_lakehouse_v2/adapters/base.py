"""Transport contracts with network access disabled unless explicitly enabled."""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Mapping


@dataclass(frozen=True, slots=True)
class HttpArtifactRequest:
    source: str
    method: str
    url: str
    relative_destination: str
    expected_format: str
    params: Mapping[str, str] | None = field(default=None, repr=False)

    def resolved_url(self) -> str:
        if not self.params:
            return self.url
        return f"{self.url}?{urllib.parse.urlencode(self.params)}"


class NetworkDisabledError(RuntimeError):
    pass


class HttpArtifactFetcher:
    """Stream artifacts to a caller-owned V2 path; never overwrite an existing file."""

    @staticmethod
    def request_json(request: HttpArtifactRequest, *, allow_network: bool = False, timeout_seconds: int = 120, max_bytes: int = 128 * 1024 * 1024):
        if not allow_network:
            raise NetworkDisabledError("Network request is disabled; enable it only in an approved ingestion run")
        if urllib.parse.urlsplit(request.url).scheme != "https":
            raise ValueError("Source adapters require HTTPS URLs")
        req = urllib.request.Request(request.resolved_url(), method=request.method.upper(), headers={"User-Agent": "WildfireLakehouseV2/0.1"})
        try:
            with urllib.request.urlopen(req, timeout=timeout_seconds) as response:
                payload = response.read(max_bytes + 1)
        except urllib.error.HTTPError as exc:
            raise RuntimeError(f"Source returned HTTP {exc.code}") from None
        if len(payload) > max_bytes:
            raise ValueError("JSON response exceeded configured size cap")
        return json.loads(payload)

    def fetch(
        self,
        request: HttpArtifactRequest,
        output_root: Path,
        *,
        allow_network: bool = False,
        timeout_seconds: int = 120,
        attempts: int = 4,
        max_json_bytes: int = 128 * 1024 * 1024,
    ) -> Path:
        if not allow_network:
            raise NetworkDisabledError("Network fetch is disabled; pass allow_network=True only in an approved ingestion run")
        if urllib.parse.urlsplit(request.url).scheme != "https":
            raise ValueError("Source adapters require HTTPS URLs")
        rel = Path(request.relative_destination)
        if rel.is_absolute() or any(part in ("..", ".") for part in rel.parts):
            raise ValueError("relative_destination must remain under the explicit output root")
        root = output_root.resolve()
        destination = (root / rel).resolve()
        if root != destination and root not in destination.parents:
            raise ValueError("destination escapes output root")
        if destination.exists() or destination.is_symlink():
            raise FileExistsError(f"Refusing to overwrite existing output: {destination}")
        destination.parent.mkdir(parents=True, exist_ok=True)
        partial = destination.with_name(destination.name + ".part")
        if partial.exists():
            raise FileExistsError(f"Partial output already exists; inspect/remove only after recovery review: {partial}")

        url = request.resolved_url()
        error: Exception | None = None
        for attempt in range(1, attempts + 1):
            try:
                req = urllib.request.Request(url, method=request.method.upper(), headers={"User-Agent": "WildfireLakehouseV2/0.1"})
                with urllib.request.urlopen(req, timeout=timeout_seconds) as response, partial.open("xb") as stream:
                    total = 0
                    while True:
                        chunk = response.read(8 * 1024 * 1024)
                        if not chunk:
                            break
                        total += len(chunk)
                        if request.expected_format == "json" and total > max_json_bytes:
                            raise ValueError("JSON response exceeded configured size cap")
                        stream.write(chunk)
                    stream.flush()
                if total == 0:
                    raise IOError("Source returned an empty response")
                self._validate_file(partial, request.expected_format)
                partial.replace(destination)
                return destination
            except urllib.error.HTTPError as exc:
                error = exc
                partial.unlink(missing_ok=True)
                if exc.code not in {429, 500, 502, 503, 504} or attempt == attempts:
                    raise
            except Exception as exc:
                error = exc
                partial.unlink(missing_ok=True)
                if attempt == attempts:
                    raise
            time.sleep(min(2 ** (attempt - 1), 15))
        raise RuntimeError(f"Source fetch failed after retries ({type(error).__name__})")

    @staticmethod
    def _validate_file(path: Path, expected_format: str) -> None:
        if expected_format == "zip":
            if not zipfile.is_zipfile(path):
                raise ValueError("Downloaded artifact is not a valid ZIP")
            with zipfile.ZipFile(path) as archive:
                bad_member = archive.testzip()
                if bad_member:
                    raise ValueError(f"ZIP CRC validation failed at member {bad_member}")
        elif expected_format == "netcdf":
            with path.open("rb") as stream:
                signature = stream.read(8)
            if not (signature.startswith(b"CDF") or signature == b"\x89HDF\r\n\x1a\n"):
                raise ValueError("Downloaded artifact does not have a recognized NetCDF classic/HDF5 signature")
        elif expected_format == "json":
            with path.open("rb") as stream:
                json.load(stream)
        elif expected_format != "opaque":
            raise ValueError(f"Unsupported format validator: {expected_format}")
