"""Source request planners based on the current local crawler endpoints.

These planners do not call a source. Network execution remains opt-in through
HttpArtifactFetcher.fetch(..., allow_network=True).
"""

from __future__ import annotations

import re
import time
from dataclasses import dataclass
from typing import Iterable, Iterator
from urllib.parse import urljoin, urlsplit

from wildfire_lakehouse_v2.adapters.base import HttpArtifactFetcher, HttpArtifactRequest

_SAFE_NAME = re.compile(r"^[A-Za-z0-9_-]+$")


@dataclass(frozen=True, slots=True)
class GridMETAdapter:
    base_url: str = "https://www.northwestknowledge.net/metdata/data"

    def plan(self, years: Iterable[int], variables: Iterable[str]) -> Iterator[HttpArtifactRequest]:
        for year in years:
            if not 1900 <= int(year) <= 2200:
                raise ValueError(f"Invalid GridMET year: {year}")
            for variable in variables:
                if not _SAFE_NAME.fullmatch(variable):
                    raise ValueError(f"Invalid GridMET variable token: {variable}")
                yield HttpArtifactRequest(
                    source="gridmet",
                    method="GET",
                    url=f"{self.base_url.rstrip('/')}/{variable}_{int(year)}.nc",
                    relative_destination=f"gridmet/{variable}_{int(year)}.nc",
                    expected_format="netcdf",
                )


@dataclass(frozen=True, slots=True)
class NOAAHMSAdapter:
    base_url: str = "https://satepsanone.nesdis.noaa.gov/pub/FIRE/web/HMS/Fire_Points/Shapefile/Annual_Bundles"

    def plan(self, years: Iterable[int]) -> Iterator[HttpArtifactRequest]:
        for year in years:
            if not 1900 <= int(year) <= 2200:
                raise ValueError(f"Invalid HMS year: {year}")
            yield HttpArtifactRequest(
                source="noaa_hms",
                method="GET",
                url=f"{self.base_url.rstrip('/')}/hms_fire{int(year)}.zip",
                relative_destination=f"noaa_hms/hms_fire{int(year)}.zip",
                expected_format="zip",
            )


@dataclass(frozen=True, slots=True)
class LANDFIREAdapter:
    api_base: str = "https://lfps.usgs.gov/api"

    def submission(self, layer: str, bounds: tuple[float, float, float, float], email: str) -> HttpArtifactRequest:
        if not layer or not email:
            raise ValueError("LANDFIRE layer and contact email must be supplied by the approved runtime configuration")
        west, south, east, north = bounds
        if not (west < east and south < north):
            raise ValueError("LANDFIRE AOI bounds must be west<south/east<north")
        aoi = f"{west:.7f} {south:.7f} {east:.7f} {north:.7f}"
        return HttpArtifactRequest(
            source="landfire",
            method="GET",
            url=f"{self.api_base.rstrip('/')}/job/submit",
            relative_destination="landfire/job_submission.json",
            expected_format="json",
            params={"Email": email, "Layer_List": layer, "Area_of_Interest": aoi},
        )

    def submit_job(self, layer: str, bounds: tuple[float, float, float, float], email: str, *, allow_network: bool = False, fetcher: HttpArtifactFetcher | None = None) -> str:
        payload = (fetcher or HttpArtifactFetcher()).request_json(self.submission(layer, bounds, email), allow_network=allow_network)
        job_id = payload.get("jobId") or payload.get("JobId") or payload.get("jobID")
        if not job_id or payload.get("success") is False:
            raise RuntimeError("LANDFIRE job submission did not return a successful job identifier")
        return str(job_id)

    def wait_for_job(self, job_id: str, *, allow_network: bool = False, max_wait_seconds: int = 4 * 60 * 60, poll_seconds: int = 20, fetcher: HttpArtifactFetcher | None = None) -> tuple[str, dict]:
        if not allow_network:
            raise RuntimeError("LANDFIRE polling is disabled unless an approved ingestion run enables network access")
        if max_wait_seconds <= 0 or poll_seconds <= 0:
            raise ValueError("max_wait_seconds and poll_seconds must be positive")
        client = fetcher or HttpArtifactFetcher()
        deadline = time.monotonic() + max_wait_seconds
        while time.monotonic() < deadline:
            request = HttpArtifactRequest("landfire", "GET", f"{self.api_base.rstrip('/')}/job/status", "landfire/status.json", "json", {"JobId": job_id})
            payload = client.request_json(request, allow_network=True)
            statuses = [str(value).lower() for node in _walk_dicts(payload) for key, value in node.items() if "status" in str(key).lower()]
            status = statuses[0] if statuses else str(payload.get("status", "unknown")).lower()
            if any(term in status for term in ("failed", "failure", "error", "cancel")):
                raise RuntimeError("LANDFIRE asynchronous job reported a failed status")
            if any(term in status for term in ("succeed", "complete", "finished", "success")):
                url = _find_download_url(payload, self.api_base)
                if not url:
                    raise RuntimeError("LANDFIRE job completed without a download URL")
                if urlsplit(url).scheme != "https":
                    raise ValueError("LANDFIRE result URL must use HTTPS")
                return url, payload
            time.sleep(min(poll_seconds, max(0, deadline - time.monotonic())))
        raise TimeoutError("LANDFIRE asynchronous job exceeded the configured wait limit")

    def download_result(self, url: str, destination_root: str, relative_path: str, *, allow_network: bool = False, fetcher: HttpArtifactFetcher | None = None):
        if urlsplit(url).scheme != "https":
            raise ValueError("LANDFIRE result URL must use HTTPS")
        request = HttpArtifactRequest("landfire", "GET", url, relative_path, "zip")
        return (fetcher or HttpArtifactFetcher()).fetch(request, destination_root, allow_network=allow_network, timeout_seconds=600)


@dataclass(frozen=True, slots=True)
class USFSGeographyAdapter:
    official_zip_url: str = "https://data.fs.usda.gov/geodata/edw/edw_resources/shp/BdyAdm_LSRS_AdministrativeForest.zip"

    def plan_official_archive(self) -> HttpArtifactRequest:
        return HttpArtifactRequest("usfs", "GET", self.official_zip_url, "geography/usfs_administrative_forest.zip", "zip")


@dataclass(frozen=True, slots=True)
class GACCGeographyAdapter:
    layer_url: str = "https://services3.arcgis.com/T4QMspbfLg3qTGWY/ArcGIS/rest/services/DMP_NationalGACCBoundaries_Public/FeatureServer/0"

    def ids_request(self) -> HttpArtifactRequest:
        return HttpArtifactRequest(
            source="gacc",
            method="GET",
            url=f"{self.layer_url.rstrip('/')}/query",
            relative_destination="geography/gacc_object_ids.json",
            expected_format="json",
            params={"where": "1=1", "returnIdsOnly": "true", "f": "json"},
        )

    def fetch_features(self, *, allow_network: bool = False, batch_size: int = 50, fetcher: HttpArtifactFetcher | None = None) -> dict:
        """Fetch ArcGIS metadata/IDs/features and return source GeoJSON features.

        This reproduces the current crawler's object-ID batching and one-level
        split fallback. It does not repair geometries, reproject, or write files.
        """
        if not allow_network:
            raise RuntimeError("GACC network access is disabled unless explicitly approved")
        client = fetcher or HttpArtifactFetcher()
        metadata = client.request_json(HttpArtifactRequest("gacc", "GET", self.layer_url, "geography/gacc_metadata.json", "json", {"f": "json"}), allow_network=True)
        oid = metadata.get("objectIdField") or metadata.get("objectIdFieldName")
        if not oid:
            oid = next((field.get("name") for field in metadata.get("fields", []) if field.get("type") == "esriFieldTypeOID"), None)
        if not oid:
            raise RuntimeError("ArcGIS metadata did not identify the ObjectID field")
        ids_payload = client.request_json(self.ids_request(), allow_network=True)
        ids = sorted(set(int(value) for value in (ids_payload.get("objectIds") or [])))
        if not ids:
            raise RuntimeError("ArcGIS layer returned no ObjectIDs")
        collected: dict[str, dict] = {}
        failed_ids: list[int] = []

        def accept(payload: dict) -> None:
            for feature in payload.get("features", []):
                props = feature.get("properties", {})
                key = props.get(oid) or props.get(oid.upper()) or props.get(oid.lower())
                if key is None:
                    key = len(collected)
                collected[str(key)] = feature

        for request in self.feature_batches(oid, ids, batch_size):
            try:
                accept(client.request_json(request, allow_network=True))
            except Exception:
                selected = [int(item) for item in request.params["objectIds"].split(",")]
                mid = len(selected) // 2
                if len(selected) == 1:
                    failed_ids.extend(selected)
                    continue
                for sub in (selected[:mid], selected[mid:]):
                    split_request = HttpArtifactRequest(
                        source="gacc", method="GET", url=f"{self.layer_url.rstrip('/')}/query",
                        relative_destination=request.relative_destination, expected_format="json",
                        params={"objectIds": ",".join(map(str, sub)), "outFields": "*", "returnGeometry": "true", "outSR": "4326", "f": "geojson"},
                    )
                    try:
                        accept(client.request_json(split_request, allow_network=True))
                    except Exception:
                        failed_ids.extend(sub)
        if not collected:
            raise RuntimeError("ArcGIS feature queries returned no features")
        return {"object_id_field": oid, "requested_ids": len(ids), "feature_count": len(collected), "failed_object_ids": tuple(failed_ids), "features": tuple(collected.values())}

    def feature_batches(self, object_id_field: str, object_ids: Iterable[int], batch_size: int = 50) -> Iterator[HttpArtifactRequest]:
        if not _SAFE_NAME.fullmatch(object_id_field):
            raise ValueError("Invalid ArcGIS object ID field token")
        ids = sorted(set(int(value) for value in object_ids))
        if batch_size < 1 or batch_size > 200:
            raise ValueError("ArcGIS feature batch_size must be in [1, 200]")
        for offset in range(0, len(ids), batch_size):
            batch = ids[offset:offset + batch_size]
            yield HttpArtifactRequest(
                source="gacc",
                method="GET",
                url=f"{self.layer_url.rstrip('/')}/query",
                relative_destination=f"geography/gacc_features_{offset // batch_size:05d}.geojson",
                expected_format="json",
                params={"objectIds": ",".join(map(str, batch)), "outFields": "*", "returnGeometry": "true", "outSR": "4326", "f": "geojson"},
            )


def _walk_dicts(value):
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from _walk_dicts(child)
    elif isinstance(value, list):
        for child in value:
            yield from _walk_dicts(child)


def _find_download_url(payload, api_base: str) -> str | None:
    candidates = []
    for node in _walk_dicts(payload):
        for key, value in node.items():
            if isinstance(value, str) and (value.startswith("http") or value.startswith("/")):
                lowered = str(key).lower()
                if any(term in lowered for term in ("download", "url", "result", "file", "output")) or ".zip" in value.lower():
                    candidates.append(urljoin(api_base.rstrip("/") + "/", value))
    for value in candidates:
        lowered = value.lower()
        if ".zip" in lowered or "download" in lowered or "arcgisjobs" in lowered:
            return value
    return candidates[0] if candidates else None
