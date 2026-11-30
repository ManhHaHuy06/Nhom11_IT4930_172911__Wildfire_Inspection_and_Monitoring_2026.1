import hashlib
import json
import os
import random
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .config import BRONZE, MANIFESTS

SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "WildfireMonitoring-BronzeSilver/2.0 (batch research pipeline)"})
_retry = Retry(total=5, connect=5, read=5, backoff_factor=1.2,
               status_forcelist=(429, 500, 502, 503, 504), allowed_methods=frozenset(["GET", "POST"]))
SESSION.mount("https://", HTTPAdapter(max_retries=_retry))
SESSION.mount("http://", HTTPAdapter(max_retries=_retry))


def ensure_dirs():
    for p in [BRONZE, MANIFESTS, BRONZE / "geography", BRONZE / "gridmet",
              BRONZE / "noaa_hms", BRONZE / "landfire", BRONZE / "mtbs"]:
        p.mkdir(parents=True, exist_ok=True)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def write_manifest(source: str, path: Path, url: str, extra=None):
    ensure_dirs()
    p = Path(path)
    data = {
        "source": source,
        "path": str(p),
        "url": url,
        "retrieved_at_utc": datetime.now(timezone.utc).isoformat(),
        "size_bytes": p.stat().st_size if p.exists() else None,
        "sha256": sha256_file(p) if p.exists() and p.is_file() else None,
        "extra": extra or {},
    }
    (MANIFESTS / f"{source}_manifest.json").write_text(json.dumps(data, indent=2), encoding="utf-8")


def get_json(url: str, params=None, timeout=180):
    r = SESSION.get(url, params=params, timeout=timeout)
    r.raise_for_status()
    try:
        data = r.json()
    except Exception as exc:
        raise RuntimeError(f"Expected JSON from {r.url}; response={r.text[:500]!r}") from exc
    if isinstance(data, dict) and "error" in data:
        raise RuntimeError(f"API error from {r.url}: {data['error']}")
    return data


def download_file(url: str, path: Path, params=None, timeout=600, expected_suffix=None):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".part")
    try:
        with SESSION.get(url, params=params, stream=True, timeout=(30, timeout)) as r:
            r.raise_for_status()
            with tmp.open("wb") as f:
                for chunk in r.iter_content(1024 * 1024):
                    if chunk:
                        f.write(chunk)
        if not tmp.exists() or tmp.stat().st_size == 0:
            raise RuntimeError(f"Empty download: {url}")
        if expected_suffix == ".zip":
            import zipfile
            if not zipfile.is_zipfile(tmp):
                raise RuntimeError(f"Downloaded content is not a ZIP: {url}")
        tmp.replace(path)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise
    return path


def safe_extract_zip(zip_path: Path, out_dir: Path):
    import zipfile
    out_dir = Path(out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path) as zf:
        bad = zf.testzip()
        if bad:
            raise RuntimeError(f"Corrupt ZIP member: {bad}")
        for member in zf.infolist():
            target = (out_dir / member.filename).resolve()
            if out_dir not in target.parents and target != out_dir:
                raise RuntimeError(f"Unsafe ZIP member path: {member.filename}")
        zf.extractall(out_dir)
    return out_dir
