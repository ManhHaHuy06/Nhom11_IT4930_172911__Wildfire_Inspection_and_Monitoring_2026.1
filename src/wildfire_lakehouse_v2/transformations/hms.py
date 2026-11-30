"""Pure NOAA HMS normalization and row-level validity rules from legacy Silver."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pandas as pd


@dataclass(frozen=True)
class HMSResult:
    accepted: pd.DataFrame
    quarantine: pd.DataFrame
    metrics: dict[str, int]


def normalize_hms(raw_input: pd.DataFrame, start: str, end: str) -> HMSResult:
    """Normalize fields, quarantine invalid rows/exact duplicates, null negative FRP."""
    raw = raw_input.copy().reset_index(drop=True)
    if "datetime_utc" in raw:
        raw["datetime_utc"] = pd.to_datetime(raw.datetime_utc, errors="coerce", utc=True)
    elif "datetime" in raw:
        raw["datetime_utc"] = pd.to_datetime(raw.datetime, errors="coerce", utc=True)
    else:
        raw["datetime_utc"] = pd.NaT
    if "date" in raw:
        raw["date"] = pd.to_datetime(raw.date, errors="coerce", utc=True).dt.floor("D")
    else:
        raw["date"] = raw.datetime_utc.dt.floor("D")
    if "latitude" not in raw and "Lat" in raw: raw["latitude"] = raw["Lat"]
    if "longitude" not in raw and "Lon" in raw: raw["longitude"] = raw["Lon"]
    if "latitude" not in raw: raw["latitude"] = float("nan")
    if "longitude" not in raw: raw["longitude"] = float("nan")
    raw["latitude"] = pd.to_numeric(raw.latitude, errors="coerce")
    raw["longitude"] = pd.to_numeric(raw.longitude, errors="coerce")
    if "frp" in raw: raw["frp"] = pd.to_numeric(raw.frp, errors="coerce")
    elif "FRP" in raw: raw["frp"] = pd.to_numeric(raw.FRP, errors="coerce")
    else: raw["frp"] = float("nan")
    reasons = pd.Series("", index=raw.index, dtype="string")
    reasons.loc[raw.date.isna()] = "missing_or_invalid_date"
    bad_coord = ~raw.latitude.between(-90, 90) | ~raw.longitude.between(-180, 180)
    reasons.loc[bad_coord] = "missing_or_out_of_range_coordinates"
    s, e = pd.Timestamp(start).tz_localize("UTC"), pd.Timestamp(end).tz_localize("UTC") + pd.Timedelta(days=1) - pd.Timedelta(microseconds=1)
    reasons.loc[~raw.date.between(s, e)] = "outside_configured_date_range"
    bad = reasons.ne("")
    qparts = []
    if bad.any():
        q = raw.loc[bad].copy(); q["invalid_reason"] = reasons.loc[bad]; qparts.append(q)
    good = raw.loc[~bad].copy()
    identity = [c for c in ("date", "datetime_utc", "latitude", "longitude", "frp", "satellite", "Satellite", "method", "Method", "ecosystem", "Ecosystem") if c in good]
    dup = good.duplicated(identity, keep="first")
    if dup.any():
        q = good.loc[dup].copy(); q["invalid_reason"] = "exact_duplicate_source_record"; qparts.append(q)
        good = good.loc[~dup].copy()
    neg = good.frp.notna() & good.frp.lt(0)
    if neg.any():
        q = good.loc[neg].copy(); q["invalid_reason"] = "negative_frp_set_to_null_in_silver"; qparts.append(q)
        good.loc[neg, "frp"] = float("nan")
    def stable_id(row: Any) -> str:
        import hashlib
        vals = [row.get("date"), row.get("datetime_utc"), row.get("latitude"), row.get("longitude"), row.get("frp"), row.get("satellite", row.get("Satellite")), row.get("method", row.get("Method"))]
        payload = "|".join("" if pd.isna(v) else str(v) for v in vals)
        return "HMS_" + hashlib.sha1(payload.encode("utf-8")).hexdigest()[:16].upper()
    good["detection_id"] = good.apply(stable_id, axis=1)
    if good.detection_id.duplicated().any():
        raise ValueError("NOAA HMS detection_id collision/duplicate detected")
    quarantine = pd.concat(qparts, ignore_index=True, sort=False) if qparts else pd.DataFrame()
    return HMSResult(good, quarantine, {"input_rows": len(raw_input), "invalid_rows": int(bad.sum()), "exact_duplicates": int(dup.sum()), "negative_frp_nulled": int(neg.sum()), "accepted_rows": len(good)})

