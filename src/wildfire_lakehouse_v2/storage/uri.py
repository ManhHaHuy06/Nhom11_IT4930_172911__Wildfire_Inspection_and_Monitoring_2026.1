"""Parsing and validation for S3-compatible object URIs."""

from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import urlsplit


@dataclass(frozen=True, slots=True)
class ObjectURI:
    """An object address in the form ``s3://bucket/key``."""

    bucket: str
    key: str

    @classmethod
    def parse(cls, value: str) -> "ObjectURI":
        parsed = urlsplit(value)
        if parsed.scheme != "s3":
            raise ValueError("Object URI scheme must be s3")
        if not parsed.netloc or not parsed.path or parsed.path == "/":
            raise ValueError("Object URI must include both bucket and object key")
        if parsed.query or parsed.fragment or parsed.username or parsed.password or parsed.port:
            raise ValueError("Object URI must not contain credentials, port, query, or fragment")
        key = parsed.path[1:]
        if not key or any(part in (".", "..") for part in key.split("/")):
            raise ValueError("Object URI key must be non-empty and cannot traverse directories")
        return cls(bucket=parsed.netloc, key=key)

    def __str__(self) -> str:
        return f"s3://{self.bucket}/{self.key}"
