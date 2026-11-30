"""Read-only S3-compatible client for inspecting V2 object storage.

Write/import methods are intentionally deferred to the approved bootstrap milestone.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterator

from wildfire_lakehouse_v2.storage.uri import ObjectURI


@dataclass(frozen=True, slots=True)
class S3Settings:
    endpoint_url: str
    access_key: str
    secret_key: str
    region: str = "us-east-1"


class S3ObjectStore:
    """Thin read-only wrapper over an S3-compatible boto3 client."""

    def __init__(self, settings: S3Settings, client: Any | None = None) -> None:
        if client is None:
            import boto3

            client = boto3.client(
                "s3",
                endpoint_url=settings.endpoint_url,
                aws_access_key_id=settings.access_key,
                aws_secret_access_key=settings.secret_key,
                region_name=settings.region,
            )
        self._client = client

    def head(self, uri: str) -> dict[str, Any]:
        address = ObjectURI.parse(uri)
        return self._client.head_object(Bucket=address.bucket, Key=address.key)

    def read(self, uri: str) -> Iterator[bytes]:
        address = ObjectURI.parse(uri)
        response = self._client.get_object(Bucket=address.bucket, Key=address.key)
        body = response["Body"]
        try:
            while chunk := body.read(8 * 1024 * 1024):
                yield chunk
        finally:
            body.close()

    def list(self, bucket: str, prefix: str = "") -> Iterator[dict[str, Any]]:
        """Yield object metadata page-by-page; never accumulates a bucket listing."""
        paginator = self._client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            yield from page.get("Contents", ())
