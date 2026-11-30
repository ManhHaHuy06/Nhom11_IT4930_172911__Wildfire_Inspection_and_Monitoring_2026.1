"""Run and transformation contracts with explicit output provenance gates."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from wildfire_lakehouse_v2.storage.uri import ObjectURI


class Provenance(StrEnum):
    LEGACY_IMPORT = "legacy_import"
    NEW_PIPELINE = "new_pipeline"
    TEST_FIXTURE = "test_fixture"


@dataclass(frozen=True, slots=True)
class JobContext:
    run_id: str
    provenance: Provenance
    inputs: tuple[str, ...]
    output_prefix: str
    dry_run: bool = True

    def __post_init__(self) -> None:
        if not self.run_id or "/" in self.run_id or ".." in self.run_id:
            raise ValueError("run_id must be a single safe path segment")
        prefix = self.output_prefix.strip("/")
        namespace = self.provenance.value
        if self.provenance is Provenance.LEGACY_IMPORT:
            raise ValueError("Legacy imports are copy-only and cannot be transformation job outputs")
        if not prefix.startswith(namespace + "/"):
            raise ValueError(f"output_prefix must start with {namespace}/")
        if self.provenance is Provenance.TEST_FIXTURE and not prefix.startswith("test_fixture/"):
            raise ValueError("fixture outputs must remain in the test_fixture namespace")
        if self.provenance is Provenance.NEW_PIPELINE and prefix.startswith("test_fixture/"):
            raise ValueError("new_pipeline outputs cannot be published into fixture namespace")
        for uri in self.inputs:
            ObjectURI.parse(uri)


@dataclass(frozen=True, slots=True)
class JobResult:
    output_uris: tuple[str, ...]
    row_counts: tuple[tuple[str, int | None], ...] = ()
    manifest_uri: str | None = None


class TransformationJob(Protocol):
    """Contract for future Bronze→Silver and Silver→Gold jobs."""

    job_name: str

    def run(self, context: JobContext) -> JobResult:
        """Execute one explicitly configured transformation run."""
