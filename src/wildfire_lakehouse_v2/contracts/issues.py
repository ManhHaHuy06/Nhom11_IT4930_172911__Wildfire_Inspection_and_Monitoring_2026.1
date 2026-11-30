"""Typed quality outcomes that keep null, invalid, duplicate and unmatched distinct."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class IssueCategory(StrEnum):
    MISSING = "missing"
    INVALID = "invalid"
    DUPLICATE = "duplicate"
    UNMATCHED = "unmatched"


class Disposition(StrEnum):
    ACCEPTED = "accepted"
    FILTERED = "filtered"
    QUARANTINED = "quarantined"
    REJECTED = "rejected"


@dataclass(frozen=True, slots=True)
class DataIssue:
    category: IssueCategory
    rule_id: str
    message: str
    field: str | None = None
    source_identity: str | None = None


@dataclass(frozen=True, slots=True)
class RowDecision:
    disposition: Disposition
    issues: tuple[DataIssue, ...] = ()

    @property
    def accepted(self) -> bool:
        return self.disposition is Disposition.ACCEPTED

    @property
    def quarantined(self) -> bool:
        return self.disposition is Disposition.QUARANTINED
