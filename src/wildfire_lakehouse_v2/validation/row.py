"""Declarative row-rule evaluator; callers must provide verified business rules."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Mapping

from wildfire_lakehouse_v2.contracts.issues import DataIssue, Disposition, IssueCategory, RowDecision


@dataclass(frozen=True, slots=True)
class RowRule:
    rule_id: str
    category: IssueCategory
    disposition: Disposition
    predicate: Callable[[Mapping[str, Any]], bool]
    message: str
    field: str | None = None


def evaluate_row(row: Mapping[str, Any], rules: tuple[RowRule, ...]) -> RowDecision:
    issues = []
    dispositions = []
    for rule in rules:
        if not rule.predicate(row):
            issues.append(DataIssue(rule.category, rule.rule_id, rule.message, rule.field))
            dispositions.append(rule.disposition)
    if Disposition.REJECTED in dispositions:
        disposition = Disposition.REJECTED
    elif Disposition.QUARANTINED in dispositions:
        disposition = Disposition.QUARANTINED
    elif Disposition.FILTERED in dispositions:
        disposition = Disposition.FILTERED
    else:
        disposition = Disposition.ACCEPTED
    return RowDecision(disposition, tuple(issues))
