"""Schema contract primitives loaded from reviewed, explicit contracts."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping


@dataclass(frozen=True, slots=True)
class FieldContract:
    name: str
    data_type: str
    nullable: bool | None = None


@dataclass(frozen=True, slots=True)
class TableContract:
    table_name: str
    grain: str
    fields: tuple[FieldContract, ...]
    candidate_keys: tuple[tuple[str, ...], ...] = ()
    semantics_reference: str | None = None

    def __post_init__(self) -> None:
        names = [field.name for field in self.fields]
        if len(names) != len(set(names)):
            raise ValueError(f"Contract has duplicate field names: {self.table_name}")
        for key in self.candidate_keys:
            missing = set(key) - set(names)
            if missing:
                raise ValueError(f"Candidate key uses unknown fields for {self.table_name}: {sorted(missing)}")


@dataclass(frozen=True, slots=True)
class SchemaDifference:
    category: str
    field: str
    expected: str | None
    actual: str | None


def compare_schema(contract: TableContract, actual: Mapping[str, str]) -> list[SchemaDifference]:
    """Compare names/types only. Nullability validation requires separate evidence."""
    expected = {field.name: field.data_type for field in contract.fields}
    differences = []
    for name in expected.keys() - actual.keys():
        differences.append(SchemaDifference("missing_column", name, expected[name], None))
    for name in actual.keys() - expected.keys():
        differences.append(SchemaDifference("unexpected_column", name, None, actual[name]))
    for name in expected.keys() & actual.keys():
        if expected[name].casefold() != actual[name].casefold():
            differences.append(SchemaDifference("type_mismatch", name, expected[name], actual[name]))
    return sorted(differences, key=lambda row: (row.category, row.field))
