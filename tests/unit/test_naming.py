"""Parity with dlt's snake_case, pinned by the fixture generated from dlt
itself (see docs/stmsn-ingest-migration-guide.md §6.3)."""

import json
from pathlib import Path

import pytest

from stmsn_ingest.naming import normalize_identifier

PARITY = json.loads(
    (Path(__file__).parent.parent / "fixtures" / "naming_parity.json").read_text()
)


@pytest.mark.parametrize("raw,expected", sorted(PARITY.items()))
def test_dlt_parity(raw, expected):
    assert normalize_identifier(raw) == expected


def test_rejects_empty():
    with pytest.raises(ValueError):
        normalize_identifier("  ")
    with pytest.raises(ValueError):
        normalize_identifier(None)
