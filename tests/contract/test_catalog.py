"""Catalog logic against a local stand-in store — the DuckLake attach, DDL,
and query surface without GCS. The pull/push transport itself is tier 3 (T6)."""

import pytest

from stmsn_ingest.catalog import IngestCatalog


class LocalStore:
    """Same interface as stmsn_catalog.CatalogStore, no GCS."""

    def __init__(self, tmp_path):
        self.local_path = str(tmp_path / "stmsn.ducklake")
        self.pushes = 0

    def pull(self):
        return 0

    def push(self, if_generation_match):
        self.pushes += 1


@pytest.fixture()
def catalog(tmp_path):
    return IngestCatalog(
        store=LocalStore(tmp_path), data_path=str(tmp_path / "lake_data")
    )


def test_record_and_query_load_history(catalog):
    with catalog.session() as s:
        s.record_load(
            dataset_name="tax_roll",
            jurisdiction="madison",
            source_url="https://example.com/2025.xlsx",
            filename="2025.xlsx",
            partition_values={"year": "2025"},
            row_count=100,
        )
        assert s.is_already_loaded("https://example.com/2025.xlsx")

    # A fresh session sees the persisted row
    with catalog.session(read_only=True) as s:
        assert s.loaded_urls() == {"https://example.com/2025.xlsx"}
        assert s.filter_unloaded(
            ["https://example.com/2025.xlsx", "https://example.com/2026.xlsx"]
        ) == ["https://example.com/2026.xlsx"]
        assert s.get_loaded_partition_values("year") == {"2025"}
        hist = s.history_for_dataset("madison", "tax_roll")
        assert len(hist) == 1 and hist[0]["row_count"] == 100


def test_push_only_on_clean_exit(catalog):
    with pytest.raises(RuntimeError):
        with catalog.session() as s:
            s.record_load("d", "j", "u", "f", {"year": "2025"}, 1)
            raise RuntimeError("pipeline failed")
    assert catalog.store.pushes == 0

    with catalog.session():
        pass
    assert catalog.store.pushes == 1


def test_read_only_session_does_not_push(catalog):
    with catalog.session(read_only=True):
        pass
    assert catalog.store.pushes == 0


def test_validation_results_recorded(catalog):
    from stmsn_ingest.validation.validator import ValidationResult

    r = ValidationResult(
        passed=True,
        metric_name="row_count",
        baseline_value=100.0,
        incoming_value=101.0,
        percent_difference=1.0,
        tolerance_percent=5.0,
    )
    with catalog.session() as s:
        s.record_validation("parcels", "madison", [r])
    with catalog.session(read_only=True) as s:
        rows = s.conn.execute(
            "SELECT metric_name, passed FROM lake.ingest.validation_results"
        ).fetchall()
        assert rows == [("row_count", True)]
