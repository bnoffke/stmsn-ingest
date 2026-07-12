"""The load-history backfill script's discovery/synthesis logic on local disk."""

import importlib.util
import sys
from pathlib import Path

import pandas as pd
from fsspec.implementations.local import LocalFileSystem

_spec = importlib.util.spec_from_file_location(
    "backfill_load_history",
    Path(__file__).parent.parent.parent / "scripts" / "backfill_load_history.py",
)
backfill = importlib.util.module_from_spec(_spec)
sys.modules["backfill_load_history"] = backfill
_spec.loader.exec_module(backfill)

CONFIG = {
    "jurisdictions": {
        "madison": {
            "datasets": [
                {
                    "name": "tax_roll",
                    "base_url": "https://www.cityofmadison.com/finance/documents/treasury/tax-roll/",
                    "url_patterns": ["{year}taxroll.xlsx", "TaxRoll{year}.xlsx"],
                }
            ]
        }
    }
}


def seed(root: Path, year: int, rows: int, name="data.parquet"):
    d = root / "madison" / "tax_roll" / f"year={year}"
    d.mkdir(parents=True)
    pd.DataFrame({"a": range(rows)}).to_parquet(d / name)


def test_build_records_scans_both_layouts_and_dedups(tmp_path):
    seed(tmp_path / "webfiles", 2023, 10, "f39c7aa42c.parquet")  # old dlt layout
    seed(tmp_path / "webfiles", 2024, 20, "f39c7aa42d.parquet")
    seed(tmp_path / "bronze" / "webfiles", 2024, 99)  # duplicate year, new layout
    seed(tmp_path / "bronze" / "webfiles", 2025, 30)

    records = backfill.build_records(LocalFileSystem(), str(tmp_path), CONFIG)

    by_year = {r["partition_values"]["year"]: r for r in records}
    assert set(by_year) == {"2023", "2024", "2025"}
    assert by_year["2024"]["row_count"] == 20  # old layout wins the dedup
    assert by_year["2025"]["row_count"] == 30
    r = by_year["2023"]
    assert r["dataset_name"] == "tax_roll" and r["jurisdiction"] == "madison"
    assert r["source_url"] == (
        "https://www.cityofmadison.com/finance/documents/treasury/tax-roll/2023taxroll.xlsx"
    )
    assert r["filename"] == "2023taxroll.xlsx"


def test_build_records_skips_datasets_not_in_config(tmp_path):
    d = tmp_path / "webfiles" / "madison" / "unknown_ds" / "year=2024"
    d.mkdir(parents=True)
    pd.DataFrame({"a": [1]}).to_parquet(d / "x.parquet")
    assert backfill.build_records(LocalFileSystem(), str(tmp_path), CONFIG) == []
