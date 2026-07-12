"""Pin the exact URI strings. A layout change must be a visible, reviewed diff."""

from stmsn_ingest import layout


def test_dataset_partition_uri():
    assert (
        layout.dataset_partition_uri("b", "arcgis", "madison", "parcels", 2026)
        == "gs://b/bronze/arcgis/madison/parcels/year=2026/data.parquet"
    )


def test_dataset_glob_single_year():
    assert (
        layout.dataset_glob("b", "webfiles", "madison", "tax_roll", 2025)
        == "gs://b/bronze/webfiles/madison/tax_roll/year=2025/*.parquet"
    )


def test_dataset_glob_all_years():
    assert (
        layout.dataset_glob("b", "arcgis", "madison", "streets")
        == "gs://b/bronze/arcgis/madison/streets/year=*/*.parquet"
    )


def test_catalog_uri():
    assert layout.catalog_uri() == "gs://stmsn-meta/catalog/stmsn.ducklake"
    assert layout.catalog_uri("other") == "gs://other/catalog/stmsn.ducklake"
