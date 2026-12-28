"""dbt sources -> ingestion config.

The fixture is a real `dbt parse` manifest trimmed to its source nodes, so these
tests pin the manifest fields the loader depends on (`loader`, `tags`,
`source_meta`, `original_file_path`) against the shape dbt actually emits.
"""

import json
from pathlib import Path

import pytest

from stmsn_ingest.config import ConfigError
from stmsn_ingest.dbt_sources import (
    SelectorError,
    check_project,
    external_uri,
    jurisdiction_for,
    parse_selector,
    pipelines_for,
    select,
    to_config,
)

FIXTURE = Path(__file__).parent.parent / "fixtures" / "dbt_manifest.json"
BUCKET = "stmsn-bronze"


@pytest.fixture
def manifest():
    with open(FIXTURE) as f:
        return json.load(f)


def node(manifest, name):
    return next(v for v in manifest["sources"].values() if v["name"] == name)


# --- selectors -------------------------------------------------------------


def test_parse_selector_accepts_tag():
    assert parse_selector("tag:monthly") == "monthly"


@pytest.mark.parametrize(
    "selector", ["tag:monthly+", "+tag:monthly", "monthly", "source:arcgis", "tag:a tag:b"]
)
def test_parse_selector_rejects_everything_else(selector):
    """dbt's wider grammar is refused, never silently matched."""
    with pytest.raises(SelectorError):
        parse_selector(selector)


# --- selection -------------------------------------------------------------


def test_select_skips_sources_without_a_loader(manifest):
    names = {n["name"] for n in select(manifest)}
    assert "madison_lakes_and_rivers" not in names
    assert "madison_parcels" in names


def test_select_filters_by_pipeline_and_tag(manifest):
    assert {n["name"] for n in select(manifest, pipeline="webfiles")} == {"madison_tax_roll"}
    assert {n["name"] for n in select(manifest, selector="tag:parcels")} == {"madison_parcels"}
    assert select(manifest, pipeline="arcgis", selector="tag:yearly") == []


def test_select_honours_disabled(manifest):
    node(manifest, "madison_parcels")["config"]["enabled"] = False
    assert "madison_parcels" not in {n["name"] for n in select(manifest)}


def test_pipelines_for(manifest):
    assert pipelines_for(manifest, "tag:monthly") == ["arcgis"]
    assert pipelines_for(manifest, "tag:yearly") == ["webfiles"]
    assert pipelines_for(manifest, "tag:daily") == []


def test_pipelines_for_selector_spanning_both(manifest):
    node(manifest, "madison_tax_roll")["tags"].append("monthly")
    assert pipelines_for(manifest, "tag:monthly") == ["arcgis", "webfiles"]


def test_jurisdiction_from_filename(manifest):
    assert jurisdiction_for(node(manifest, "madison_parcels")) == "madison"


def test_explicit_jurisdiction_wins(manifest):
    n = node(manifest, "madison_parcels")
    n["meta"]["ingest"]["jurisdiction"] = "sun_prairie"
    assert jurisdiction_for(n) == "sun_prairie"


# --- config emission -------------------------------------------------------


def test_arcgis_config_matches_the_pipeline_contract(manifest):
    config = to_config(manifest, "arcgis")
    madison = config["jurisdictions"]["madison"]
    assert madison["crs"] == 8193
    datasets = {d["name"]: d for d in madison["datasets"]}
    assert set(datasets) == {
        "parcels",
        "streets",
        "impervious_surfaces",
        "alder_district_overlays",
        "area_plan_overlays",
        "tod_overlays",
    }
    parcels = datasets["parcels"]
    assert parcels["layer_url"].endswith("/FeatureServer/0/query")
    assert parcels["validation"] == {
        "enabled": True,
        "tolerance_percent": 5,
        # the metric names the column it aggregates
        "metrics": [
            {"parquet_column": "total_taxes", "aggregate": "sum", "api_field": "TotalTaxes"}
        ],
    }
    assert "validation" not in datasets["streets"]


def test_webfiles_config_matches_the_pipeline_contract(manifest):
    datasets = to_config(manifest, "webfiles")["jurisdictions"]["madison"]["datasets"]
    assert datasets == [
        {
            "name": "tax_roll",
            "description": "Madison tax roll data from City of Madison Finance Department.",
            "base_url": "https://www.cityofmadison.com/finance/documents/treasury/tax-roll/",
            "file_type": "xlsx",
            "url_patterns": ["{year}taxroll.xlsx", "TaxRoll{year}.xlsx"],
            "partition": [{"field": "year", "source": "filename", "pattern": r"\d{4}"}],
            "excel": {"sheet": 0, "header_detection": "auto"},
        }
    ]


def test_to_config_respects_the_selector(manifest):
    datasets = to_config(manifest, "arcgis", selector="tag:streets")["jurisdictions"]["madison"][
        "datasets"
    ]
    assert [d["name"] for d in datasets] == ["streets"]


def test_non_spatial_is_only_emitted_when_set(manifest):
    node(manifest, "madison_streets")["meta"]["ingest"]["non_spatial"] = True
    datasets = {d["name"]: d for d in to_config(manifest, "arcgis")["jurisdictions"]["madison"]["datasets"]}
    assert datasets["streets"]["non_spatial"] is True
    assert "non_spatial" not in datasets["parcels"]


# --- validation ------------------------------------------------------------


def test_unknown_meta_key_is_rejected(manifest):
    """A typo must fail loudly rather than silently disable what it configured."""
    node(manifest, "madison_parcels")["meta"]["ingest"]["noon_spatial"] = True
    with pytest.raises(ConfigError, match="noon_spatial"):
        to_config(manifest, "arcgis")


def test_missing_endpoint_is_rejected(manifest):
    del node(manifest, "madison_streets")["meta"]["endpoint"]
    with pytest.raises(ConfigError, match="endpoint"):
        to_config(manifest, "arcgis")


def test_bad_aggregate_is_rejected(manifest):
    node(manifest, "madison_parcels")["columns"]["total_taxes"]["meta"]["ingest"]["metric"][
        "aggregate"
    ] = "median"
    with pytest.raises(ConfigError, match="aggregate"):
        to_config(manifest, "arcgis")


def test_enabled_validation_without_a_metric_is_rejected(manifest):
    node(manifest, "madison_parcels")["columns"] = {}
    with pytest.raises(ConfigError, match="meta.ingest.metric"):
        to_config(manifest, "arcgis")


# --- external_location, which dbt owns -------------------------------------


@pytest.mark.parametrize(
    "location,expected",
    [
        ("gs://b/arcgis/madison/parcels/**/*.parquet", "gs://b/arcgis/madison/parcels/**/*.parquet"),
        (
            "read_parquet('gs://b/webfiles/madison/tax_roll/**/*.parquet', union_by_name=True)",
            "gs://b/webfiles/madison/tax_roll/**/*.parquet",
        ),
        ("", None),
    ],
)
def test_external_uri(location, expected):
    assert external_uri(location) == expected


def test_check_project_clean(manifest):
    assert check_project(manifest, BUCKET) == []


def test_check_project_catches_a_path_ingest_would_not_write(manifest):
    node(manifest, "madison_streets")["config"]["external_location"] = (
        "gs://stmsn-bronze/arcgis/madison/street/**/*.parquet"
    )
    findings = check_project(manifest, BUCKET)
    assert len(findings) == 1 and "madison/street" in findings[0]


def test_check_project_warns_on_an_untagged_table(manifest):
    """No tag means no `tag:` selector reaches it — silent omission from every run."""
    node(manifest, "madison_streets")["tags"] = []
    assert any("no tags" in f for f in check_project(manifest, BUCKET))


def test_check_project_is_unaffected_by_glob_style(manifest):
    """dbt globs the dataset; layout names the year partition. Same dataset."""
    n = node(manifest, "madison_streets")
    n["config"]["external_location"] = "gs://stmsn-bronze/arcgis/madison/streets/year=*/*.parquet"
    assert check_project(manifest, BUCKET) == []


# --- census ----------------------------------------------------------------


def census_manifest(**ingest):
    options = {
        "dataset": "acs5_tract",
        "jurisdiction": "dane",
        "kind": "acs",
        "survey": "acs5",
        "geography": "tract",
        "vintages": [2024],
        "tables": ["B01001"],
        **ingest,
    }
    return {
        "sources": {
            "source.x.census.dane_acs5_tract": {
                "source_name": "census",
                "name": "dane_acs5_tract",
                "loader": "stmsn-ingest.census",
                "original_file_path": "models/bronze/madison.yml",
                "tags": ["census"],
                "source_meta": {"crs": 8193, "area": {"state": "55", "county": "025"}},
                "meta": {"endpoint": "https://api.census.gov/data", "ingest": options},
                "config": {
                    "external_location": "gs://stmsn-bronze/census/dane/acs5_tract/**/*.parquet"
                },
            }
        }
    }


def test_census_config_from_dbt():
    from stmsn_ingest.sources.census.config import CensusArea, CensusDataset

    manifest = census_manifest()
    assert pipelines_for(manifest, "tag:census") == ["census"]
    entry = to_config(manifest, "census")["jurisdictions"]["dane"]
    assert entry["crs"] == 8193
    assert CensusArea.model_validate(entry["area"]).county == "025"
    assert CensusDataset.model_validate(entry["datasets"][0]).name == "acs5_tract"
    assert check_project(manifest, BUCKET) == []


def test_census_dbt_problems_are_reported():
    assert "invalid meta.ingest" in check_project(census_manifest(tabels=[]), BUCKET)[0]
    manifest = census_manifest()
    next(iter(manifest["sources"].values()))["source_meta"] = {}
    assert "meta.area" in check_project(manifest, BUCKET)[0]
