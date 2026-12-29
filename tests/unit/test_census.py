import traceback

import geopandas as gpd
import pandas as pd
import pytest
import requests
import yaml
from pydantic import ValidationError
from shapely.geometry import box

from stmsn_ingest.config import ConfigError
from stmsn_ingest.sources.census import client as client_module
from stmsn_ingest.sources.census.client import (
    CensusApiError,
    CensusClient,
    NotPublishedError,
    acs_long,
    decennial_code,
)
from stmsn_ingest.sources.census.config import CensusArea, CensusDataset
from stmsn_ingest.sources.census.crosswalk import BLOCK_VARIABLES, build_crosswalk
from stmsn_ingest.sources.census.geography import GeographyClient

KEY = "s3cret-key"
AREA = CensusArea(state="55", county="025", places=("48000",))


class Response:
    def __init__(self, status=200, payload=None, text=""):
        self.status_code, self._payload, self.text = status, payload, text

    def json(self):
        if self._payload is None:
            raise ValueError("no json")
        return self._payload


def make_client(monkeypatch, *responses):
    """Client whose HTTP session replays ``responses`` (the last one repeats)."""
    queue, calls = list(responses), []

    def get(session, url, **kwargs):
        calls.append((url, kwargs))
        item = queue.pop(0) if len(queue) > 1 else queue[0]
        if isinstance(item, Exception):
            raise item
        return item

    monkeypatch.setattr(client_module.requests.Session, "get", get)
    return CensusClient(KEY, retry_delay=0, max_retries=3), calls


# --- parsing ---------------------------------------------------------------


def test_acs_long_nulls_sentinels_and_keeps_annotations():
    rows = [
        ["B19013_001E", "B19013_001EA", "B19013_001M", "B19013_001MA", "NAME"]
        + ["state", "county", "tract", "block group"],
        ["53784", None, "100", None, "BG 1", "55", "025", "000100", "1"],
        ["-666666666", "-", "-222222222", "**", "BG 2", "55", "025", "000100", "2"],
    ]
    df = acs_long(rows, "B19013", "block_group", {"B19013_001E": "Median"})
    assert df["geoid"].tolist() == ["550250001001", "550250001002"]
    assert df["estimate"].isna().tolist() == [False, True]
    assert df["moe"].isna().tolist() == [False, True]
    assert df["estimate_annotation"].iloc[1] == "-" and df["moe_annotation"].iloc[1] == "**"
    assert set(df["label"]) == {"Median"} and set(df["variable"]) == {"B19013_001"}


def test_acs_long_reads_lettered_tables():
    """Race iterations end in a letter (B25003B), which must not be read as part of the cell kind."""
    rows = [
        ["B25003B_001E", "B25003B_001EA", "B25003B_001M", "B25003B_001MA", "NAME"]
        + ["state", "county", "tract", "block group"],
        ["41", None, "35", None, "BG 1", "55", "025", "000100", "1"],
    ]
    out = acs_long(rows, "B25003B", "block_group", {"B25003B_001E": "Total"})
    assert out[["table_id", "variable", "estimate", "moe"]].values.tolist() == [["B25003B", "B25003B_001", 41.0, 35.0]]


def test_all_null_annotations_keep_string_type():
    rows = [["B01003_001E", "B01003_001EA", "NAME", "state", "county"], ["5", None, "x", "55", "025"]]
    df = acs_long(rows, "B01003", "county", {})
    assert str(df["estimate_annotation"].dtype) == "string"
    assert str(df["moe_annotation"].dtype) == "string"


@pytest.mark.parametrize(
    "code,y2010,y2020", [("P5_003", "P005003", "P5_003N"), ("H4_004", "H004004", "H4_004N")]
)
def test_decennial_codes(code, y2010, y2020):
    assert decennial_code(code, 2010) == y2010
    assert decennial_code(code, 2020) == y2020


# --- transport -------------------------------------------------------------


@pytest.mark.parametrize(
    "failure",
    [
        requests.ConnectionError(f"failed: https://api?key={KEY}"),
        Response(400, text=f"error: bad request key={KEY}"),
        Response(302),
        Response(500),
        Response(404),
        Response(200),
    ],
    ids=["connection", "400", "rejected-key", "500", "404", "not-json"],
)
def test_errors_never_contain_the_key(monkeypatch, failure):
    client, _ = make_client(monkeypatch, failure)
    with pytest.raises(CensusApiError) as error:
        client._get_json("https://api.example/data", {"get": "NAME"})
    text = "".join(traceback.format_exception(error.value))
    assert KEY not in text and KEY not in repr(client)
    assert "https://api.example/data?get=NAME" in text


def test_retries_then_succeeds_and_caches(monkeypatch):
    client, calls = make_client(monkeypatch, Response(503), Response(200, payload=[["a"]]))
    assert client._get_json("https://x/y") == [["a"]]
    assert client._get_json("https://x/y") == [["a"]]
    assert len(calls) == 2


def test_404_and_rejected_key_are_not_retried(monkeypatch):
    client, calls = make_client(monkeypatch, Response(404))
    with pytest.raises(NotPublishedError):
        client._get_json("https://x/y")
    assert len(calls) == 1
    client, calls = make_client(monkeypatch, Response(302))
    with pytest.raises(CensusApiError, match="rejected the key"):
        client._get_json("https://x/y")
    assert len(calls) == 1 and calls[0][1]["allow_redirects"] is False


def test_missing_key_fails_before_any_request(monkeypatch):
    _, calls = make_client(monkeypatch, Response(200, payload=[]))
    with pytest.raises(ConfigError, match="CENSUS_API_KEY"):
        CensusClient(None)._get_json("https://x/y")
    assert calls == []


# --- config ----------------------------------------------------------------


def test_shipped_config_is_valid():
    with open("config/census_datasets.yaml") as f:
        entry = yaml.safe_load(f)["jurisdictions"]["dane"]
    CensusArea.model_validate(entry["area"])
    datasets = {d["name"]: CensusDataset.model_validate(d) for d in entry["datasets"]}
    assert len(datasets) == len(entry["datasets"])
    assert not {"B08201", "B17001", "B25106"} & set(datasets["acs5_block_group"].tables)
    assert 2020 not in datasets["acs1_area"].vintages
    assert "B23025" not in datasets["acs1_area"].tables_for(2010)
    assert "B23025" in datasets["acs1_area"].tables_for(2011)


@pytest.mark.parametrize(
    "change",
    [
        {"tabels": []},
        {"tables": None},
        {"survey": "acs1"},
        {"geography": "place"},
        {"variables": {"a": "P1_001"}},
        {"tables_since": {"B99999": 2011}},
    ],
)
def test_bad_options_are_rejected(change):
    good = dict(
        name="d", kind="acs", survey="acs5", geography="tract", vintages=[2024], tables=["B01001"]
    )
    CensusDataset.model_validate(good)
    with pytest.raises(ValidationError):
        CensusDataset.model_validate({**good, **change})


def test_block_boundaries_are_2020_only():
    good = dict(name="blocks", kind="boundaries", geography="block", vintages=[2020])
    CensusDataset.model_validate(good)
    with pytest.raises(ValidationError, match="2020"):
        CensusDataset.model_validate({**good, "vintages": [2020, 2024]})


# --- boundaries ------------------------------------------------------------


def test_block_url_is_the_county_file():
    client = GeographyClient(base_url="https://x")
    assert client.boundary_url("block", 2020, AREA) == (
        "https://x/tiger/TIGER2020PL/STATE/55_WISCONSIN/55025/tl_2020_55025_tabblock20.zip"
    )
    with pytest.raises(ConfigError, match="state 17"):
        client.boundary_url("block", 2020, CensusArea(state="17", county="031"))


def test_block_boundaries_use_the_standard_columns(monkeypatch):
    raw = gpd.GeoDataFrame(
        {
            "COUNTYFP20": ["025", "027"],
            "GEOID20": ["550250001001000", "550270001001000"],
            "NAME20": ["Block 1000", "Block 1000"],
            "ALAND20": [10, 20],
            "AWATER20": [0, 0],
        },
        geometry=[box(-89.4, 43.0, -89.3, 43.1)] * 2,
        crs="EPSG:4269",
    )
    monkeypatch.setattr(GeographyClient, "_read_layer", lambda *args: raw)
    df = GeographyClient().fetch_boundaries("block", vintage=2020, area=AREA, crs=8193)
    assert df["geoid"].tolist() == ["550250001001000"]
    assert df["geography"].tolist() == ["block"] and df["land_sqm"].tolist() == [10]


# --- crosswalk -------------------------------------------------------------

A, B = "550250001001", "550250001002"


def relationship(*rows):
    columns = ["block_geoid_2010", "block_geoid_2020", "land_sqm_shared", "water_sqm_shared"]
    return pd.DataFrame(rows, columns=columns)


def blocks(**population):
    """Block -> population; households equal population, all of them renters."""
    values = {"population": 1, "housing_units": 1, "households": 1, "renters": 1}
    return pd.DataFrame(
        [
            {"geoid": geoid, "label": label, "value": count * values.get(label, 0)}
            for geoid, count in population.items()
            for label in BLOCK_VARIABLES
        ]
    )


def weights(result, measure):
    return result.set_index(["source_geoid", "target_geoid"])[f"weight_{measure}"].to_dict()


def test_crosswalk_weights_by_count_not_area():
    rel = relationship(
        (A + "001", A + "001", 100, 0),  # 90 people on a tenth of the land
        (A + "002", B + "001", 900, 0),
    )
    result = build_crosswalk(
        rel, blocks(**{A + "001": 90, A + "002": 10}), source="block_group", target="block_group"
    )
    assert weights(result, "population") == pytest.approx({(A, A): 0.9, (A, B): 0.1})
    assert weights(result, "land") == pytest.approx({(A, A): 0.1, (A, B): 0.9})


def test_crosswalk_splits_a_divided_block_by_land():
    rel = relationship((A + "001", A + "001", 75, 0), (A + "001", B + "001", 25, 0))
    result = build_crosswalk(
        rel, blocks(**{A + "001": 40}), source="block_group", target="block_group"
    )
    assert weights(result, "renters") == pytest.approx({(A, A): 0.75, (A, B): 0.25})


def test_crosswalk_falls_back_when_a_measure_is_zero():
    rel = relationship((A + "001", A + "001", 100, 0), (A + "002", B + "001", 900, 0))
    result = build_crosswalk(
        rel, blocks(**{A + "001": 90, A + "002": 10}), source="block_group", target="block_group"
    )
    # No owners anywhere: borrow the household weights rather than lose the count.
    assert weights(result, "owners") == pytest.approx({(A, A): 0.9, (A, B): 0.1})


def test_crosswalk_unpopulated_and_water_only_still_sum_to_one():
    rel = relationship((A + "001", A + "001", 0, 30), (A + "001", B + "001", 0, 10))
    result = build_crosswalk(
        rel, blocks(**{A + "001": 0}), source="block_group", target="block_group"
    )
    for column in [c for c in result if c.startswith("weight_")]:
        assert result[column].sum() == pytest.approx(1)


def test_crosswalk_rejects_blocks_without_a_relationship():
    with pytest.raises(ValueError, match="missing from the relationship"):
        build_crosswalk(
            relationship((A + "001", A + "001", 1, 0)),
            blocks(**{A + "001": 1, B + "009": 1}),
            source="block_group",
            target="tract",
        )
