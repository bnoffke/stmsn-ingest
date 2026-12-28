"""Census pipeline end to end against a local stand-in for both Census servers."""

import io
import json
import threading
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import geopandas as gpd
import pandas as pd
import pytest
from fsspec.implementations.local import LocalFileSystem
from shapely.geometry import MultiPolygon, box

from stmsn_ingest.catalog import IngestCatalog
from stmsn_ingest.config import ConfigError
from stmsn_ingest.pipelines import census
from stmsn_ingest.pipelines.census import CensusCheckError, run_pipeline
from stmsn_ingest.sources.census.client import NotPublishedError

KEY = "s3cret-key"
TRACTS = {"000100": 30, "000201": 12}


def boundary_zip(tmp_path, missing=()):
    parts = {t: MultiPolygon([box(i, 0, i + 0.4, 1), box(i + 0.6, 0, i + 1, 1)])
             for i, t in enumerate(TRACTS) if t not in missing}  # fmt: skip
    frame = gpd.GeoDataFrame(
        {
            "COUNTYFP": ["025"] * len(parts) + ["001"],
            "GEOID": [f"55025{t}" for t in parts] + ["55001000100"],
            "NAME": [*parts, "other"],
            "ALAND": 5,
            "AWATER": 1,
        },
        geometry=[*parts.values(), box(50, 0, 51, 1)],
        crs=4269,
    )
    folder = tmp_path / "shp"
    folder.mkdir(exist_ok=True)
    frame.to_file(folder / "layer.shp")
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for part in folder.iterdir():
            archive.write(part, part.name)
    return buffer.getvalue()


@pytest.fixture()
def server(tmp_path, monkeypatch):
    state = {"county": 42, "published": {2019, 2024}, "zip": boundary_zip(tmp_path), "keys": []}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            url = urlparse(self.path)
            query = {k: v[0] for k, v in parse_qs(url.query).items()}
            if url.path.endswith(".zip"):
                return self.reply(state["zip"])
            vintage = int(url.path.split("/")[2])
            if vintage not in state["published"]:
                return self.reply(b"missing", 404)
            if "/groups/" in url.path:
                return self.reply({"variables": {"B01001_001E": {"label": "Total"}}})
            state["keys"].append(query.get("key"))
            head = ["B01001_001E", "B01001_001EA", "B01001_001M", "B01001_001MA", "NAME", "state"]
            if query["for"].startswith("county"):
                rows = [[*head, "county"], [str(state["county"]), None, "0", None, "Dane", "55", "025"]]
            else:
                rows = [[*head, "county", "tract"]] + [
                    [str(n), None, "3", None, t, "55", "025", t] for t, n in TRACTS.items()
                ]
            return self.reply(rows)

        def reply(self, body, status=200):
            self.send_response(status)
            self.end_headers()
            self.wfile.write(body if isinstance(body, bytes) else json.dumps(body).encode())

        def log_message(self, *args):
            pass

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{httpd.server_port}"
    monkeypatch.setattr(census, "API_BASE", f"{base}/data")
    monkeypatch.setattr(census, "GEO_BASE", f"{base}/geo")
    yield state
    httpd.shutdown()


def config(vintages=(2019, 2024)):
    return {
        "jurisdictions": {
            "dane": {
                "crs": 8193,
                "area": {"state": "55", "county": "025"},
                "datasets": [
                    {
                        "name": "acs5_tract",
                        "kind": "acs",
                        "survey": "acs5",
                        "geography": "tract",
                        "vintages": list(vintages),
                        "tables": ["B01001"],
                    },
                    {
                        "name": "tracts",
                        "kind": "boundaries",
                        "geography": "tract",
                        "vintages": [2024],
                    },
                ],
            }
        }
    }


def dry_run(tmp_path, cfg, **kwargs):
    out = tmp_path / "out"
    options = {"api_key": KEY, "dry_run": True, "local_dir": str(out), **kwargs}
    return run_pipeline(cfg, None, LocalFileSystem(), **options), out


def test_dry_run_end_to_end(server, tmp_path):
    written, out = dry_run(tmp_path, config())
    assert set(written) == {"acs5_tract/2019", "acs5_tract/2024", "tracts/2024"}
    acs = pd.read_parquet(out / "census/dane/acs5_tract/year=2024/data.parquet")
    assert acs.set_index("geoid")["estimate"].to_dict() == {"55025000100": 30, "55025000201": 12}
    shapes = gpd.read_parquet(out / "census/dane/tracts/year=2024/data.parquet")
    assert shapes.crs.to_epsg() == 8193 and len(shapes) == 2
    assert {len(g.geoms) for g in shapes.geometry} == {2}  # multi-part shapes survive
    assert set(server["keys"]) == {KEY}


def test_newest_unpublished_vintage_is_skipped(server, tmp_path):
    written, _ = dry_run(tmp_path, config([2024, 2025]), dataset_filter=["acs5_tract"])
    assert set(written) == {"acs5_tract/2024"}


def test_older_unpublished_vintage_fails(server, tmp_path):
    with pytest.raises(NotPublishedError):
        dry_run(tmp_path, config([2018, 2024]))


def test_county_total_mismatch_writes_nothing(server, tmp_path):
    server["county"] = 43
    with pytest.raises(CensusCheckError, match="sums to 42"):
        dry_run(tmp_path, config())
    assert not list((tmp_path / "out").rglob("*.parquet"))


def test_area_without_a_boundary_fails(server, tmp_path):
    server["zip"] = boundary_zip(tmp_path, missing=["000201"])
    with pytest.raises(CensusCheckError, match="without a boundary"):
        dry_run(tmp_path, config())


def test_missing_key_fails_first_but_boundaries_need_none(server, tmp_path):
    with pytest.raises(ConfigError, match="CENSUS_API_KEY"):
        dry_run(tmp_path, config(), api_key=None)
    written, _ = dry_run(tmp_path, config(), api_key=None, dataset_filter=["tracts"])
    assert set(written) == {"tracts/2024"}


class LocalStore:
    def __init__(self, tmp_path):
        self.local_path = str(tmp_path / "stmsn.ducklake")

    def pull(self):
        return 0

    def push(self, if_generation_match):
        pass


def test_loaded_vintages_are_skipped_and_history_has_no_key(server, tmp_path, monkeypatch):
    def local_uri(bucket, *parts):
        path = Path(census.layout.local_partition_path(bucket, *parts))
        path.parent.mkdir(parents=True, exist_ok=True)
        return str(path)

    monkeypatch.setattr(census.layout, "dataset_partition_uri", local_uri)
    fs = LocalFileSystem()
    catalog = IngestCatalog(store=LocalStore(tmp_path), data_path=str(tmp_path / "lake"))

    def run(**kwargs):
        bucket = str(tmp_path / "bucket")
        return run_pipeline(config(), bucket, fs, api_key=KEY, catalog=catalog, **kwargs)

    assert len(run()) == 3
    assert run() == {}
    assert len(run(force=True)) == 3
    with catalog.session(read_only=True) as session:
        history = session.history_for_dataset("dane", "acs5_tract")
        assert session.get_loaded_partition_values(
            jurisdiction="dane", dataset_name="acs5_tract"
        ) == {"2019", "2024"}
    assert len(history) == 4 and KEY not in str(history)
