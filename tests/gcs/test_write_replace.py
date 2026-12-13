"""Tier 3: real-GCS integration tests (T1–T5). Each pins a bug class this
project actually hit in production, or the mechanism preventing it.

Run with: pytest -m gcs   (needs ADC + STMSN_TEST_PROJECT)
"""

import os

import duckdb
import geopandas as gpd
import pandas as pd
import pytest
from shapely.geometry import Point

from stmsn_ingest import layout
from stmsn_ingest.io.writer import write_geoparquet, write_parquet

pytestmark = pytest.mark.gcs


def storage_blob(bucket_name, uri):
    from google.cloud import storage

    client = storage.Client(project=os.environ["STMSN_TEST_PROJECT"])
    blob_path = uri.replace(f"gs://{bucket_name}/", "")
    blob = client.bucket(bucket_name).get_blob(blob_path)
    return blob


def records(n, offset=0):
    return [
        {"objectid": i, "val": i + offset, "geometry": Point(i, i).wkb.hex()}
        for i in range(n)
    ]


def partition(bucket, dataset, year):
    return layout.dataset_partition_uri(bucket, "arcgis", "madison", dataset, year)


def test_replace_year_preserves_siblings(ephemeral_bucket, gcs_fs):
    """T1 — the prod incident: replacing 2026 must leave 2025 byte-identical."""
    uri_2025 = partition(ephemeral_bucket, "parcels", 2025)
    uri_2026 = partition(ephemeral_bucket, "parcels", 2026)
    write_geoparquet(records(10), "EPSG:8193", uri_2025, fs=gcs_fs)
    write_geoparquet(records(10), "EPSG:8193", uri_2026, fs=gcs_fs)

    before = storage_blob(ephemeral_bucket, uri_2025)
    write_geoparquet(records(12, offset=100), "EPSG:8193", uri_2026, fs=gcs_fs)

    after = storage_blob(ephemeral_bucket, uri_2025)
    assert after.crc32c == before.crc32c
    assert after.generation == before.generation  # never rewritten, not just same bytes
    gcs_fs.invalidate_cache()
    with gcs_fs.open(uri_2026, "rb") as f:
        assert len(gpd.read_parquet(f)) == 12


def test_atomic_write_failure_leaves_prior_object(ephemeral_bucket, gcs_fs, monkeypatch):
    """T2 — temp-key + rename crash safety on real GCS copy+delete semantics."""
    uri = partition(ephemeral_bucket, "streets", 2026)
    write_parquet(pd.DataFrame({"a": [1]}), uri, fs=gcs_fs)
    before = storage_blob(ephemeral_bucket, uri)

    def boom(*a, **k):
        raise OSError("simulated mv failure")

    monkeypatch.setattr(gcs_fs, "mv", boom)
    with pytest.raises(OSError):
        write_parquet(pd.DataFrame({"a": [2]}), uri, fs=gcs_fs)
    monkeypatch.undo()

    after = storage_blob(ephemeral_bucket, uri)
    assert after.generation == before.generation
    gcs_fs.invalidate_cache()
    prefix = uri.rsplit("/", 1)[0].replace("gs://", "")
    assert [k for k in gcs_fs.ls(prefix) if ".tmp-" in k] == []


def test_overwrite_is_single_object(ephemeral_bucket, gcs_fs):
    """T3 — deterministic naming: replace is an overwrite, never accumulation."""
    uri = partition(ephemeral_bucket, "tod_overlay", 2026)
    write_parquet(pd.DataFrame({"a": [1]}), uri, fs=gcs_fs)
    gen1 = storage_blob(ephemeral_bucket, uri).generation
    write_parquet(pd.DataFrame({"a": [2, 3]}), uri, fs=gcs_fs)

    gcs_fs.invalidate_cache()
    prefix = uri.rsplit("/", 1)[0].replace("gs://", "")
    objects = gcs_fs.ls(prefix)
    assert len(objects) == 1
    assert storage_blob(ephemeral_bucket, uri).generation > gen1
    with gcs_fs.open(uri, "rb") as f:
        assert pd.read_parquet(f)["a"].tolist() == [2, 3]


def test_written_object_is_not_cached(ephemeral_bucket, gcs_fs):
    """Readers of a public bucket must see a replaced snapshot immediately."""
    uri = partition(ephemeral_bucket, "no_cache", 2026)
    for value in (1, 2):  # an overwrite must keep it too
        write_parquet(pd.DataFrame({"a": [value]}), uri, fs=gcs_fs)
        assert storage_blob(ephemeral_bucket, uri).cache_control == "no-cache"


def test_layout_glob_roundtrip(ephemeral_bucket, gcs_fs):
    """T4 — what layout.py says gets written is what its own globs find."""
    expected = {}
    for dataset in ("ds_a", "ds_b"):
        for year in (2025, 2026):
            uri = layout.dataset_partition_uri(ephemeral_bucket, "webfiles", "madison", dataset, year)
            write_parquet(pd.DataFrame({"y": [year]}), uri, fs=gcs_fs)
            expected[(dataset, year)] = uri.replace("gs://", "")

    gcs_fs.invalidate_cache()
    for dataset in ("ds_a", "ds_b"):
        per_year = gcs_fs.glob(
            layout.dataset_glob(ephemeral_bucket, "webfiles", "madison", dataset, 2025)
        )
        assert per_year == [expected[(dataset, 2025)]]
        cross_year = gcs_fs.glob(
            layout.dataset_glob(ephemeral_bucket, "webfiles", "madison", dataset)
        )
        assert sorted(cross_year) == sorted(
            [expected[(dataset, 2025)], expected[(dataset, 2026)]]
        )


def test_geoparquet_readable_from_gcs(ephemeral_bucket, gcs_fs):
    """T5 — downstream consumers (geopandas, DuckDB) read exactly what we wrote."""
    uri = partition(ephemeral_bucket, "impervious", 2026)
    write_geoparquet(records(7), "EPSG:8193", uri, fs=gcs_fs)

    out = gpd.read_parquet(uri, filesystem=gcs_fs)
    assert out.crs.to_epsg() == 8193
    assert len(out) == 7
    assert out.geometry.geom_type.eq("Point").all()

    import pyarrow.parquet as pq

    with gcs_fs.open(uri, "rb") as f:
        assert "bbox" in pq.read_schema(f).names

    conn = duckdb.connect()
    conn.register_filesystem(gcs_fs)
    glob = layout.dataset_glob(ephemeral_bucket, "arcgis", "madison", "impervious")
    n = conn.execute(f"SELECT count(*) FROM read_parquet('{glob}')").fetchone()[0]
    assert n == 7
