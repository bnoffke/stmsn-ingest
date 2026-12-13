"""Contract tests: the writer's full logic on fsspec MemoryFileSystem and
LocalFileSystem. Necessary but not sufficient — GCS semantics are tier 3."""

import geopandas as gpd
import pandas as pd
import pyarrow.parquet as pq
import pytest
from fsspec.implementations.local import LocalFileSystem

from stmsn_ingest.io.writer import write_geoparquet, write_parquet


def pq_schema_names(uri, fs):
    with fs.open(uri, "rb") as f:
        return pq.read_schema(f).names


def test_writer_roundtrip_memory_fs(memory_fs, sample_records):
    uri = write_geoparquet(
        sample_records, "EPSG:8193", "memory://b/year=2026/data.parquet", fs=memory_fs
    )
    with memory_fs.open(uri, "rb") as f:
        out = gpd.read_parquet(f)
    assert out.crs.to_epsg() == 8193
    assert len(out) == 5
    assert "bbox" in pq_schema_names(uri, memory_fs)  # covering bbox present


def test_writer_roundtrip_local_fs(tmp_path, sample_records):
    fs = LocalFileSystem()
    uri = write_geoparquet(
        sample_records, "EPSG:8193", str(tmp_path / "data.parquet"), fs=fs
    )
    out = gpd.read_parquet(uri)
    assert out.crs.to_epsg() == 8193
    assert out.geometry.iloc[2].x == 2


def test_writer_uses_zstd(memory_fs, sample_records):
    uri = write_geoparquet(sample_records, "EPSG:4326", "memory://b/d.parquet", fs=memory_fs)
    with memory_fs.open(uri, "rb") as f:
        meta = pq.ParquetFile(f).metadata
    assert meta.row_group(0).column(0).compression == "ZSTD"


def test_plain_parquet(memory_fs):
    df = pd.DataFrame({"a": [1, 2], "b": ["x", "y"]})
    uri = write_parquet(df, "memory://b/t.parquet", fs=memory_fs)
    with memory_fs.open(uri, "rb") as f:
        out = pd.read_parquet(f)
    pd.testing.assert_frame_equal(out, df)


def test_overwrite_replaces_in_place(memory_fs):
    uri = "memory://b/year=2026/data.parquet"
    write_parquet(pd.DataFrame({"a": [1]}), uri, fs=memory_fs)
    write_parquet(pd.DataFrame({"a": [2, 3]}), uri, fs=memory_fs)
    with memory_fs.open(uri, "rb") as f:
        assert len(pd.read_parquet(f)) == 2
    assert [p for p in memory_fs.ls("/b/year=2026") if "tmp-" in p] == []


def test_failed_write_cleans_temp_and_keeps_prior(memory_fs, monkeypatch):
    uri = "memory://b/year=2026/data.parquet"
    write_parquet(pd.DataFrame({"a": [1]}), uri, fs=memory_fs)

    def boom(*a, **k):
        raise OSError("mv failed")

    monkeypatch.setattr(memory_fs, "mv", boom)
    with pytest.raises(OSError):
        write_parquet(pd.DataFrame({"a": [2]}), uri, fs=memory_fs)
    with memory_fs.open(uri, "rb") as f:
        assert pd.read_parquet(f)["a"].tolist() == [1]  # prior object intact
    assert [p for p in memory_fs.ls("/b/year=2026") if "tmp-" in p] == []


def test_no_cache_is_set_on_temp_file_before_rename(memory_fs, monkeypatch):
    calls = []
    monkeypatch.setattr(
        memory_fs,
        "setxattrs",
        lambda path, **kw: calls.append(("setxattrs", path, kw)),
        raising=False,
    )
    real_mv = memory_fs.mv
    monkeypatch.setattr(
        memory_fs, "mv", lambda a, b: (calls.append(("mv", a, b)), real_mv(a, b))
    )
    uri = write_parquet(pd.DataFrame({"a": [1]}), "memory://b/t.parquet", fs=memory_fs)

    (op1, tmp, kw), (op2, src, dst) = calls
    assert (op1, op2) == ("setxattrs", "mv")
    assert tmp == src and dst == uri
    assert kw == {"fixed_key_metadata": {"cache_control": "no-cache"}}
