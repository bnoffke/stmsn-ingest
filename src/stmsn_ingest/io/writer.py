"""GeoParquet / Parquet writers: zstd, GeoParquet 1.1 covering bbox, and
temp-key + rename so a mid-write crash never destroys the previous good object.

``fs`` is always an explicit fsspec filesystem — the same code runs against
MemoryFileSystem (contract tests), LocalFileSystem, and GCSFileSystem (prod).
"""

from uuid import uuid4

import geopandas as gpd
import pandas as pd
from shapely import wkb

PARQUET_KWARGS = dict(compression="zstd", index=False)
GEOPARQUET_KWARGS = dict(**PARQUET_KWARGS, schema_version="1.1.0", write_covering_bbox=True)


def write_geoparquet(records, crs, target_uri: str, *, fs) -> str:
    """records (dicts with hex-WKB or shapely 'geometry') → GeoParquet at target_uri."""
    gdf = gpd.GeoDataFrame(records)
    gdf["geometry"] = gdf["geometry"].map(
        lambda g: wkb.loads(bytes.fromhex(g)) if isinstance(g, str) else g
    )
    gdf = gdf.set_geometry("geometry").set_crs(crs)
    return _atomic_write(gdf, target_uri, fs, GEOPARQUET_KWARGS)


def write_parquet(df: pd.DataFrame, target_uri: str, *, fs) -> str:
    """Plain DataFrame → Parquet (webfiles, non-spatial ArcGIS tables)."""
    return _atomic_write(df, target_uri, fs, PARQUET_KWARGS)


def _atomic_write(frame, target_uri: str, fs, kwargs) -> str:
    tmp_uri = f"{target_uri}.tmp-{uuid4().hex[:8]}"
    frame.to_parquet(tmp_uri, filesystem=fs, **kwargs)
    try:
        _disable_caching(fs, tmp_uri)
        fs.mv(tmp_uri, target_uri)
    except Exception:
        fs.rm(tmp_uri, recursive=False)
        raise
    return target_uri


def _disable_caching(fs, uri: str) -> None:
    """Targets are overwritten in place, and GCS caches publicly readable objects
    for an hour by default, so a dbt build right after an ingest could read the
    previous snapshot. Set before the rename so the target never exists without it.
    Memory and local filesystems have no such metadata.
    """
    if hasattr(fs, "setxattrs"):
        fs.setxattrs(uri, fixed_key_metadata={"cache_control": "no-cache"})
