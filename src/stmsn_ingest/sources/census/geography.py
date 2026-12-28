"""Census boundary and block relationship files (no API key involved).

Boundaries are the 1:500,000 cartographic files, clipped to the shoreline so
lakes do not distort maps. They are read as shapefiles rather than through
``ArcGISClient``, which treats every ring after the first as a hole and so
corrupts multi-part shapes such as Madison's city limits.

Blocks have no cartographic file, so they come from the full-detail 2020
redistricting shapefile of the county and are not clipped to the shoreline.
"""

import io
import time
import zipfile

import geopandas as gpd
import pandas as pd
import requests

from stmsn_ingest.config import ConfigError
from stmsn_ingest.sources.census.client import CensusApiError, NotPublishedError
from stmsn_ingest.sources.census.config import GEO_BASE, CensusArea

_LAYERS = {"block_group": "bg", "tract": "tract", "place": "place"}
#: The county block files sit in folders named after the state.
_BLOCK_STATE_DIRS = {"55": "55_WISCONSIN"}
#: Places are kept when at least this share of their area is inside the county.
PLACE_MIN_SHARE = 0.01

RELATIONSHIP_COLUMNS = [
    "block_geoid_2010",
    "block_geoid_2020",
    "land_sqm_2010",
    "land_sqm_2020",
    "land_sqm_shared",
    "water_sqm_shared",
]


class GeographyClient:
    def __init__(
        self,
        *,
        base_url: str = GEO_BASE,
        max_retries: int = 4,
        retry_delay: float = 1.0,
        timeout: float = 120,
    ):
        self.base_url = base_url.rstrip("/")
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self.timeout = timeout
        self._cache: dict[str, bytes] = {}

    def boundary_url(self, geography: str, vintage: int, area: CensusArea) -> str:
        if geography == "block":
            return self._block_url(area)
        layer = _LAYERS[geography]
        return f"{self.base_url}/tiger/GENZ{vintage}/shp/cb_{vintage}_{area.state}_{layer}_500k.zip"

    def _block_url(self, area: CensusArea) -> str:
        folder = _BLOCK_STATE_DIRS.get(area.state)
        if folder is None:
            raise ConfigError(f"no block file folder known for state {area.state}")
        county = area.state + area.county
        return (
            f"{self.base_url}/tiger/TIGER2020PL/STATE/{folder}/{county}"
            f"/tl_2020_{county}_tabblock20.zip"
        )

    def relationship_url(self, area: CensusArea) -> str:
        return (
            f"{self.base_url}/docs/maps-data/data/rel2020/t10t20/TAB2010_TAB2020_ST{area.state}.zip"
        )

    def _download(self, url: str) -> bytes:
        if url in self._cache:
            return self._cache[url]
        problem = "no attempt made"
        for attempt in range(self.max_retries):
            if attempt:
                time.sleep(self.retry_delay * 2 ** (attempt - 1))
            try:
                response = requests.get(url, timeout=self.timeout)
            except requests.RequestException as exc:
                problem = str(exc)
                continue
            if response.status_code == 404:
                raise NotPublishedError(f"404 from {url}")
            if response.status_code == 200 and zipfile.is_zipfile(io.BytesIO(response.content)):
                self._cache[url] = response.content
                return response.content
            problem = f"HTTP {response.status_code}, or not a ZIP file"
        raise CensusApiError(f"{problem} after {self.max_retries} attempts: {url}")

    def _read_layer(self, geography: str, vintage: int, area: CensusArea) -> gpd.GeoDataFrame:
        return gpd.read_file(io.BytesIO(self._download(self.boundary_url(geography, vintage, area))))

    def fetch_boundaries(
        self, geography: str, *, vintage: int, area: CensusArea, crs: int
    ) -> gpd.GeoDataFrame:
        raw = self._read_layer(geography, vintage, area).to_crs(epsg=crs)
        if geography == "block":
            # Block columns carry a 20 suffix: GEOID20, COUNTYFP20, ...
            raw = raw.rename(columns=lambda name: name.removesuffix("20"))
        if geography == "place":
            tracts = self._read_layer("tract", vintage, area).to_crs(epsg=crs)
            county = tracts[tracts["COUNTYFP"] == area.county].union_all()
            raw = raw[raw.intersects(county)]
            share = raw.intersection(county).area / raw.area
            raw = raw[share >= PLACE_MIN_SHARE]
        else:
            raw = raw[raw["COUNTYFP"] == area.county]
        # AFFGEOID was renamed GEOIDFQ in later vintages; GEOID exists in all.
        return gpd.GeoDataFrame(
            {
                "geoid": raw["GEOID"].astype("string"),
                "name": raw["NAME"].astype("string"),
                "geography": pd.Series(geography, index=raw.index, dtype="string"),
                "land_sqm": raw["ALAND"].astype("int64"),
                "water_sqm": raw["AWATER"].astype("int64"),
            },
            geometry=raw.geometry,
            crs=raw.crs,
        ).reset_index(drop=True)

    def fetch_block_relationship(self, area: CensusArea) -> pd.DataFrame:
        """Every 2010-2020 block overlap touching the county in either year."""
        with zipfile.ZipFile(io.BytesIO(self._download(self.relationship_url(area)))) as archive:
            with archive.open(archive.namelist()[0]) as handle:
                raw = pd.read_csv(handle, sep="|", dtype=str, encoding="utf-8-sig")
        for year in (2010, 2020):
            raw[f"geoid_{year}"] = (
                raw[f"STATE_{year}"]
                + raw[f"COUNTY_{year}"]
                + raw[f"TRACT_{year}"]
                + raw[f"BLK_{year}"]
            )
        county = area.state + area.county
        inside = raw["geoid_2010"].str.startswith(county) | raw["geoid_2020"].str.startswith(county)
        raw = raw[inside]
        result = pd.DataFrame(
            {
                "block_geoid_2010": raw["geoid_2010"].astype("string"),
                "block_geoid_2020": raw["geoid_2020"].astype("string"),
                "land_sqm_2010": raw["AREALAND_2010"].astype("int64"),
                "land_sqm_2020": raw["AREALAND_2020"].astype("int64"),
                "land_sqm_shared": raw["AREALAND_INT"].astype("int64"),
                "water_sqm_shared": raw["AREAWATER_INT"].astype("int64"),
            }
        )
        return result[RELATIONSHIP_COLUMNS].reset_index(drop=True)
