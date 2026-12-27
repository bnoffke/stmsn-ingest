"""Census pipeline: fetch → check → write → catalog, one vintage at a time.

``year`` in the path is the data vintage, never the run date. As in webfiles, one
catalog session brackets the run and is pushed once at the end.
"""

from dataclasses import dataclass
from typing import Optional

import pandas as pd
import yaml

from stmsn_ingest import layout
from stmsn_ingest.config import ConfigError
from stmsn_ingest.io.writer import write_geoparquet, write_parquet
from stmsn_ingest.sources.census.client import CensusClient, NotPublishedError
from stmsn_ingest.sources.census.config import (
    API_BASE,
    GEO_BASE,
    CensusArea,
    CensusDataset,
)
from stmsn_ingest.sources.census.crosswalk import BLOCK_VARIABLES, build_crosswalk
from stmsn_ingest.sources.census.geography import GeographyClient

SOURCE = "census"
_GEO_KINDS = ("boundaries", "block_relationship")
_TOTAL_POPULATION = {"acs": "B01001_001", "decennial": "P1_001"}


class CensusCheckError(RuntimeError):
    """The fetched data is internally inconsistent; nothing was written for it."""


@dataclass
class _Clients:
    api: CensusClient
    geo: GeographyClient


def load_config(config: str | dict) -> dict:
    """A config file path, or an already-built config dict (from dbt sources)."""
    if isinstance(config, dict):
        return config
    with open(config) as f:
        return yaml.safe_load(f)


def _clients(dataset: CensusDataset, api_key, cache: dict) -> _Clients:
    """Clients are shared by base URL so responses are reused across datasets.

    ``base_url`` overrides the API for keyed kinds and the file server for the
    rest. Crosswalks need both and always use the defaults for files.
    """
    api_base = dataset.base_url if dataset.needs_api_key and dataset.base_url else API_BASE
    geo_base = dataset.base_url if dataset.kind in _GEO_KINDS and dataset.base_url else GEO_BASE
    api = cache.setdefault(("api", api_base), CensusClient(api_key, base_url=api_base))
    geo = cache.setdefault(("geo", geo_base), GeographyClient(base_url=geo_base))
    return _Clients(api, geo)


def _check_rows(dataset: CensusDataset, df: pd.DataFrame) -> None:
    if df.empty:
        raise CensusCheckError(f"{dataset.name}: no rows")
    keys = {
        "boundaries": ["geoid"],
        "block_relationship": ["block_geoid_2010", "block_geoid_2020"],
        "crosswalk": ["source_geoid", "target_geoid"],
    }.get(dataset.kind, ["geoid", "variable"])
    duplicated = int(df.duplicated(keys).sum())
    if duplicated:
        raise CensusCheckError(f"{dataset.name}: {duplicated} duplicate {tuple(keys)} rows")
    if dataset.kind == "acs":
        present = df.groupby("table_id")["estimate"].count()
        empty = sorted(present[present == 0].index)
        if empty:
            raise CensusCheckError(
                f"{dataset.name}: no values at all in {', '.join(empty)}; "
                f"not published for geography {dataset.geography}?"
            )


def _check_county_total(dataset, df, vintage, area, clients: _Clients) -> None:
    """Block groups, tracts and blocks partition the county, so they must sum to it."""
    variable = _TOTAL_POPULATION[dataset.kind]
    column = "estimate" if dataset.kind == "acs" else "value"
    if dataset.geography == "area" or variable not in set(df["variable"]):
        return
    county_only = CensusArea(state=area.state, county=area.county)
    if dataset.kind == "acs":
        county = clients.api.fetch_acs(
            ["B01001"], survey=dataset.survey, vintage=vintage, geography="area", area=county_only
        )
    else:
        county = clients.api.fetch_decennial(
            {"population": variable}, vintage=vintage, geography="area", area=county_only
        )
    expected = county.loc[county["variable"] == variable, column].sum()
    actual = df.loc[df["variable"] == variable, column].sum()
    if actual != expected:
        raise CensusCheckError(
            f"{dataset.name} {vintage}: population sums to {actual:,.0f}, county is {expected:,.0f}"
        )


def _check_geometry(dataset, df, vintage, area, crs, clients: _Clients) -> None:
    """Every ACS area must have a shape in the same vintage, or it cannot be mapped."""
    if dataset.kind != "acs" or dataset.geography not in ("block_group", "tract"):
        return
    shapes = clients.geo.fetch_boundaries(dataset.geography, vintage=vintage, area=area, crs=crs)
    missing = set(df["geoid"]) - set(shapes["geoid"])
    if missing:
        raise CensusCheckError(
            f"{dataset.name} {vintage}: {len(missing)} areas without a boundary, "
            f"e.g. {sorted(missing)[:3]}"
        )


def _fetch(dataset: CensusDataset, vintage: int, area: CensusArea, crs, clients: _Clients):
    """(frame, key-free source URL) for one dataset and vintage."""
    api, geo = clients.api, clients.geo
    if dataset.kind == "acs":
        df = api.fetch_acs(
            dataset.tables_for(vintage),
            survey=dataset.survey,
            vintage=vintage,
            geography=dataset.geography,
            area=area,
        )
        return df, api.dataset_url(vintage, dataset.survey)
    if dataset.kind == "decennial":
        df = api.fetch_decennial(
            dataset.variables, vintage=vintage, geography=dataset.geography, area=area
        )
        return df, api.dataset_url(vintage, "decennial")
    if dataset.kind == "boundaries":
        df = geo.fetch_boundaries(dataset.geography, vintage=vintage, area=area, crs=crs)
        return df, geo.boundary_url(dataset.geography, vintage, area)
    relationship = geo.fetch_block_relationship(area)
    if dataset.kind == "block_relationship":
        return relationship, geo.relationship_url(area)
    blocks = api.fetch_decennial(BLOCK_VARIABLES, vintage=2010, geography="block", area=area)
    df = build_crosswalk(
        relationship, blocks, source=dataset.source_geography, target=dataset.geography
    )
    return df, geo.relationship_url(area)


def _process_dataset(
    dataset: CensusDataset,
    jurisdiction: str,
    area: CensusArea,
    crs: int,
    clients: _Clients,
    bucket: str,
    fs,
    session,
    *,
    force: bool,
    dry_run: bool,
    local_dir: Optional[str],
) -> dict[str, str]:
    name = dataset.name
    loaded = set()
    if session is not None and not force:
        loaded = session.get_loaded_partition_values(
            "year", jurisdiction=jurisdiction, dataset_name=name
        )
    pending = [v for v in sorted(dataset.vintages) if str(v) not in loaded]
    if not pending:
        print(f"{jurisdiction}/{name}: nothing new to load")
        return {}

    written = {}
    for vintage in pending:
        print(f"\n=== {jurisdiction}/{name}: {vintage} ===")
        try:
            df, source_url = _fetch(dataset, vintage, area, crs, clients)
        except NotPublishedError:
            # Only the newest vintage may be missing; an older one is a bug.
            if vintage != max(dataset.vintages):
                raise
            print(f"{vintage} is not published yet; skipping")
            continue
        _check_rows(dataset, df)
        if dataset.kind in _TOTAL_POPULATION:
            _check_county_total(dataset, df, vintage, area, clients)
        _check_geometry(dataset, df, vintage, area, crs, clients)

        if dry_run:
            target = layout.local_partition_path(local_dir, SOURCE, jurisdiction, name, vintage)
            fs.makedirs(target.rsplit("/", 1)[0], exist_ok=True)
        else:
            target = layout.dataset_partition_uri(bucket, SOURCE, jurisdiction, name, vintage)
        if dataset.kind == "boundaries":
            write_geoparquet(df, f"EPSG:{crs}", target, fs=fs)
        else:
            write_parquet(df, target, fs=fs)
        written[f"{name}/{vintage}"] = target
        print(f"Wrote {target} ({len(df)} rows)")

        if session is not None:
            session.record_load(
                dataset_name=name,
                jurisdiction=jurisdiction,
                source_url=source_url,
                filename=source_url.rsplit("/", 1)[-1],
                partition_values={"year": str(vintage)},
                row_count=len(df),
            )
    return written


def run_pipeline(
    config_path: str | dict,
    bucket: str,
    fs,
    *,
    api_key: Optional[str] = None,
    catalog=None,
    dataset_filter: Optional[list[str]] = None,
    force: bool = False,
    dry_run: bool = False,
    local_dir: Optional[str] = None,
) -> dict[str, str]:
    """Run the census pipeline. Returns {"dataset/vintage": written_uri}.

    dry_run writes every row to local_dir (the data is small) and skips the catalog.
    """
    config = load_config(config_path)
    work = []
    for jurisdiction, entry in config["jurisdictions"].items():
        area = CensusArea.model_validate(entry["area"])
        for raw in entry["datasets"]:
            dataset = CensusDataset.model_validate(raw)
            if dataset_filter and dataset.name not in dataset_filter:
                continue
            if dataset.kind in ("acs", "boundaries") and not entry.get("crs"):
                raise ConfigError(f"{jurisdiction}: crs is required for {dataset.name}")
            work.append((jurisdiction, area, entry.get("crs"), dataset))
    if not api_key and any(dataset.needs_api_key for *_, dataset in work):
        raise ConfigError("CENSUS_API_KEY environment variable is required")

    written: dict[str, str] = {}

    def run_all(session):
        cache: dict = {}
        for jurisdiction, area, crs, dataset in work:
            written.update(
                _process_dataset(
                    dataset,
                    jurisdiction,
                    area,
                    crs,
                    _clients(dataset, api_key, cache),
                    bucket,
                    fs,
                    session,
                    force=force,
                    dry_run=dry_run,
                    local_dir=local_dir,
                )
            )

    if dry_run or catalog is None:
        run_all(session=None)
    else:
        with catalog.session() as session:
            run_all(session)
    return written
