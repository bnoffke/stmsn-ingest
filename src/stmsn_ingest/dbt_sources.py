"""Read ingestion configuration from a dbt project's sources.

dbt is the authoring surface: endpoints, dataset names and per-pipeline options
are documented once in ``models/**/*.yml`` and read from the resolved
``target/manifest.json``. dbt validates the shape of its own source properties
and *nothing* inside ``meta``, so every ``meta.ingest`` block is validated here.

The output of :func:`to_config` is the same ``{"jurisdictions": ...}`` dict the
pipelines have always consumed, so this module plugs in behind the existing
contract rather than changing it.
"""

import json
import re
import subprocess
from pathlib import Path
from typing import Any, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from stmsn_ingest.config import ConfigError
from stmsn_ingest.sources.census.config import CensusArea, CensusOptions

#: Source ``loader:`` value -> pipeline name. A source whose loader is absent or
#: unrecognized is invisible to this library, which is how the dbt project's
#: other sources (assessor, backfill, legacy, route-traffic) opt out.
LOADERS = {
    "stmsn-ingest.arcgis": "arcgis",
    "stmsn-ingest.webfiles": "webfiles",
    "stmsn-ingest.census": "census",
}


# --------------------------------------------------------------------------
# meta.ingest schemas — dbt validates none of this, so we do
# --------------------------------------------------------------------------


class _Strict(BaseModel):
    """Reject unknown keys: a typo'd meta key must fail loudly, not silently
    disable the feature it was meant to configure."""

    model_config = ConfigDict(extra="forbid")


class MetricMeta(_Strict):
    aggregate: Literal["sum", "avg", "min", "max", "count"]
    api_field: str
    tolerance_percent: Optional[float] = None


class ValidationMeta(_Strict):
    enabled: bool = False
    tolerance_percent: Optional[float] = None


class PartitionSpec(_Strict):
    field: str
    source: str = "filename"
    pattern: str


class ExcelSpec(_Strict):
    sheet: int | str = 0
    header_detection: int | str = "auto"


class ArcgisIngestMeta(_Strict):
    dataset: str
    jurisdiction: Optional[str] = None
    non_spatial: bool = False
    validation: ValidationMeta = Field(default_factory=ValidationMeta)


class WebfilesIngestMeta(_Strict):
    dataset: str
    jurisdiction: Optional[str] = None
    file_type: str
    url_patterns: list[str] = Field(min_length=1)
    partition: list[PartitionSpec] = Field(default_factory=list)
    excel: Optional[ExcelSpec] = None


class CensusIngestMeta(CensusOptions):
    """The YAML config's own schema, plus the keys every ``meta.ingest`` has."""

    dataset: str
    jurisdiction: Optional[str] = None


INGEST_META = {
    "arcgis": ArcgisIngestMeta,
    "webfiles": WebfilesIngestMeta,
    "census": CensusIngestMeta,
}


# --------------------------------------------------------------------------
# selectors — dbt's `tag:` syntax, and deliberately nothing else
# --------------------------------------------------------------------------


class SelectorError(ConfigError):
    pass


_TAG_SELECTOR = re.compile(r"^tag:([A-Za-z0-9_.\-]+)$")


def parse_selector(selector: str) -> str:
    """Return the tag named by a dbt-style ``tag:<name>`` selector.

    Only ``tag:`` is supported. dbt's wider grammar (graph operators, unions,
    ``source:``/``path:``/``state:`` methods) is rejected rather than
    reimplemented, so a selector never means one thing to the ingestion and
    another to ``dbt build``.
    """
    match = _TAG_SELECTOR.match(selector.strip())
    if not match:
        raise SelectorError(
            f"only `tag:<name>` selectors are supported for ingestion, got {selector!r}"
        )
    return match.group(1)


# --------------------------------------------------------------------------
# manifest access
# --------------------------------------------------------------------------


def load_manifest(
    project_dir: str, profiles_dir: Optional[str] = None, refresh: bool = True
) -> dict:
    """Parse the dbt project and return its manifest.

    ``dbt parse`` resolves Jinja, vars and config inheritance without
    connecting to the warehouse. ``refresh=False`` reuses an existing manifest.
    """
    manifest_path = Path(project_dir) / "target" / "manifest.json"
    if refresh:
        cmd = ["dbt", "parse", "--project-dir", str(project_dir)]
        if profiles_dir:
            cmd += ["--profiles-dir", profiles_dir]
        try:
            subprocess.run(cmd, check=True)
        except FileNotFoundError as exc:
            raise ConfigError(
                "dbt is not on PATH; run from the dbt project's environment "
                "or pass --no-dbt-parse to reuse an existing manifest"
            ) from exc
        except subprocess.CalledProcessError as exc:
            raise ConfigError(
                f"`{' '.join(cmd)}` failed (exit {exc.returncode}); "
                "fix the dbt project or pass --no-dbt-parse"
            ) from exc
    if not manifest_path.exists():
        raise ConfigError(
            f"no dbt manifest at {manifest_path}; run without --no-dbt-parse to build one"
        )
    with open(manifest_path) as f:
        return json.load(f)


def jurisdiction_for(node: dict) -> str:
    """Jurisdiction from the sources filename: models/bronze/madison.yml -> madison.

    An explicit ``meta.ingest.jurisdiction`` wins.
    """
    explicit = (node.get("meta") or {}).get("ingest", {}).get("jurisdiction")
    return explicit or Path(node["original_file_path"]).stem


def _pipeline_for(node: dict) -> Optional[str]:
    return LOADERS.get(node.get("loader") or "")


def select(
    manifest: dict,
    pipeline: Optional[str] = None,
    selector: Optional[str] = None,
) -> list[dict]:
    """Source-table nodes this library is responsible for.

    Manifest source nodes are per-table and each carries its parent source's
    ``loader`` alongside its own resolved ``tags``, so both filters apply to one
    flat list. With only ``selector`` given, the result spans every pipeline.
    """
    tag = parse_selector(selector) if selector else None
    nodes = []
    for node in manifest.get("sources", {}).values():
        node_pipeline = _pipeline_for(node)
        if node_pipeline is None:
            continue
        if pipeline and node_pipeline != pipeline:
            continue
        if not node.get("config", {}).get("enabled", True):
            continue
        if tag and tag not in (node.get("tags") or []):
            continue
        nodes.append(node)
    return nodes


def pipelines_for(manifest: dict, selector: Optional[str] = None) -> list[str]:
    """Distinct pipelines a selector touches, so a caller can run the right ones
    without being told which."""
    found = {_pipeline_for(n) for n in select(manifest, selector=selector)}
    return [p for p in ("arcgis", "webfiles", "census") if p in found]


# --------------------------------------------------------------------------
# manifest -> the config dict the pipelines already consume
# --------------------------------------------------------------------------


def _node_id(node: dict) -> str:
    return f"{node['source_name']}.{node['name']}"


def _ingest_meta(node: dict, pipeline: str) -> Any:
    raw = (node.get("meta") or {}).get("ingest")
    if raw is None:
        raise ConfigError(f"{_node_id(node)}: meta.ingest is required for an ingested source")
    try:
        return INGEST_META[pipeline].model_validate(raw)
    except ValidationError as exc:
        raise ConfigError(f"{_node_id(node)}: invalid meta.ingest\n{exc}") from exc


def _metrics(node: dict) -> list[dict]:
    """Validation metrics, assembled from the columns they aggregate."""
    metrics = []
    for column in (node.get("columns") or {}).values():
        raw = (column.get("meta") or {}).get("ingest", {}).get("metric")
        if raw is None:
            continue
        try:
            metric = MetricMeta.model_validate(raw)
        except ValidationError as exc:
            raise ConfigError(
                f"{_node_id(node)}.{column['name']}: invalid meta.ingest.metric\n{exc}"
            ) from exc
        entry = {
            "parquet_column": column["name"],
            "aggregate": metric.aggregate,
            "api_field": metric.api_field,
        }
        if metric.tolerance_percent is not None:
            entry["tolerance_percent"] = metric.tolerance_percent
        metrics.append(entry)
    return metrics


def _endpoint(node: dict) -> str:
    endpoint = (node.get("meta") or {}).get("endpoint")
    if not endpoint:
        raise ConfigError(f"{_node_id(node)}: meta.endpoint is required")
    return endpoint


def _arcgis_dataset(node: dict) -> dict:
    meta = _ingest_meta(node, "arcgis")
    dataset: dict[str, Any] = {
        "name": meta.dataset,
        "layer_url": _endpoint(node),
        "description": node.get("description") or "",
    }
    if meta.non_spatial:
        dataset["non_spatial"] = True
    metrics = _metrics(node)
    if meta.validation.enabled:
        if not metrics:
            raise ConfigError(
                f"{_node_id(node)}: validation.enabled but no column carries meta.ingest.metric"
            )
        dataset["validation"] = {
            "enabled": True,
            "tolerance_percent": meta.validation.tolerance_percent,
            "metrics": metrics,
        }
    return dataset


def _webfiles_dataset(node: dict) -> dict:
    meta = _ingest_meta(node, "webfiles")
    dataset: dict[str, Any] = {
        "name": meta.dataset,
        "description": node.get("description") or "",
        "base_url": _endpoint(node),
        "file_type": meta.file_type,
        "url_patterns": meta.url_patterns,
        "partition": [p.model_dump() for p in meta.partition],
    }
    if meta.excel is not None:
        dataset["excel"] = meta.excel.model_dump()
    return dataset


def _census_dataset(node: dict) -> dict:
    meta = _ingest_meta(node, "census")
    return {
        "name": meta.dataset,
        "description": node.get("description") or "",
        "base_url": _endpoint(node),
        **meta.model_dump(exclude={"dataset", "jurisdiction"}, exclude_none=True),
    }


_BUILDERS = {
    "arcgis": _arcgis_dataset,
    "webfiles": _webfiles_dataset,
    "census": _census_dataset,
}


def _census_area(node: dict) -> dict:
    """FIPS codes, declared once as ``meta.area`` on the source."""
    raw = (node.get("source_meta") or {}).get("area")
    if raw is None:
        raise ConfigError(f"{_node_id(node)}: the source needs meta.area (state, county, places)")
    try:
        return CensusArea.model_validate(raw).model_dump()
    except ValidationError as exc:
        raise ConfigError(f"{_node_id(node)}: invalid meta.area\n{exc}") from exc


def _crs_for(node: dict) -> Optional[int]:
    """CRS is a jurisdiction-level default, declared once in the source's meta."""
    source_meta = node.get("source_meta") or {}
    return source_meta.get("crs")


def to_config(
    manifest: dict, pipeline: str, selector: Optional[str] = None
) -> dict:
    """The ``{"jurisdictions": ...}`` dict the pipelines consume."""
    build = _BUILDERS[pipeline]
    jurisdictions: dict[str, dict] = {}
    for node in select(manifest, pipeline=pipeline, selector=selector):
        jurisdiction = jurisdiction_for(node)
        entry = jurisdictions.setdefault(jurisdiction, {"datasets": []})
        crs = _crs_for(node)
        if crs is not None:
            entry["crs"] = crs
        if pipeline == "census":
            entry["area"] = _census_area(node)
        entry["datasets"].append(build(node))
    return {"jurisdictions": jurisdictions}


# --------------------------------------------------------------------------
# validation of the dbt project itself
# --------------------------------------------------------------------------

_QUOTED_URI = re.compile(r"['\"](gs://[^'\"]+)['\"]")


def external_uri(external_location: str) -> Optional[str]:
    """The gs:// URI inside an ``external_location``.

    dbt-duckdb accepts either a bare path or a full ``read_parquet('gs://…',
    union_by_name=True)`` expression; both name the same objects.
    """
    if not external_location:
        return None
    location = external_location.strip()
    if location.startswith("gs://"):
        return location
    match = _QUOTED_URI.search(location)
    return match.group(1) if match else None


def _glob_prefix(uri: str) -> str:
    """The dataset directory both sides must agree on.

    Everything from the first wildcard is dropped, along with a trailing
    partition segment: dbt globs the dataset with ``**/*.parquet`` while
    ``layout`` names the partition (``year=*``), and both mean the same dataset.
    """
    prefix = uri.split("*", 1)[0].rstrip("/")
    head, _, tail = prefix.rpartition("/")
    return head if "=" in tail else prefix


def check_project(manifest: dict, bucket: str) -> list[str]:
    """Validate every ingested source table. Returns human-readable findings.

    dbt's ``external_location`` is authoritative: a mismatch means the ingestion
    would write where dbt is not reading, which is the drift `layout.py` exists
    to prevent.
    """
    from stmsn_ingest import layout

    findings: list[str] = []
    for node in select(manifest):
        pipeline = _pipeline_for(node)
        node_id = _node_id(node)
        try:
            _BUILDERS[pipeline](node)
            if pipeline == "census":
                _census_area(node)
            meta = _ingest_meta(node, pipeline)
        except ConfigError as exc:
            findings.append(str(exc))
            continue

        if not node.get("tags"):
            findings.append(
                f"{node_id}: no tags — no `tag:` selector will ever pick this up"
            )

        location = (node.get("config") or {}).get("external_location") or ""
        uri = external_uri(location)
        if uri is None:
            findings.append(f"{node_id}: no gs:// URI in external_location {location!r}")
            continue
        expected = layout.dataset_glob(
            bucket, node["source_name"], jurisdiction_for(node), meta.dataset
        )
        if _glob_prefix(uri) != _glob_prefix(expected):
            findings.append(
                f"{node_id}: external_location reads {_glob_prefix(uri)} "
                f"but ingestion writes {_glob_prefix(expected)}"
            )
    return findings
