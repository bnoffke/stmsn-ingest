"""ArcGIS pipeline: iterate → validate → write.

Orchestration only — fetching lives in sources.arcgis, validation in
validation/, writing in io/. Bucket and filesystem are explicit parameters so
tests run this exact code against an ephemeral bucket.
"""

from datetime import datetime
from typing import Optional

import pandas as pd
import yaml

from stmsn_ingest import layout
from stmsn_ingest.io.writer import write_geoparquet, write_parquet
from stmsn_ingest.naming import normalize_identifier
from stmsn_ingest.sources.arcgis.client import ArcGISClient
from stmsn_ingest.validation.metrics import MetricConfig, MetricsAccumulator
from stmsn_ingest.validation.validator import DataValidator, ValidationError

SOURCE = "arcgis"


def load_config(config: str | dict) -> dict:
    """A config file path, or an already-built config dict (from dbt sources)."""
    if isinstance(config, dict):
        return config
    with open(config) as f:
        return yaml.safe_load(f)


def _metric_configs(dataset: dict) -> list[dict]:
    validation = dataset.get("validation") or {}
    if not validation.get("enabled"):
        return []
    tolerance = validation.get("tolerance_percent")
    configs = []
    for m in validation.get("metrics", []):
        configs.append(
            {
                "name": m["parquet_column"],
                "aggregate": m["aggregate"],
                "parquet_column": m["parquet_column"],
                "api_field": m["api_field"],
                "tolerance_percent": m.get("tolerance_percent", tolerance),
            }
        )
    return configs


def _normalize_records(records: list[dict]) -> list[dict]:
    return [{normalize_identifier(k): v for k, v in rec.items()} for rec in records]


def run_pipeline(
    config_path: str | dict,
    bucket: str,
    fs,
    *,
    dataset_filter: Optional[list[str]] = None,
    skip_validation: bool = False,
    dry_run: bool = False,
    local_dir: Optional[str] = None,
    sample_size: int = 1000,
    year: Optional[int] = None,
    catalog=None,
) -> dict[str, str]:
    """Run the ArcGIS pipeline. Returns {dataset_name: written_uri}.

    dry_run writes a sample to local_dir and skips validation/catalog.
    Raises ValidationError if any enabled validation fails (nothing written).
    """
    config = load_config(config_path)
    year = year or datetime.now().year
    written: dict[str, str] = {}

    for jurisdiction, jur_config in config["jurisdictions"].items():
        crs = jur_config.get("crs")
        for dataset in jur_config["datasets"]:
            name = dataset["name"]
            if dataset_filter and name not in dataset_filter:
                continue

            print(f"\n=== {jurisdiction}/{name} ===")
            metric_configs = _metric_configs(dataset)
            accumulator = MetricsAccumulator(
                metric_configs=[
                    MetricConfig(
                        name=m["name"], aggregate=m["aggregate"], api_field=m["api_field"]
                    )
                    for m in metric_configs
                ]
            )

            client = ArcGISClient(dataset["layer_url"], output_crs=crs)
            records = list(
                client.fetch_features(
                    name,
                    max_records=sample_size if dry_run else None,
                    metrics_accumulator=accumulator,
                )
            )
            if not records:
                print(f"No records for {name}; skipping")
                continue

            validate = not (skip_validation or dry_run) and bool(metric_configs)
            results = []
            if validate:
                validator = DataValidator(bucket, fs=fs, source=SOURCE)
                passed, results = validator.validate_dataset(
                    jurisdiction, name, accumulator.get_results(), metric_configs
                )
                if not passed:
                    raise ValidationError(name, results)

            records = _normalize_records(records)
            if dry_run:
                target = layout.local_partition_path(local_dir, SOURCE, jurisdiction, name, year)
                fs.makedirs(target.rsplit("/", 1)[0], exist_ok=True)
            else:
                target = layout.dataset_partition_uri(bucket, SOURCE, jurisdiction, name, year)

            if dataset.get("non_spatial"):
                df = pd.DataFrame(records).drop(columns=["geometry"], errors="ignore")
                written[name] = write_parquet(df, target, fs=fs)
            else:
                written[name] = write_geoparquet(records, f"EPSG:{crs}", target, fs=fs)
            print(f"Wrote {written[name]}")

            if catalog is not None and results:
                with catalog.session() as s:
                    s.record_validation(name, jurisdiction, results)

    return written
