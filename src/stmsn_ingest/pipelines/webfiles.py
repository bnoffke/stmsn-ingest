"""Webfiles pipeline: discover → parse → write → catalog.

One catalog session brackets the whole run: history is read at the start and
new load records are pushed once at the end, so a failed run never publishes
partial bookkeeping.
"""

from typing import Optional

import yaml

from stmsn_ingest import layout
from stmsn_ingest.io.writer import write_parquet
from stmsn_ingest.sources.webfiles.client import DiscoveredFile, WebFileClient
from stmsn_ingest.sources.webfiles.parsers import read_file

SOURCE = "webfiles"


def load_config(config: str | dict) -> dict:
    """A config file path, or an already-built config dict (from dbt sources)."""
    if isinstance(config, dict):
        return config
    with open(config) as f:
        return yaml.safe_load(f)


def _target_uri(bucket, jurisdiction, name, partition_values, *, dry_run, local_dir):
    year = partition_values.get("year")
    if year is None:
        raise ValueError(f"No 'year' partition value extracted for {name}")
    if dry_run:
        return layout.local_partition_path(local_dir, SOURCE, jurisdiction, name, year)
    return layout.dataset_partition_uri(bucket, SOURCE, jurisdiction, name, year)


def _process_dataset(
    client: WebFileClient,
    dataset: dict,
    jurisdiction: str,
    bucket: str,
    fs,
    session,
    *,
    force: bool,
    explicit_url: Optional[str],
    dry_run: bool,
    local_dir: Optional[str],
    sample_size: int,
) -> dict[str, str]:
    name = dataset["name"]
    partition_config = dataset.get("partition", [])

    if explicit_url:
        filename = explicit_url.split("/")[-1]
        files = [
            DiscoveredFile(
                url=explicit_url,
                filename=filename,
                partition_values=client._extract_partition_values(filename, partition_config),
            )
        ]
    else:
        skip_values = None
        if session is not None and not force:
            loaded_years = session.get_loaded_partition_values(
                "year", jurisdiction=jurisdiction, dataset_name=name
            )
            skip_values = {"year": loaded_years} if loaded_years else None
        files = client.discover_files(
            dataset["base_url"],
            dataset["url_patterns"],
            partition_config,
            skip_partition_values=skip_values,
        )
        if session is not None and not force:
            loaded = session.loaded_urls(jurisdiction=jurisdiction, dataset_name=name)
            files = [f for f in files if f.url not in loaded]

    if not files:
        print(f"{jurisdiction}/{name}: nothing new to load")
        return {}

    read_kwargs = dict(dataset.get("excel", {}))
    written = {}
    for f in files:
        print(f"\n=== {jurisdiction}/{name}: {f.filename} ===")
        local_path, file_hash = client.download_file(f.url)
        df, row_count = read_file(local_path, file_type=dataset.get("file_type"), **read_kwargs)
        if dry_run and len(df) > sample_size:
            df = df.head(sample_size)

        target = _target_uri(
            bucket, jurisdiction, name, f.partition_values, dry_run=dry_run, local_dir=local_dir
        )
        if dry_run:
            fs.makedirs(target.rsplit("/", 1)[0], exist_ok=True)
        written[f.url] = write_parquet(df, target, fs=fs)
        print(f"Wrote {written[f.url]} ({len(df)} rows)")

        if session is not None:
            session.record_load(
                dataset_name=name,
                jurisdiction=jurisdiction,
                source_url=f.url,
                filename=f.filename,
                partition_values=f.partition_values,
                row_count=row_count,
                file_hash=file_hash,
            )
    return written


def run_pipeline(
    config_path: str | dict,
    bucket: str,
    fs,
    *,
    catalog=None,
    dataset_filter: Optional[list[str]] = None,
    force: bool = False,
    explicit_url: Optional[str] = None,
    dry_run: bool = False,
    local_dir: Optional[str] = None,
    sample_size: int = 1000,
) -> dict[str, str]:
    """Run the webfiles pipeline. Returns {source_url: written_uri}.

    dry_run writes samples to local_dir and skips the catalog entirely.
    """
    config = load_config(config_path)
    written: dict[str, str] = {}

    def run_all(session):
        with WebFileClient() as client:
            for jurisdiction, jur_config in config["jurisdictions"].items():
                for dataset in jur_config["datasets"]:
                    if dataset_filter and dataset["name"] not in dataset_filter:
                        continue
                    written.update(
                        _process_dataset(
                            client,
                            dataset,
                            jurisdiction,
                            bucket,
                            fs,
                            session,
                            force=force,
                            explicit_url=explicit_url,
                            dry_run=dry_run,
                            local_dir=local_dir,
                            sample_size=sample_size,
                        )
                    )

    if dry_run or catalog is None:
        run_all(session=None)
    else:
        with catalog.session() as session:
            run_all(session)
    return written
