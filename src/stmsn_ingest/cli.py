"""Entry point: stmsn-ingest arcgis|webfiles|census|run|validate-dbt [flags].

The only place env vars are read; everything below takes explicit bucket/fs.
"""

import argparse
import os
import tempfile

from stmsn_ingest.config import load_census_api_key, load_settings

PIPELINE_DEFAULT_CONFIG = {
    "arcgis": "config/arcgis_datasets.yaml",
    "webfiles": "config/webfiles_datasets.yaml",
    "census": "config/census_datasets.yaml",
}


def _add_dbt_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--dbt-project",
        default=os.environ.get("STMSN_DBT_PROJECT"),
        help="Read configuration from this dbt project's sources instead of --config",
    )
    parser.add_argument(
        "--dbt-profiles-dir", default=os.environ.get("STMSN_DBT_PROFILES_DIR")
    )
    parser.add_argument(
        "--no-dbt-parse",
        action="store_true",
        help="Reuse the existing target/manifest.json instead of running dbt parse",
    )


def _add_common(parser: argparse.ArgumentParser, default_config: str) -> None:
    parser.add_argument("--config", help=f"Config YAML (default: {default_config})")
    parser.add_argument("--datasets", nargs="+", help="Subset of dataset names to run")
    parser.add_argument(
        "--select", help="dbt-style tag selector, e.g. tag:monthly (requires --dbt-project)"
    )
    _add_dbt_args(parser)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Write a 1000-row sample (census: every row) to a local directory; "
        "no GCS, no catalog",
    )
    parser.add_argument(
        "--local-dir", help="Output directory for --dry-run (default: a temp dir)"
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="stmsn-ingest")
    sub = parser.add_subparsers(dest="command", required=True)

    arcgis = sub.add_parser("arcgis", help="Ingest ArcGIS layers to GeoParquet")
    _add_common(arcgis, PIPELINE_DEFAULT_CONFIG["arcgis"])
    arcgis.add_argument("--skip-validation", action="store_true")

    webfiles = sub.add_parser("webfiles", help="Ingest web-published files to Parquet")
    _add_common(webfiles, PIPELINE_DEFAULT_CONFIG["webfiles"])
    webfiles.add_argument(
        "--force", action="store_true", help="Ignore load history; reload everything"
    )
    webfiles.add_argument(
        "--url", help="Bypass discovery and load this URL (requires --datasets)"
    )

    census = sub.add_parser(
        "census", help="Ingest census estimates, counts and boundaries (needs CENSUS_API_KEY)"
    )
    _add_common(census, PIPELINE_DEFAULT_CONFIG["census"])
    census.add_argument(
        "--force", action="store_true", help="Reload vintages already in load history"
    )

    run = sub.add_parser(
        "run", help="Run every pipeline a tag selector touches, from dbt sources"
    )
    run.add_argument("--select", required=True, help="dbt-style tag selector, e.g. tag:monthly")
    run.add_argument("--datasets", nargs="+")
    _add_dbt_args(run)
    run.add_argument("--skip-validation", action="store_true")
    run.add_argument("--force", action="store_true")
    run.add_argument("--dry-run", action="store_true")
    run.add_argument("--local-dir")

    validate = sub.add_parser(
        "validate-dbt", help="Check a dbt project's ingest metadata and paths"
    )
    _add_dbt_args(validate)
    validate.add_argument(
        "--bucket",
        default=os.environ.get("STMSN_BUCKET"),
        help="Bucket the paths are checked against (default: $STMSN_BUCKET)",
    )
    return parser


def _load_manifest(args) -> dict:
    from stmsn_ingest.dbt_sources import load_manifest

    return load_manifest(
        args.dbt_project,
        profiles_dir=args.dbt_profiles_dir,
        refresh=not args.no_dbt_parse,
    )


def _pipeline_config(args, pipeline: str, manifest=None):
    """Either a dbt-derived config dict or a config file path."""
    if args.dbt_project:
        from stmsn_ingest.dbt_sources import to_config

        manifest = manifest if manifest is not None else _load_manifest(args)
        return to_config(manifest, pipeline, selector=getattr(args, "select", None))
    return args.config or PIPELINE_DEFAULT_CONFIG[pipeline]


def _validate_dbt(args) -> int:
    from stmsn_ingest.dbt_sources import check_project

    if not args.dbt_project:
        raise SystemExit("validate-dbt requires --dbt-project (or $STMSN_DBT_PROJECT)")
    if not args.bucket:
        raise SystemExit("validate-dbt requires --bucket (or $STMSN_BUCKET)")
    findings = check_project(_load_manifest(args), args.bucket)
    if not findings:
        print("dbt sources OK")
        return 0
    for finding in findings:
        print(f"- {finding}")
    print(f"\n{len(findings)} finding(s)")
    return 1


def _run_pipeline(pipeline: str, config, args, bucket, fs, catalog, local_dir) -> None:
    if pipeline == "arcgis":
        from stmsn_ingest.pipelines.arcgis import run_pipeline

        run_pipeline(
            config,
            bucket,
            fs,
            dataset_filter=args.datasets,
            skip_validation=getattr(args, "skip_validation", False),
            dry_run=args.dry_run,
            local_dir=local_dir,
            catalog=catalog,
        )
    elif pipeline == "webfiles":
        from stmsn_ingest.pipelines.webfiles import run_pipeline

        run_pipeline(
            config,
            bucket,
            fs,
            catalog=catalog,
            dataset_filter=args.datasets,
            force=getattr(args, "force", False),
            explicit_url=getattr(args, "url", None),
            dry_run=args.dry_run,
            local_dir=local_dir,
        )
    elif pipeline == "census":
        from stmsn_ingest.pipelines.census import run_pipeline

        run_pipeline(
            config,
            bucket,
            fs,
            api_key=load_census_api_key(),
            catalog=catalog,
            dataset_filter=args.datasets,
            force=getattr(args, "force", False),
            dry_run=args.dry_run,
            local_dir=local_dir,
        )
    else:
        raise ValueError(f"unknown pipeline: {pipeline}")


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)

    if args.command == "validate-dbt":
        return _validate_dbt(args)

    if args.command == "webfiles" and args.url and not args.datasets:
        raise SystemExit("--url requires --datasets to identify the dataset")
    if getattr(args, "config", None) and args.dbt_project:
        raise SystemExit("--config and --dbt-project are mutually exclusive")
    if getattr(args, "select", None):
        # Fail on a bad selector before touching env, GCS or the catalog.
        from stmsn_ingest.dbt_sources import SelectorError, parse_selector

        if not args.dbt_project:
            raise SystemExit("--select reads tags from dbt sources; pass --dbt-project")
        try:
            parse_selector(args.select)
        except SelectorError as exc:
            raise SystemExit(str(exc)) from exc

    if args.dry_run:
        from fsspec.implementations.local import LocalFileSystem

        fs = LocalFileSystem()
        bucket = None
        catalog = None
        local_dir = args.local_dir or tempfile.mkdtemp(prefix="stmsn-ingest-dry-run-")
        print(f"Dry run: writing samples to {local_dir}")
    else:
        from stmsn_ingest.catalog import IngestCatalog
        from stmsn_ingest.io.gcs import get_fs

        settings = load_settings()
        fs = get_fs()
        bucket = settings.bucket
        catalog = IngestCatalog()
        local_dir = None

    if args.command == "run":
        from stmsn_ingest.dbt_sources import pipelines_for

        manifest = _load_manifest(args)
        pipelines = pipelines_for(manifest, args.select)
        if not pipelines:
            raise SystemExit(f"{args.select} selects no ingested source")
        print(f"{args.select} -> {', '.join(pipelines)}")
        for pipeline in pipelines:
            config = _pipeline_config(args, pipeline, manifest=manifest)
            _run_pipeline(pipeline, config, args, bucket, fs, catalog, local_dir)
    else:
        config = _pipeline_config(args, args.command)
        _run_pipeline(args.command, config, args, bucket, fs, catalog, local_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
