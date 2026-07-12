"""Entry point: stmsn-ingest arcgis|webfiles [flags].

The only place env vars are read; everything below takes explicit bucket/fs.
"""

import argparse
import tempfile

from stmsn_ingest.config import load_settings


def _add_common(parser: argparse.ArgumentParser, default_config: str) -> None:
    parser.add_argument("--config", default=default_config)
    parser.add_argument("--datasets", nargs="+", help="Subset of dataset names to run")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Write a 1000-row sample to a local directory; no GCS, no catalog",
    )
    parser.add_argument(
        "--local-dir", help="Output directory for --dry-run (default: a temp dir)"
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="stmsn-ingest")
    sub = parser.add_subparsers(dest="command", required=True)

    arcgis = sub.add_parser("arcgis", help="Ingest ArcGIS layers to GeoParquet")
    _add_common(arcgis, "config/arcgis_datasets.yaml")
    arcgis.add_argument("--skip-validation", action="store_true")

    webfiles = sub.add_parser("webfiles", help="Ingest web-published files to Parquet")
    _add_common(webfiles, "config/webfiles_datasets.yaml")
    webfiles.add_argument(
        "--force", action="store_true", help="Ignore load history; reload everything"
    )
    webfiles.add_argument(
        "--url", help="Bypass discovery and load this URL (requires --datasets)"
    )
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)

    if args.command == "webfiles" and args.url and not args.datasets:
        raise SystemExit("--url requires --datasets to identify the dataset")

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

    if args.command == "arcgis":
        from stmsn_ingest.pipelines.arcgis import run_pipeline

        run_pipeline(
            args.config,
            bucket,
            fs,
            dataset_filter=args.datasets,
            skip_validation=args.skip_validation,
            dry_run=args.dry_run,
            local_dir=local_dir,
            catalog=catalog,
        )
    else:
        from stmsn_ingest.pipelines.webfiles import run_pipeline

        run_pipeline(
            args.config,
            bucket,
            fs,
            catalog=catalog,
            dataset_filter=args.datasets,
            force=args.force,
            explicit_url=args.url,
            dry_run=args.dry_run,
            local_dir=local_dir,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
