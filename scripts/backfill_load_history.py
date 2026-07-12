"""One-time backfill: synthesize lake.ingest.load_history from the webfiles
parquet already in the bronze bucket, so the first stmsn-ingest run doesn't
re-download years that were already loaded by stmsn-dlt.

Scans both layouts:
  - old (stmsn-dlt):  gs://{bucket}/webfiles/{jurisdiction}/{dataset}/year=*/*.parquet
  - new (layout.py):  gs://{bucket}/bronze/webfiles/{jurisdiction}/{dataset}/year=*/*.parquet

For each (jurisdiction, dataset, year) found, one history row is created with
the real row count (counted from the parquet) and a source URL reconstructed
from the dataset's first url_pattern. loaded_at marks the backfill time; the
original load dates are not recoverable from the data files.

Usage:
    uv run python scripts/backfill_load_history.py --bucket <bronze-bucket>            # dry run
    uv run python scripts/backfill_load_history.py --bucket <bronze-bucket> --execute  # write to catalog
"""

import argparse
import os
import re
from urllib.parse import urljoin

import duckdb
import yaml

ROOTS = ("webfiles", "bronze/webfiles")


def build_records(fs, bucket: str, config: dict) -> list[dict]:
    """Discover (jurisdiction, dataset, year) partitions in bronze and build
    synthetic load-history rows."""
    conn = duckdb.connect(":memory:")
    hmac_key, hmac_secret = os.environ.get("GCS_KEY"), os.environ.get("GCS_SECRET")
    if hmac_key and hmac_secret and "gs" in fs.protocol:
        # ADC here can list but not read objects; the HMAC keys (issued to the
        # duckdb-reader SA) can read, via DuckDB httpfs' S3-interop GCS support.
        conn.execute("INSTALL httpfs; LOAD httpfs;")
        conn.execute(
            "CREATE SECRET gcs_hmac (TYPE GCS, KEY_ID $key, SECRET $secret)",
            {"key": hmac_key, "secret": hmac_secret},
        )
    else:
        conn.register_filesystem(fs)

    records = []
    seen = set()  # (jurisdiction, dataset, year) — old layout wins over new
    _warned = set()
    for root in ROOTS:
        for key in sorted(fs.glob(f"{bucket}/{root}/*/*/year=*/*.parquet")):
            rel = key.split(f"{root}/", 1)[1]
            m = re.match(r"([^/]+)/([^/]+)/year=(\d{4})/", rel)
            if not m:
                print(f"skip (unrecognized path): {key}")
                continue
            jurisdiction, dataset, year = m.groups()
            if (jurisdiction, dataset, year) in seen:
                continue
            seen.add((jurisdiction, dataset, year))

            dataset_config = _find_dataset(config, jurisdiction, dataset)
            if dataset_config is None:
                if (jurisdiction, dataset) not in _warned:
                    _warned.add((jurisdiction, dataset))
                    print(f"skip (not in config): {jurisdiction}/{dataset}")
                continue

            glob = fs.unstrip_protocol(
                f"{bucket}/{root}/{jurisdiction}/{dataset}/year={year}/*.parquet"
            )
            row_count = conn.execute(
                f"SELECT count(*) FROM read_parquet('{glob}')"
            ).fetchone()[0]

            pattern = dataset_config["url_patterns"][0]
            filename = pattern.format(year=year, month="01")
            records.append(
                {
                    "dataset_name": dataset,
                    "jurisdiction": jurisdiction,
                    "source_url": urljoin(dataset_config["base_url"], filename),
                    "filename": filename,
                    "partition_values": {"year": year},
                    "row_count": row_count,
                }
            )
    return records


def _find_dataset(config: dict, jurisdiction: str, dataset: str) -> dict | None:
    datasets = config["jurisdictions"].get(jurisdiction, {}).get("datasets", [])
    return next((d for d in datasets if d["name"] == dataset), None)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", required=True, help="Bronze bucket to scan")
    parser.add_argument("--config", default="config/webfiles_datasets.yaml")
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Write the rows to the shared catalog (default: print only)",
    )
    args = parser.parse_args()

    from stmsn_ingest.io.gcs import get_fs

    with open(args.config) as f:
        config = yaml.safe_load(f)

    records = build_records(get_fs(), args.bucket, config)
    if not records:
        print("Nothing found to backfill.")
        return 0

    for r in records:
        print(
            f"{r['jurisdiction']}/{r['dataset_name']} year={r['partition_values']['year']}"
            f" rows={r['row_count']} url={r['source_url']}"
        )

    if not args.execute:
        print(f"\nDry run: {len(records)} rows NOT written. Re-run with --execute.")
        return 0

    from stmsn_ingest.catalog import IngestCatalog

    catalog = IngestCatalog()
    with catalog.session() as s:
        already = s.loaded_urls()
        skipped = 0
        for r in records:
            if r["source_url"] in already:
                skipped += 1
                continue
            s.record_load(**r)
    print(f"\nWrote {len(records) - skipped} rows ({skipped} already present).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
