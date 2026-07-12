# stmsn-ingest

Ingestion pipelines for Strong Towns Madison data analysis. Two sources
(ArcGIS REST layers, web-published files) feed one shared core: GeoParquet 1.1
writes (zstd, covering bbox) to GCS, load-history/validation bookkeeping in the
shared `stmsn.ducklake` DuckLake catalog, and metric validation against the
existing baseline before anything is written.

Successor to `stmsn-dlt` (retired). Design history in [`docs/`](docs/) —
start with `docs/stmsn-ingest-migration-guide.md`.

## Setup

```bash
uv sync
gcloud auth application-default login   # ADC for GCS
export STMSN_BUCKET=<bronze bucket>
```

## Running

```bash
uv run stmsn-ingest arcgis   [--config config/arcgis_datasets.yaml] [--datasets parcels ...] [--skip-validation] [--dry-run]
uv run stmsn-ingest webfiles [--config config/webfiles_datasets.yaml] [--datasets tax_roll] [--force] [--url URL] [--dry-run]
```

`--dry-run` writes a 1000-row sample to a local temp directory (or
`--local-dir`) and touches neither GCS nor the catalog.

## Architecture rules

- **`layout.py` owns every GCS path.** No other module concatenates one.
  Writer and every reader call the same functions, so writer/reader path drift
  (the cause of all three stmsn-dlt prod incidents) is structurally impossible.
- **`fs` is always an explicit fsspec filesystem parameter** (`io/gcs.get_fs()`
  in prod), so tests run unmodified production code against memory://, local
  disk, or an ephemeral GCS bucket.
- Writes are temp-key + rename to a deterministic `year={Y}/data.parquet`
  object: replacing a year overwrites one object and can never delete siblings.
- Column names use `naming.normalize_identifier`, a dlt-snake_case
  reimplementation pinned by `tests/fixtures/naming_parity.json`.

## Infrastructure

`infra/` owns the pipeline's GCP identity, `ingest-runner@madison-municipal-data.iam.gserviceaccount.com`
(`roles/storage.objectUser` on `stmsn-bronze` and `stmsn-meta`), following the same
SA-in-the-app-repo pattern as route-traffic-monitor. State lives in
`gs://stmsn-tfstate` (prefix `ingest`).

```bash
terraform -chdir=infra init
terraform -chdir=infra plan
terraform -chdir=infra apply
```

To run the pipeline locally with exactly the permissions prod will have:

```bash
gcloud auth application-default login \
  --impersonate-service-account=ingest-runner@madison-municipal-data.iam.gserviceaccount.com
```

(or set `CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT` for gcloud commands).

## Testing

Three tiers (see `docs/stmsn-ingest-migration-guide.md` §6):

```bash
uv run pytest              # unit + contract; offline, seconds
uv run pytest -m gcs       # real-GCS integration (T1–T8)
```

The `gcs` suite needs ADC plus `export STMSN_TEST_PROJECT=<gcp project>`. It
creates an ephemeral `stmsn-ingest-test-*` bucket (lifecycle delete-after-1-day
as leak insurance) and force-deletes it on teardown; the whole suite runs in
under a minute. Run it before any release — local filesystems are not a
faithful model of object storage, and the bugs that matter only exist on real
GCS.
