# stmsn-ingest

Ingestion pipelines for Strong Towns Madison data analysis. Three sources
(ArcGIS REST layers, web-published files, the Census Bureau) feed one shared core: GeoParquet 1.1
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
`--local-dir`) and touches neither GCS nor the catalog. For `census` it writes
every row, because the data is small.

### Census

```bash
CENSUS_API_KEY="$(gcloud secrets versions access latest --secret=census-api-key --project=madison-municipal-data)" \
  uv run stmsn-ingest census [--datasets acs5_tract ...] [--force] [--dry-run]
```

ACS estimates, decennial counts, tract and block group boundaries, and a
2010-to-2020 crosswalk for Dane County. Read [`docs/census.md`](docs/census.md)
before building trends: ACS releases overlap, and boundaries changed in 2020.

## Configuration from dbt sources

Datasets can be documented once in the dbt project's `sources:` instead of in
`config/*.yaml`, so the endpoint, the bronze path and the ingestion options live
next to the models that consume them:

```bash
uv run stmsn-ingest run --select tag:monthly --dbt-project .   # every pipeline that tag touches
uv run stmsn-ingest arcgis --dbt-project . --select tag:parcels
uv run stmsn-ingest validate-dbt --dbt-project .               # no GCS, no catalog; CI-safe
```

- **`loader:`** on the source picks the pipeline (`stmsn-ingest.arcgis`,
  `stmsn-ingest.webfiles`, `stmsn-ingest.census`). A source without one is invisible here.
- **`tags:`** on each table are selected with `--select tag:<name>` — dbt's own
  syntax, and the same string `dbt build --select` takes, so one selector drives
  ingestion and the build that follows.
- **`meta.endpoint`** is the upstream URL; **`meta.ingest`** holds the pipeline
  options. dbt validates nothing inside `meta`, so `dbt_sources.py` does, with
  unknown keys rejected rather than silently ignored.
- **`config.external_location` is authoritative** — it is the path ingestion must
  write to, and `validate-dbt` fails when `layout.py` would write elsewhere.

`--config` and `--dbt-project` are mutually exclusive; the YAML files still work.
Only `tag:` selectors are accepted — dbt's wider grammar is refused rather than
reimplemented, so a selector never means two different things.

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
