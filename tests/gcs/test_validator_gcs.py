"""T7 — the validation gate reads the writer's real GCS output via layout.py."""

import pytest
from shapely.geometry import Point

from stmsn_ingest import layout
from stmsn_ingest.io.writer import write_geoparquet
from stmsn_ingest.validation.validator import DataValidator

pytestmark = pytest.mark.gcs

METRICS = [{"name": "total_taxes", "aggregate": "sum", "parquet_column": "total_taxes"}]


@pytest.fixture(scope="module")
def baseline(ephemeral_bucket):
    import gcsfs

    fs = gcsfs.GCSFileSystem()
    records = [
        {"objectid": i, "total_taxes": 100.0, "geometry": Point(i, i).wkb.hex()}
        for i in range(100)
    ]
    uri = layout.dataset_partition_uri(ephemeral_bucket, "arcgis", "madison", "parcels", 2025)
    write_geoparquet(records, "EPSG:8193", uri, fs=fs)
    return ephemeral_bucket


def test_validation_passes_within_tolerance(baseline, gcs_fs):
    validator = DataValidator(baseline, fs=gcs_fs)
    incoming = {"row_count": 102, "total_taxes": 10_100.0}  # ~1-2% drift
    passed, results = validator.validate_dataset("madison", "parcels", incoming, METRICS)
    assert passed
    assert {r.metric_name for r in results} == {"row_count", "total_taxes"}


def test_validation_fails_beyond_tolerance(baseline, gcs_fs):
    validator = DataValidator(baseline, fs=gcs_fs)
    incoming = {"row_count": 100, "total_taxes": 20_000.0}  # 100% off
    passed, results = validator.validate_dataset("madison", "parcels", incoming, METRICS)
    assert not passed
    failed = [r for r in results if not r.passed]
    assert [r.metric_name for r in failed] == ["total_taxes"]


def test_first_load_skips_validation(baseline, gcs_fs):
    validator = DataValidator(baseline, fs=gcs_fs)
    passed, results = validator.validate_dataset(
        "madison", "never_loaded", {"row_count": 5}, []
    )
    assert passed and results == []
