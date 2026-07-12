"""T6 — the load-history mechanism end-to-end on real GCS: bootstrap on an
empty bucket, pull/insert/push cycle, and the CAS concurrent-writer guard."""

import os

import pytest
from google.api_core.exceptions import PreconditionFailed
from stmsn_catalog import CatalogStore

from stmsn_ingest.catalog import IngestCatalog

pytestmark = pytest.mark.gcs


def make_catalog(bucket, tmp_path, name="a"):
    from google.cloud import storage

    store = CatalogStore(
        bucket=bucket,
        blob_path="catalog/test.ducklake",
        local_path=str(tmp_path / name / "test.ducklake"),
        client=storage.Client(project=os.environ["STMSN_TEST_PROJECT"]),
    )
    return IngestCatalog(store=store, data_path=f"gs://{bucket}/lake_data/")


def test_catalog_pull_insert_push_cycle(ephemeral_bucket, tmp_path):
    # Bootstrap: fresh bucket has no catalog yet
    cat_a = make_catalog(ephemeral_bucket, tmp_path, "a")
    with cat_a.session() as s:
        s.record_load(
            dataset_name="tax_roll",
            jurisdiction="madison",
            source_url="https://example.com/2025.xlsx",
            filename="2025.xlsx",
            partition_values={"year": "2025"},
            row_count=42,
        )

    # A brand-new instance (fresh local path) pulls and sees the row
    cat_b = make_catalog(ephemeral_bucket, tmp_path, "b")
    with cat_b.session(read_only=True) as s:
        assert s.is_already_loaded("https://example.com/2025.xlsx")
        assert s.get_loaded_partition_values("year") == {"2025"}
        # discovery-skip logic
        assert s.filter_unloaded(
            ["https://example.com/2025.xlsx", "https://example.com/2026.xlsx"]
        ) == ["https://example.com/2026.xlsx"]


def test_concurrent_push_fails_loudly(ephemeral_bucket, tmp_path):
    cat_a = make_catalog(ephemeral_bucket, tmp_path, "a2")
    with cat_a.session() as s:
        s.record_load("d", "j", "https://example.com/seed", "f", {"year": "2024"}, 1)

    # Both writers pull the same generation…
    cat_b = make_catalog(ephemeral_bucket, tmp_path, "b2")
    cat_c = make_catalog(ephemeral_bucket, tmp_path, "c2")
    gen_b = cat_b.store.pull()
    gen_c = cat_c.store.pull()
    assert gen_b == gen_c

    # …first push wins, second gets a loud 412, never a silent clobber.
    cat_b.store.push(if_generation_match=gen_b)
    with pytest.raises(PreconditionFailed):
        cat_c.store.push(if_generation_match=gen_c)
