"""T8 — full webfiles pipeline against the ephemeral bucket, twice: the second
run must skip everything via the catalog (idempotency; --force overrides)."""

import os
import sys
from pathlib import Path

import pandas as pd
import pytest
import yaml

sys.path.insert(0, str(Path(__file__).parent.parent / "fixtures"))
from webserver import serve_directory  # noqa: E402

from stmsn_catalog import CatalogStore  # noqa: E402

from stmsn_ingest.catalog import IngestCatalog  # noqa: E402
from stmsn_ingest.pipelines.webfiles import run_pipeline  # noqa: E402

pytestmark = pytest.mark.gcs


def test_full_pipeline_second_run_skips(ephemeral_bucket, gcs_fs, tmp_path):
    from google.cloud import storage

    site = tmp_path / "site"
    site.mkdir()
    pd.DataFrame({"Parcel": ["1", "2"], "Owner": ["a", "b"], "Total": [10, 20]}).to_excel(
        site / "2025taxroll.xlsx", index=False
    )
    (site / "index.html").write_text(
        '<html><body><a href="2025taxroll.xlsx">roll</a></body></html>'
    )

    catalog = IngestCatalog(
        store=CatalogStore(
            bucket=ephemeral_bucket,
            blob_path="catalog/test.ducklake",
            local_path=str(tmp_path / "cat" / "test.ducklake"),
            client=storage.Client(project=os.environ["STMSN_TEST_PROJECT"]),
        ),
        data_path=f"gs://{ephemeral_bucket}/lake_data/",
    )

    config = {
        "jurisdictions": {
            "madison": {
                "datasets": [
                    {
                        "name": "tax_roll",
                        "base_url": None,  # filled per-server below
                        "file_type": "xlsx",
                        "url_patterns": ["{year}taxroll.xlsx"],
                        "partition": [
                            {"field": "year", "source": "filename", "pattern": r"\d{4}"}
                        ],
                        "excel": {"sheet": 0, "header_detection": "auto"},
                    }
                ]
            }
        }
    }

    with serve_directory(site) as base_url:
        config["jurisdictions"]["madison"]["datasets"][0]["base_url"] = base_url
        config_path = tmp_path / "config.yaml"
        config_path.write_text(yaml.dump(config))

        first = run_pipeline(str(config_path), ephemeral_bucket, gcs_fs, catalog=catalog)
        assert len(first) == 1
        (uri,) = first.values()
        assert uri == (
            f"gs://{ephemeral_bucket}/bronze/webfiles/madison/tax_roll/year=2025/data.parquet"
        )
        gcs_fs.invalidate_cache()
        with gcs_fs.open(uri, "rb") as f:
            assert len(pd.read_parquet(f)) == 2

        second = run_pipeline(str(config_path), ephemeral_bucket, gcs_fs, catalog=catalog)
        assert second == {}

        forced = run_pipeline(
            str(config_path), ephemeral_bucket, gcs_fs, catalog=catalog, force=True
        )
        assert len(forced) == 1
