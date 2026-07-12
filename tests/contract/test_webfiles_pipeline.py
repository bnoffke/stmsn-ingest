"""Webfiles pipeline dry-run end-to-end against a local HTTP server — the full
discover → download → parse → write path with no network or GCS."""

import sys
from pathlib import Path

import pandas as pd
import yaml
from fsspec.implementations.local import LocalFileSystem

sys.path.insert(0, str(Path(__file__).parent.parent / "fixtures"))
from webserver import serve_directory  # noqa: E402

from stmsn_ingest.pipelines.webfiles import run_pipeline  # noqa: E402


def make_site(tmp_path, year=2025):
    site = tmp_path / "site"
    site.mkdir()
    pd.DataFrame(
        {
            "Parcel Number": ["1", "2", "3"],
            "Owner": ["a", "b", "c"],
            "Total Taxes": [100, 200, 300],
        }
    ).to_excel(site / f"{year}taxroll.xlsx", index=False)
    (site / "index.html").write_text(
        f'<html><body><a href="{year}taxroll.xlsx">tax roll</a></body></html>'
    )
    return site


def make_config(tmp_path, base_url):
    config = {
        "jurisdictions": {
            "madison": {
                "datasets": [
                    {
                        "name": "tax_roll",
                        "base_url": base_url,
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
    path = tmp_path / "config.yaml"
    path.write_text(yaml.dump(config))
    return str(path)


def test_dry_run_end_to_end(tmp_path):
    site = make_site(tmp_path)
    out = tmp_path / "out"
    with serve_directory(site) as base_url:
        config = make_config(tmp_path, base_url)
        written = run_pipeline(
            config,
            bucket=None,
            fs=LocalFileSystem(),
            dry_run=True,
            local_dir=str(out),
        )

    assert len(written) == 1
    (uri,) = written.values()
    assert uri.endswith("bronze/webfiles/madison/tax_roll/year=2025/data.parquet")
    df = pd.read_parquet(uri)
    assert list(df.columns) == ["parcel_number", "owner", "total_taxes"]
    assert len(df) == 3
