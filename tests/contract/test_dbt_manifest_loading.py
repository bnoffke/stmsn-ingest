"""load_manifest's filesystem and subprocess edges, without a dbt binary."""

import json
import shutil
from pathlib import Path

import pytest

from stmsn_ingest.config import ConfigError
from stmsn_ingest.dbt_sources import load_manifest, to_config

FIXTURE = Path(__file__).parent.parent / "fixtures" / "dbt_manifest.json"


def make_project(tmp_path):
    target = tmp_path / "target"
    target.mkdir()
    shutil.copy(FIXTURE, target / "manifest.json")
    return tmp_path


def test_reuses_an_existing_manifest_without_running_dbt(tmp_path):
    project = make_project(tmp_path)
    manifest = load_manifest(str(project), refresh=False)
    assert to_config(manifest, "webfiles")["jurisdictions"]["madison"]["datasets"]


def test_missing_manifest_is_a_clear_error(tmp_path):
    with pytest.raises(ConfigError, match="no dbt manifest"):
        load_manifest(str(tmp_path), refresh=False)


def test_dbt_not_on_path_is_a_clear_error(tmp_path, monkeypatch):
    """The image runs dbt and stmsn-ingest from one env; elsewhere, say so."""
    monkeypatch.setenv("PATH", str(tmp_path))
    with pytest.raises(ConfigError, match="dbt is not on PATH"):
        load_manifest(str(tmp_path))


def test_failing_dbt_parse_is_a_clear_error(tmp_path, monkeypatch):
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    (fake_bin / "dbt").write_text("#!/bin/sh\nexit 2\n")
    (fake_bin / "dbt").chmod(0o755)
    monkeypatch.setenv("PATH", str(fake_bin))
    with pytest.raises(ConfigError, match="failed \\(exit 2\\)"):
        load_manifest(str(tmp_path))
