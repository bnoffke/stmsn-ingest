"""Environment-driven settings. Read once at the CLI boundary; everything
below the CLI takes explicit ``bucket``/``fs`` arguments so tests can point
the unmodified production code path at an ephemeral bucket.
"""

import os
from dataclasses import dataclass


class ConfigError(RuntimeError):
    pass


@dataclass(frozen=True)
class Settings:
    bucket: str
    project_id: str | None = None


def load_census_api_key() -> str | None:
    """None when unset; the census pipeline rejects that only if it needs the key."""
    return os.environ.get("CENSUS_API_KEY", "").strip() or None


def load_settings() -> Settings:
    bucket = os.environ.get("STMSN_BUCKET")
    if not bucket:
        raise ConfigError("STMSN_BUCKET environment variable is required")
    return Settings(bucket=bucket, project_id=os.environ.get("STMSN_PROJECT_ID"))
