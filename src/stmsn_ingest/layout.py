"""Single source of truth for every GCS path.

No module except this one may concatenate a GCS path. All three historical
production incidents were writer/reader path drift; keeping every URI shape
here makes drift a visible, reviewed diff instead of a prod incident.
"""

BRONZE = "bronze"


def dataset_partition_uri(
    bucket: str, source: str, jurisdiction: str, dataset: str, year: int | str
) -> str:
    """The one true location of a yearly snapshot. Writer and validator both call this."""
    return f"gs://{bucket}/{BRONZE}/{source}/{jurisdiction}/{dataset}/year={year}/data.parquet"


def dataset_glob(
    bucket: str,
    source: str,
    jurisdiction: str,
    dataset: str,
    year: int | str | None = None,
) -> str:
    part = f"year={year}" if year else "year=*"
    return f"gs://{bucket}/{BRONZE}/{source}/{jurisdiction}/{dataset}/{part}/*.parquet"


def local_partition_path(
    root: str, source: str, jurisdiction: str, dataset: str, year: int | str
) -> str:
    """Dry-run mirror of dataset_partition_uri under a local directory."""
    return f"{root}/{BRONZE}/{source}/{jurisdiction}/{dataset}/year={year}/data.parquet"


def catalog_uri(meta_bucket: str = "stmsn-meta") -> str:
    """The existing DuckLake catalog — shared with the dbt project."""
    return f"gs://{meta_bucket}/catalog/stmsn.ducklake"
