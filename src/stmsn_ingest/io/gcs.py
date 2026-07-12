"""One fsspec/gcsfs filesystem factory; nothing else touches GCS directly."""

from functools import lru_cache


@lru_cache(maxsize=None)
def get_fs():
    import gcsfs

    return gcsfs.GCSFileSystem()


def register_gcs(conn) -> None:
    """Register the shared gcsfs filesystem on a DuckDB connection for gs:// reads."""
    conn.register_filesystem(get_fs())
