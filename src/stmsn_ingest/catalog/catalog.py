"""Ingest bookkeeping in the shared DuckLake catalog.

`load_history` and `validation_results` live in the `ingest` schema of the
existing `stmsn.ducklake` catalog (shared with the dbt project). Transport and
locking (pull, CAS push via if_generation_match) come from stmsn-catalog; this
module owns the `ingest` schema DDL and the query surface.

A concurrent writer surfaces as google.api_core.exceptions.PreconditionFailed
(HTTP 412) on push — re-pull, re-apply, retry; never a silent clobber.
"""

import json
from contextlib import contextmanager
from datetime import datetime, timezone

import duckdb
from stmsn_catalog import CatalogStore

LOAD_HISTORY_DDL = """
CREATE TABLE IF NOT EXISTS lake.ingest.load_history (
    dataset_name VARCHAR,
    jurisdiction VARCHAR,
    source_url VARCHAR,
    filename VARCHAR,
    partition_values VARCHAR,
    loaded_at TIMESTAMP,
    row_count BIGINT,
    file_hash VARCHAR
)
"""

VALIDATION_RESULTS_DDL = """
CREATE TABLE IF NOT EXISTS lake.ingest.validation_results (
    dataset_name VARCHAR,
    jurisdiction VARCHAR,
    validated_at TIMESTAMP,
    metric_name VARCHAR,
    passed BOOLEAN,
    baseline_value DOUBLE,
    incoming_value DOUBLE,
    percent_difference DOUBLE,
    tolerance_percent DOUBLE,
    error_message VARCHAR
)
"""


class IngestCatalog:
    """Pull/attach/push lifecycle around the `ingest` schema."""

    def __init__(self, store: CatalogStore | None = None, *, data_path: str | None = None):
        self.store = store or CatalogStore()
        # Only used when bootstrapping a brand-new catalog (DATA_PATH is
        # persisted inside the catalog thereafter).
        self.data_path = data_path

    def _attach(self, conn: duckdb.DuckDBPyConnection) -> None:
        conn.execute("INSTALL ducklake; LOAD ducklake;")
        options = ["DATA_INLINING_ROW_LIMIT 100"]
        if self.data_path:
            options.insert(0, f"DATA_PATH '{self.data_path}'")
        attach = f"ATTACH 'ducklake:{self.store.local_path}' AS lake"
        try:
            conn.execute(f"{attach} ({', '.join(options)})")
        except duckdb.Error:
            # Older DuckLake without data inlining: small bookkeeping files
            # accrue in the data path instead; merge/expire them periodically.
            conn.execute(
                f"{attach} (DATA_PATH '{self.data_path}')" if self.data_path else attach
            )
        conn.execute("CREATE SCHEMA IF NOT EXISTS lake.ingest")
        conn.execute(LOAD_HISTORY_DDL)
        conn.execute(VALIDATION_RESULTS_DDL)

    @contextmanager
    def session(self, *, read_only: bool = False):
        """Pull the catalog, yield a CatalogSession, push back on clean exit.

        Nothing is pushed if the block raises, so a failed pipeline run leaves
        the remote catalog untouched.
        """
        generation = self.store.pull()
        conn = duckdb.connect()
        try:
            self._attach(conn)
            yield CatalogSession(conn)
            conn.execute("DETACH lake")
            conn.close()
            conn = None
            if not read_only:
                self.store.push(if_generation_match=generation)
        finally:
            if conn is not None:
                conn.close()


class CatalogSession:
    """Query/record surface over the attached `ingest` schema."""

    def __init__(self, conn: duckdb.DuckDBPyConnection):
        self.conn = conn

    def loaded_urls(
        self, jurisdiction: str | None = None, dataset_name: str | None = None
    ) -> set[str]:
        clauses, params = [], []
        if jurisdiction:
            clauses.append("jurisdiction = ?")
            params.append(jurisdiction)
        if dataset_name:
            clauses.append("dataset_name = ?")
            params.append(dataset_name)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        rows = self.conn.execute(
            f"SELECT DISTINCT source_url FROM lake.ingest.load_history {where}", params
        ).fetchall()
        return {r[0] for r in rows}

    def is_already_loaded(self, url: str, **filters) -> bool:
        return url in self.loaded_urls(**filters)

    def filter_unloaded(self, urls: list[str], **filters) -> list[str]:
        loaded = self.loaded_urls(**filters)
        return [u for u in urls if u not in loaded]

    def get_loaded_partition_values(
        self,
        partition_field: str = "year",
        jurisdiction: str | None = None,
        dataset_name: str | None = None,
    ) -> set[str]:
        """Partition values already loaded — lets discovery skip whole years."""
        clauses, params = [], []
        if jurisdiction:
            clauses.append("jurisdiction = ?")
            params.append(jurisdiction)
        if dataset_name:
            clauses.append("dataset_name = ?")
            params.append(dataset_name)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        rows = self.conn.execute(
            f"SELECT DISTINCT partition_values FROM lake.ingest.load_history {where}",
            params,
        ).fetchall()
        values = set()
        for (raw,) in rows:
            try:
                parsed = json.loads(raw)
            except (json.JSONDecodeError, TypeError):
                continue
            if partition_field in parsed:
                values.add(parsed[partition_field])
        return values

    def record_load(
        self,
        dataset_name: str,
        jurisdiction: str,
        source_url: str,
        filename: str,
        partition_values: dict[str, str],
        row_count: int,
        file_hash: str | None = None,
    ) -> None:
        self.conn.execute(
            "INSERT INTO lake.ingest.load_history VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [
                dataset_name,
                jurisdiction,
                source_url,
                filename,
                json.dumps(partition_values),
                datetime.now(timezone.utc),
                row_count,
                file_hash,
            ],
        )

    def record_validation(self, dataset_name: str, jurisdiction: str, results) -> None:
        """Persist a list of validation.ValidationResult rows."""
        now = datetime.now(timezone.utc)
        for r in results:
            self.conn.execute(
                "INSERT INTO lake.ingest.validation_results VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    dataset_name,
                    jurisdiction,
                    now,
                    r.metric_name,
                    r.passed,
                    r.baseline_value,
                    r.incoming_value,
                    r.percent_difference,
                    r.tolerance_percent,
                    r.error_message,
                ],
            )

    def history_for_dataset(self, jurisdiction: str, dataset_name: str) -> list[dict]:
        cur = self.conn.execute(
            "SELECT * FROM lake.ingest.load_history"
            " WHERE jurisdiction = ? AND dataset_name = ? ORDER BY loaded_at DESC",
            [jurisdiction, dataset_name],
        )
        columns = [d[0] for d in cur.description]
        return [dict(zip(columns, row)) for row in cur.fetchall()]
