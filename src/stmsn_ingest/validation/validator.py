"""Validates incoming data against the existing baseline in GCS.

Every path comes from layout.py — the validator reads exactly where the
writer writes, by construction. The filesystem is injected so tests run the
same code against an ephemeral bucket (or memory://).
"""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional

import duckdb

from stmsn_ingest import layout


@dataclass
class ValidationResult:
    """Result of a validation check."""

    passed: bool
    metric_name: str
    baseline_value: Optional[float]
    incoming_value: Optional[float]
    percent_difference: Optional[float]
    tolerance_percent: float
    error_message: Optional[str] = None

    def __str__(self):
        if self.passed:
            return (
                f"✓ {self.metric_name}: {self.incoming_value:.2f} "
                f"(baseline: {self.baseline_value:.2f}, "
                f"diff: {self.percent_difference:.1f}%)"
            )
        return (
            f"✗ {self.metric_name}: {self.error_message or 'FAILED'}\n"
            f"  Baseline: {self.baseline_value}\n"
            f"  Incoming: {self.incoming_value}\n"
            f"  Difference: {self.percent_difference:.1f}% "
            f"(tolerance: ±{self.tolerance_percent}%)"
            if self.percent_difference is not None
            else f"✗ {self.metric_name}: {self.error_message or 'FAILED'}"
        )


class DataValidator:
    def __init__(
        self,
        bucket: str,
        *,
        fs=None,
        source: str = "arcgis",
        default_tolerance_percent: float = 5.0,
    ):
        from stmsn_ingest.io.gcs import get_fs

        self.bucket = bucket
        self.source = source
        self.fs = fs if fs is not None else get_fs()
        self.default_tolerance_percent = default_tolerance_percent

    def _connect(self) -> duckdb.DuckDBPyConnection:
        conn = duckdb.connect(":memory:")
        conn.register_filesystem(self.fs)
        return conn

    def _baseline_glob(
        self, jurisdiction: str, dataset_name: str, year: Optional[int] = None
    ) -> str:
        return layout.dataset_glob(self.bucket, self.source, jurisdiction, dataset_name, year)

    def _check_baseline_exists(
        self, jurisdiction: str, dataset_name: str, year: Optional[int] = None
    ) -> bool:
        try:
            self.fs.invalidate_cache()
            return len(self.fs.glob(self._baseline_glob(jurisdiction, dataset_name, year))) > 0
        except Exception:
            return False

    def query_baseline_metrics(
        self,
        jurisdiction: str,
        dataset_name: str,
        metrics: List[Dict[str, str]],
        year: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Aggregate baseline metrics (always including row_count) from the
        writer's own output via the shared layout glob."""
        conn = self._connect()
        try:
            path_pattern = self._baseline_glob(jurisdiction, dataset_name, year)

            metric_clauses = ["COUNT(*) as row_count"]
            for metric in metrics:
                agg = metric["aggregate"].upper()
                col = metric["parquet_column"]  # normalized column name in parquet
                metric_clauses.append(f'{agg}("{col}") as "{metric["name"]}"')

            query = f"SELECT {', '.join(metric_clauses)} FROM read_parquet('{path_pattern}')"
            print(f"Querying baseline metrics from: {path_pattern}")
            result = conn.execute(query).fetchone()
            if result is None:
                raise FileNotFoundError(f"No baseline data found at {path_pattern}")

            results = {"row_count": result[0]}
            for i, metric in enumerate(metrics):
                results[metric["name"]] = result[i + 1]
            print(f"Baseline metrics: {results}")
            return results
        finally:
            conn.close()

    def compare_metrics(
        self,
        baseline_metrics: Dict[str, Any],
        incoming_metrics: Dict[str, Any],
        metric_configs: List[Dict[str, Any]],
    ) -> List[ValidationResult]:
        results = []

        baseline_count = baseline_metrics.get("row_count", 0)
        incoming_count = incoming_metrics.get("row_count", 0)

        if baseline_count == 0:
            results.append(
                ValidationResult(
                    passed=False,
                    metric_name="row_count",
                    baseline_value=baseline_count,
                    incoming_value=incoming_count,
                    percent_difference=None,
                    tolerance_percent=self.default_tolerance_percent,
                    error_message="Baseline has 0 rows",
                )
            )
        else:
            pct_diff = abs(incoming_count - baseline_count) / baseline_count * 100
            results.append(
                ValidationResult(
                    passed=pct_diff <= self.default_tolerance_percent,
                    metric_name="row_count",
                    baseline_value=baseline_count,
                    incoming_value=incoming_count,
                    percent_difference=pct_diff,
                    tolerance_percent=self.default_tolerance_percent,
                )
            )

        for metric_config in metric_configs:
            metric_name = metric_config["name"]
            tolerance = metric_config.get("tolerance_percent", self.default_tolerance_percent)
            baseline_val = baseline_metrics.get(metric_name)
            incoming_val = incoming_metrics.get(metric_name)

            if baseline_val is None or incoming_val is None:
                results.append(
                    ValidationResult(
                        passed=False,
                        metric_name=metric_name,
                        baseline_value=baseline_val,
                        incoming_value=incoming_val,
                        percent_difference=None,
                        tolerance_percent=tolerance,
                        error_message=(
                            f"Missing metric value (baseline: {baseline_val},"
                            f" incoming: {incoming_val})"
                        ),
                    )
                )
                continue

            if baseline_val == 0:
                results.append(
                    ValidationResult(
                        passed=False,
                        metric_name=metric_name,
                        baseline_value=baseline_val,
                        incoming_value=incoming_val,
                        percent_difference=None,
                        tolerance_percent=tolerance,
                        error_message="Baseline value is 0",
                    )
                )
                continue

            pct_diff = abs(incoming_val - baseline_val) / abs(baseline_val) * 100
            results.append(
                ValidationResult(
                    passed=pct_diff <= tolerance,
                    metric_name=metric_name,
                    baseline_value=baseline_val,
                    incoming_value=incoming_val,
                    percent_difference=pct_diff,
                    tolerance_percent=tolerance,
                )
            )

        return results

    def validate_dataset(
        self,
        jurisdiction: str,
        dataset_name: str,
        incoming_metrics: Dict[str, Any],
        metric_configs: List[Dict[str, Any]],
        year: Optional[int] = None,
    ) -> tuple[bool, List[ValidationResult]]:
        """Returns (all_passed, results). First load (no baseline) passes with
        empty results."""
        print(f"\nValidating {jurisdiction}/{dataset_name}...")

        if not self._check_baseline_exists(jurisdiction, dataset_name, year):
            year_info = f" for year={year}" if year else ""
            print(f"⚠ No baseline data found for {jurisdiction}/{dataset_name}{year_info}")
            print("  This appears to be the first load. Skipping validation.")
            return True, []

        baseline_metrics = self.query_baseline_metrics(
            jurisdiction=jurisdiction,
            dataset_name=dataset_name,
            metrics=metric_configs,
            year=year,
        )
        validation_results = self.compare_metrics(
            baseline_metrics=baseline_metrics,
            incoming_metrics=incoming_metrics,
            metric_configs=metric_configs,
        )

        all_passed = all(r.passed for r in validation_results)
        print("\nValidation Results:")
        for result in validation_results:
            print(f"  {result}")
        return all_passed, validation_results


class ValidationError(Exception):
    """Raised when data validation fails."""

    def __init__(self, dataset_name: str, results: List[ValidationResult]):
        self.dataset_name = dataset_name
        self.results = results
        failed = [r for r in results if not r.passed]
        message = f"Validation failed for {dataset_name}:\n"
        for result in failed:
            message += f"  {result}\n"
        super().__init__(message)
