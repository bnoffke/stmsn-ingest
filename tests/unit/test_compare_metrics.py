from stmsn_ingest.validation.validator import DataValidator


def make_validator():
    return DataValidator("b", fs=object(), default_tolerance_percent=5.0)


def test_within_tolerance_passes():
    v = make_validator()
    results = v.compare_metrics(
        {"row_count": 100, "total": 1000.0},
        {"row_count": 103, "total": 1040.0},
        [{"name": "total", "aggregate": "sum", "parquet_column": "total"}],
    )
    assert all(r.passed for r in results)
    row = next(r for r in results if r.metric_name == "row_count")
    assert row.percent_difference == 3.0


def test_beyond_tolerance_fails():
    v = make_validator()
    results = v.compare_metrics(
        {"row_count": 100, "total": 1000.0},
        {"row_count": 100, "total": 1200.0},
        [{"name": "total", "aggregate": "sum", "parquet_column": "total"}],
    )
    total = next(r for r in results if r.metric_name == "total")
    assert not total.passed and total.percent_difference == 20.0


def test_custom_tolerance_override():
    v = make_validator()
    results = v.compare_metrics(
        {"row_count": 100, "total": 1000.0},
        {"row_count": 100, "total": 1200.0},
        [{"name": "total", "aggregate": "sum", "parquet_column": "total", "tolerance_percent": 25}],
    )
    assert all(r.passed for r in results)


def test_zero_baseline_fails():
    v = make_validator()
    results = v.compare_metrics({"row_count": 0}, {"row_count": 10}, [])
    assert not results[0].passed
    assert results[0].error_message == "Baseline has 0 rows"


def test_missing_metric_fails():
    v = make_validator()
    results = v.compare_metrics(
        {"row_count": 10},
        {"row_count": 10},
        [{"name": "total", "aggregate": "sum", "parquet_column": "total"}],
    )
    total = next(r for r in results if r.metric_name == "total")
    assert not total.passed and "Missing metric value" in total.error_message
