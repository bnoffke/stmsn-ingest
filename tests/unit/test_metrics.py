from stmsn_ingest.validation.metrics import MetricConfig, MetricsAccumulator


def make_acc():
    return MetricsAccumulator(
        metric_configs=[
            MetricConfig(name="total", aggregate="sum", api_field="Tax"),
            MetricConfig(name="avg_tax", aggregate="avg", api_field="Tax"),
            MetricConfig(name="min_tax", aggregate="min", api_field="Tax"),
            MetricConfig(name="max_tax", aggregate="max", api_field="Tax"),
            MetricConfig(name="n_tax", aggregate="count", api_field="Tax"),
        ]
    )


def test_accumulates_all_aggregates():
    acc = make_acc()
    for v in (10, 20, 30):
        acc.add_record({"Tax": v})
    results = acc.get_results()
    assert results == {
        "row_count": 3,
        "total": 60.0,
        "avg_tax": 20.0,
        "min_tax": 10.0,
        "max_tax": 30.0,
        "n_tax": 3,
    }


def test_skips_null_and_non_numeric():
    acc = make_acc()
    acc.add_record({"Tax": None})
    acc.add_record({"Tax": "not a number"})
    acc.add_record({})
    results = acc.get_results()
    assert results["row_count"] == 3
    assert results["total"] == 0.0
    assert results["min_tax"] is None
    assert results["max_tax"] is None


def test_string_numbers_coerced():
    acc = make_acc()
    acc.add_record({"Tax": "12.5"})
    assert acc.get_results()["total"] == 12.5
