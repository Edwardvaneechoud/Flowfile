"""The semantic ask's sentence writes a whole number that labels a group or filters it as it is, a year as 2025, while
the metric's own values keep their thousands separators."""

from types import SimpleNamespace

from flowfile_core.ai.semantic_answer import Intent, render
from flowfile_core.schemas.semantic_schema import MetricQuery, MetricQueryMetric, MetricQueryResult


def test_a_year_reads_as_written_and_the_metrics_values_keep_their_separators():
    query = MetricQuery(metric="revenue", dimensions=["year"], filters=[{"field": "year", "op": "!=", "value": 2023}])
    result = MetricQueryResult(
        columns=["year", "revenue"],
        rows=[[2024, 12500], [2025, 9800.5]],
        sql="",
        metric=MetricQueryMetric(name="revenue", status="accepted"),
    )
    metric = SimpleNamespace(name="revenue", format=None, time_column=None)

    rendered = render(query, result, metric, Intent("value"), [])

    assert rendered.answer == "Revenue by year where year is not 2023: 2024 12,500, 2025 9,800.50."
