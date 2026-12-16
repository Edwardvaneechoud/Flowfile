"""The semantic ask's sentence writes a whole number that labels a group or filters it as it is, a year as 2025, while
the metric's own values keep their thousands separators; its "Read as:" line says the cut a top N makes."""

from types import SimpleNamespace

from flowfile_core.ai.semantic_answer import Intent, decide_intent, render, shape_query
from flowfile_core.ai.semantic_ask import reading
from flowfile_core.schemas.semantic_schema import MetricOrder, MetricQuery, MetricQueryMetric, MetricQueryResult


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


def test_a_top_three_pick_reads_as_the_top_three_not_the_whole_ranking():
    picked = MetricQuery(
        metric="revenue",
        dimensions=["orders.region"],
        order=MetricOrder(field="revenue", direction="desc"),
        limit=3,
    )
    query = shape_query(picked, decide_intent(picked), None)

    assert reading(query) == "Read as: revenue, grouped by orders.region, the top 3 by revenue."
    assert reading(MetricQuery(metric="revenue", limit=100)) == "Read as: revenue."


def test_the_ask_prompt_shows_a_partial_metric_as_no_match():
    from flowfile_core.ai.semantic_draft import system_prompt

    text = system_prompt("semantic_ask")
    assert "active_member_count" in text and "how many members do we have" in text
