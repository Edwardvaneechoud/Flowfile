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
    november = {"field": "order_date", "op": "between", "value": ["2026-11-01", "2026-11-30"]}
    assert reading(MetricQuery(metric="revenue", filters=[november])) == (
        "Read as: revenue, where order_date between 2026-11-01 and 2026-11-30."
    )


def test_the_ask_prompt_shows_a_partial_metric_as_no_match():
    from flowfile_core.ai.semantic_draft import system_prompt

    text = system_prompt("semantic_ask")
    assert "active_member_count" in text and "how many members do we have" in text


def _item(dimensions=("status", "customers.country"), time_column="order_date"):
    from flowfile_core.ai.semantic_ask import MenuItem

    metric = SimpleNamespace(name="revenue", time_column=time_column, format=None, aggregate="sum", expression="SUM(x)")
    return MenuItem(metric, "All orders.", [], list(dimensions), ["amount", "status"], {}, {})


def test_a_breakdown_the_menu_cannot_give_is_told_and_never_sent_back_for_another():
    from flowfile_core.ai.semantic_ask import read_answer

    answer = read_answer('{"metric": "revenue", "dimensions": ["sales region"]}', [_item()], "Revenue by sales region")
    assert answer.partial and answer.query.dimensions == [] and not answer.problems
    assert [(g.kind, g.what) for g in answer.gaps] == [("split", "sales region")]


def test_a_filter_on_something_the_menu_does_not_list_is_told_and_not_repaired_away():
    from flowfile_core.ai.semantic_ask import read_answer

    said = '{"metric": "revenue", "filters": [{"field": "customer type", "op": "=", "value": "wholesale"}]}'
    answer = read_answer(said, [_item()], "Revenue from wholesale customers")
    assert answer.partial and answer.query.filters == [] and not answer.problems
    assert answer.notes[-1] == "Not filtered on customer type: revenue cannot be filtered on it."


def test_a_ranking_with_nothing_left_to_rank_is_no_answer_not_the_total():
    from flowfile_core.ai.semantic_ask import read_answer

    said = '{"metric": "revenue", "dimensions": ["customer email"], "limit": 1, "intent": "top"}'
    answer = read_answer(said, [_item()], "Which customer email placed the largest order?")
    assert answer.no_metric and answer.query is None and "customer email" in answer.why


def test_a_group_by_column_the_question_names_and_the_answer_leaves_out_is_told():
    from flowfile_core.ai.semantic_ask import read_answer

    item = _item(("status", "customers.country", "customers.name", "products.name"))
    total = read_answer('{"metric": "revenue"}', [item], "Revenue by customer country.")
    assert total.partial and [(g.kind, g.what) for g in total.gaps] == [("unused", "country")]
    used = read_answer('{"metric": "revenue", "dimensions": ["products.name"]}', [item], "revenue by product name")
    assert not used.partial and used.gaps == []


def test_what_round_one_dropped_stays_told_when_the_repair_round_leaves_it_out():
    import asyncio

    from flowfile_core.ai.semantic_ask import ask
    from tests.ai.fake_providers import ScriptedProvider

    first = '{"metric": "revenue", "grain": "fortnight", "filters": [{"field": "status", "op": "like", "value": "x"}]}'
    provider = ScriptedProvider([first, '{"metric": "revenue", "grain": "week"}'])

    async def run(_query):
        return "ran"

    answer, attempts, _ = asyncio.run(ask(provider, [_item()], "revenue per fortnight like x", user_id=1, run=run))
    assert attempts == 2 and answer.query.grain == "week" and answer.partial
    assert [n for n in answer.notes if n.startswith("Not ")] == ["Not filtered on status: 'like' is not an operator."]


def _weeks(rows, filters=()):
    query = MetricQuery(metric="shipped_orders", grain="week", filters=list(filters))
    result = MetricQueryResult(
        columns=["order_date_week", "shipped_orders"],
        rows=rows,
        sql="",
        metric=MetricQueryMetric(name="shipped_orders", status="accepted"),
    )
    metric = SimpleNamespace(name="shipped_orders", format=None, time_column="order_date")
    return query, result, metric


def test_a_running_week_is_said_so_far_and_left_out_of_lowest_and_the_change():
    from datetime import date

    rows = [["2026-12-07 00:00:00", 37], ["2026-12-14 00:00:00", 25], ["2026-12-21 00:00:00", 3]]
    rendered = render(*_weeks(rows), Intent("trend"), [], today=date(2026, 12, 22))
    alone = render(*_weeks(rows[2:]), Intent("trend"), [], today=date(2026, 12, 22))
    assert alone.answer == "Shipped orders has no whole week in the result. The week of 21 December 2026 is 3 so far."

    assert rendered.answer == (
        "Shipped orders was highest in the week of 7 December 2026 (37) and lowest in the week of 14 December 2026 "
        "(25). The latest whole week, the week of 14 December 2026, is 25, down 32% from the week of 7 December 2026. "
        "The week of 21 December 2026 is 3 so far."
    )
    assert rendered.facts.latest.value == 25 and rendered.facts.lowest.value == 25


def test_a_running_week_is_left_out_of_the_comparison_when_the_first_week_has_no_value():
    from datetime import date

    rows = [["2026-12-07", None], ["2026-12-14", 5], ["2026-12-21", 3]]
    told = render(*_weeks(rows), Intent("trend"), [], today=date(2026, 12, 22)).answer
    assert "The week of 21 December 2026 is 3 so far." in told and "lowest in the week of 21" not in told, told
    assert "down" not in told, told


def test_a_column_named_by_the_metric_or_the_period_is_not_one_the_answer_left_out():
    from flowfile_core.ai.semantic_ask import MenuItem, named_unused

    metric = SimpleNamespace(name="shipped_orders", time_column="order_date", format=None, aggregate="count",
                             expression="COUNT(*)")  # fmt: skip
    item = MenuItem(metric, None, ["sent parcels"], ["shipped", "month", "order_date", "region"], [], {}, {})
    asked = MetricQuery(metric="shipped_orders")
    monthly = MetricQuery(metric="shipped_orders", grain="month")

    assert named_unused("Show shipped orders", item, asked) == []
    assert named_unused("Shipped orders by month", item, monthly) == []
    assert named_unused("Shipped orders by order date per month", item, monthly) == []
    assert named_unused("Shipped orders by region per month", item, monthly) == ["region"]
    assert named_unused("Shipped orders by month", item, asked) == ["month"]


def test_a_week_the_filter_starts_or_ends_in_is_said_by_itself_and_a_whole_last_week_is_compared():
    from datetime import date

    rows = [["2025-12-29", 4], ["2026-01-05", 24], ["2026-03-02", 31], ["2026-03-09", 9]]
    cut = [{"field": "order_date", "op": "between", "value": ["2026-01-01", "2026-03-10"]}]
    told = render(*_weeks(rows, cut), Intent("trend"), [], today=date(2026, 12, 22)).answer
    assert told == (
        "Shipped orders was highest in the week of 2 March 2026 (31) and lowest in the week of 5 January 2026 (24). "
        "The latest whole week, the week of 2 March 2026, is 31, up 29% from the week of 5 January 2026. "
        "The week of 29 December 2025 is 4 from 1 January 2026. The week of 9 March 2026 is 9 up to 10 March 2026."
    )
    rows = rows[2:]
    whole = render(*_weeks(rows), Intent("trend"), [], today=date(2026, 12, 22)).answer
    assert "The latest week, the week of 9 March 2026, is 9, down 71%" in whole and "so far" not in whole
