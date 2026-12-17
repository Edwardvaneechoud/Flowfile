"""What a judged answer adds to the semantic model: the joins its code made, each saying whether the model holds it; a
sum per group its code worked out is offered as a metric, kept once with its description and question, and nothing is
offered when a filter, or a step writing every column or a pattern of them, comes before the aggregate; a measure an
open metric holds waits for review and writes nothing; a distinct count kept as a metric counts an empty value as the
answer did; a fact saved on a table goes first in its list of facts with its
question and date, leaves its description and note for the AI alone, counts at once on a desktop, is not stored twice
and is shown as kept on its place; the ask tells the model a table's facts, leaving out one that names a column kept
back; one kept on a column goes into that column's facts and its history says when AI drafted it, a blank one is
refused and one longer than the ask reads says so; a fact past the most a table keeps is refused in words a person
reads; the fact draft writes a record of what it sent; a reversed join is refused with the join check's sentence; an
answer over a file only keeps nothing; another person's answer reads as missing; only the person's own right answers
over the same tables are examples, and a right answer to the same question is found, unless the question or its code
depends on today's date or a later Not right was given to its code."""

import json
from datetime import date

import polars as pl
import pytest

from flowfile_core.ai import record
from flowfile_core.assistant import ask, knowledge, tasks
from flowfile_core.auth.models import User as PydanticUser
from flowfile_core.catalog.semantic.service import SemanticModelService
from flowfile_core.database.connection import get_db_context
from flowfile_core.schemas import semantic_schema as s
from tests.ai.fake_providers import fake_litellm
from tests.semantic.world import add_table, build_world, drop_world, say


@pytest.fixture
def world():
    w = build_world(owner_id=1)
    yield w
    drop_world(w)


def _task(
    owner_id: int, question: str, code: str, sources: list[dict], verdict: str | None = None, notes: list | None = None
) -> str:
    with get_db_context() as db:
        task = tasks.create(db, owner_id=owner_id, kind="ask", request={"question": question}, provider=None, model=None)
        task_id, task_uuid = tasks.opened(task), task.task_uuid
    tasks.finish(
        task_id,
        outcome="answer",
        state={"sentence": "Answered.", "tables": sources, "notes": notes or []},
        result=None,
        code=code,
        payload={"nodes": []},
        tables=sources,
    )
    if verdict is not None:
        assert tasks.set_verdict(owner_id, task_uuid, verdict, None)
    return task_uuid


def _code(world, *lines: str) -> str:
    return "\n".join(
        [
            "import flowfile as ff",
            f"orders = ff.read_catalog_table('orders', namespace_full_name='{world.catalog}.sales')",
            f"customers = ff.read_catalog_table('customers', namespace_full_name='{world.catalog}.crm')",
            *lines,
        ]
    )


def _sources(world) -> list[dict]:
    return [
        {"table_id": world.orders_id, "name": world.key("orders")},
        {"table_id": world.customers_id, "name": world.key("customers")},
    ]


def test_the_joins_of_a_two_table_answer_say_which_the_model_already_holds(admin_client, world):
    known = {
        "kind": "join",
        "name": "orders_customers",
        "from_table_id": world.orders_id,
        "to_table_id": world.customers_id,
        "from_columns": ["customer_id"],
        "to_columns": ["customer_id"],
    }
    stored = admin_client.post(
        f"/catalog/namespaces/{world.sales_id}/semantic-model/proposals", json={"proposals": [known]}
    )
    assert stored.status_code == 200, stored.text
    code = _code(
        world,
        "joined = orders.join(customers, on='customer_id')",
        "answer = joined.join(customers.select('segment'), left_on='region', right_on='segment').select('amount')",
    )
    task_uuid = _task(1, "Amount per segment?", code, _sources(world), verdict="right")

    got = admin_client.get(f"/ai/assistant/tasks/{task_uuid}/knowledge")

    assert got.status_code == 200, got.text
    body = got.json()
    assert body["can_save"] is True and body["why_not"] is None
    assert [(j["index"], j["label"], j["known"]) for j in body["joins"]] == [
        (0, "orders.customer_id = customers.customer_id", True),
        (1, "orders.region = customers.segment", False),
    ]


def test_a_sum_per_group_is_kept_once_as_a_metric_and_a_filter_or_a_fill_before_it_offers_none(admin_client, world):
    group_sum = "answer = orders.group_by(['region']).agg(ff.col('amount').sum().alias('revenue'))"
    task_uuid = _task(1, "Revenue per region?", _code(world, group_sum), _sources(world), verdict="right")
    base = f"/ai/assistant/tasks/{task_uuid}"

    offered = admin_client.get(f"{base}/knowledge").json()["measures"]
    body = {"table_id": world.orders_id, "column": "amount", "aggregate": "sum", "name": "revenue"}
    saved = admin_client.post(f"{base}/metric", json=body | {"description": "Revenue is the sum of amount."})
    again = admin_client.post(f"{base}/metric", json=body | {"name": "total_amount"})

    assert offered == [
        {
            "table_id": world.orders_id,
            "table": "orders",
            "column": "amount",
            "aggregate": "sum",
            "name": "revenue",
            "label": "sum of amount",
            "expression": 'SUM("amount")',
            "known": None,
            "known_description": None,
            "taken": [],
        }
    ]
    assert saved.status_code == 200, saved.text
    where, said = "the metric revenue on table orders.", "Revenue is the sum of amount."
    assert saved.json() == {"status": "accepted", "name": "revenue", "description": said, "line": f"Saved as {where}"}
    kept = {"status": "kept", "name": "revenue", "description": said, "line": f"Already kept as {where}"}
    assert again.json() == kept
    model = admin_client.get(f"/catalog/namespaces/{world.sales_id}/semantic-model").json()
    metrics = next(t for t in model["tables"] if t["table_id"] == world.orders_id)["metrics"]
    assert [(m["name"], m["expression"], m["description"], m["filter"], m["status"]) for m in metrics] == [
        ("revenue", 'SUM("amount")', "Revenue is the sum of amount.", None, "accepted")
    ]
    history = admin_client.get(
        f"/catalog/namespaces/{world.sales_id}/semantic-model/history", params={"subject": metrics[0]["key"]}
    ).json()
    assert "From the answer to: Revenue per region?" in {e["comment"] for e in history}
    assert admin_client.get(f"{base}/knowledge").json()["measures"][0]["known"] == "revenue"

    for step in (
        "paid = orders.filter(ff.col('amount') > 4)",
        "paid = orders.with_columns(ff.col('*').fill_null(0))",
        "paid = orders.with_columns(ff.col('^amo.*$').abs())",
    ):
        changed = _code(world, step, group_sum.replace("orders.", "paid."))
        changed_uuid = _task(1, "Paid revenue?", changed, _sources(world))
        assert admin_client.get(f"/ai/assistant/tasks/{changed_uuid}/knowledge").json()["measures"] == [], step


def test_a_measure_an_open_metric_holds_waits_for_review_and_writes_nothing(admin_client, world):
    suggested = s.MetricProposal(
        kind="metric",
        table_id=world.orders_id,
        name="total_amount",
        expression='SUM("amount")',
        description="The sum of amount over orders.",
        aggregate="sum",
    )
    with get_db_context() as db:
        SemanticModelService(db, type("U", (), {"id": 1})(), None).propose(
            world.sales_id, [suggested], ai_source="ai:test/model"
        )
    group_sum = "answer = orders.group_by(['region']).agg(ff.col('amount').sum().alias('revenue'))"
    base = f"/ai/assistant/tasks/{_task(1, 'Revenue per region?', _code(world, group_sum), _sources(world), 'right')}"

    measure = admin_client.get(f"{base}/knowledge").json()["measures"][0]
    body = {"table_id": world.orders_id, "column": "amount", "aggregate": "sum", "name": "revenue"}
    saved = admin_client.post(f"{base}/metric", json=body | {"description": "Revenue is the sum of amount."})

    assert (measure["known"], measure["known_description"]) == ("total_amount", "The sum of amount over orders.")
    assert saved.json() == {
        "status": "waiting",
        "name": "total_amount",
        "description": "The sum of amount over orders.",
        "line": "Already proposed as the metric total_amount on table orders. It waits for review.",
    }
    model = admin_client.get(f"/catalog/namespaces/{world.sales_id}/semantic-model").json()
    metrics = next(t for t in model["tables"] if t["table_id"] == world.orders_id)["metrics"]
    assert [(m["name"], m["status"]) for m in metrics] == [("total_amount", "proposed")]


def test_a_distinct_count_kept_as_a_metric_counts_an_empty_value_as_the_answer_did(admin_client, world):
    visits = pl.DataFrame({"region": ["West", "West", "West", "East"], "channel": ["web", "web", None, "shop"]})
    visits_id = add_table(world, world.sales_id, "visits", visits, owner_id=1)
    code = "\n".join(
        [
            "import flowfile as ff",
            f"visits = ff.read_catalog_table('visits', namespace_full_name='{world.catalog}.sales')",
            "answer = visits.group_by('region').agg(ff.col('channel').n_unique().alias('channels'))",
        ]
    )
    sources = [{"table_id": visits_id, "name": f"{world.catalog}.sales.visits"}]
    task_uuid = _task(1, "Channels per region?", code, sources, verdict="right")
    body = {"table_id": visits_id, "column": "channel", "aggregate": "n_unique", "name": "channels"}

    saved = admin_client.post(f"/ai/assistant/tasks/{task_uuid}/metric", json=body)
    query = {"metric": "channels", "dimensions": ["region"]}
    ran = admin_client.post(f"/catalog/namespaces/{world.sales_id}/semantic-model/query", json=query)

    assert saved.status_code == 200, saved.text
    assert ran.status_code == 200 and ran.json()["error"] is None, ran.text
    answered = visits.group_by("region").agg(pl.col("channel").n_unique())
    assert sorted(map(tuple, ran.json()["rows"])) == sorted(answered.rows()) == [("East", 1), ("West", 2)]


def test_the_same_fact_kept_twice_on_a_table_is_one_fact_with_its_question_and_date(admin_client, world):
    say(world.dataset("orders"), "description", "One row per order.")
    say(world.dataset("orders"), "ai_instructions", "Amounts are in euros.")
    code = _code(world, "answer = orders.select(ff.col('amount').sum())")
    task_uuid = _task(1, "Which region sold most?", code, _sources(world), verdict="not_right")
    fact = 'For "Which region sold most?": revenue is the sum of amount.'
    url = f"/ai/assistant/tasks/{task_uuid}/fact"

    saved = admin_client.post(url, json={"kind": "table", "table_id": world.orders_id, "text": fact})
    again = admin_client.post(url, json={"kind": "table", "table_id": world.orders_id, "text": fact.upper()[:-1]})

    assert saved.status_code == 200, saved.text
    assert saved.json() == {"status": "accepted", "label": "as a fact on table orders", "too_long": False}
    assert again.json() == {"status": "kept", "label": "on table orders", "too_long": False}
    model = admin_client.get(f"/catalog/namespaces/{world.sales_id}/semantic-model").json()
    orders = next(t for t in model["tables"] if t["table_id"] == world.orders_id)
    assert orders["notes"] == [{"text": fact, "question": "Which region sold most?", "at": date.today().isoformat()}]
    assert (orders["description"], orders["ai_instructions"]) == ("One row per order.", "Amounts are in euros.")
    assert orders["facts"]["notes"]["rationale"] == "From the answer to: Which region sold most?"
    places = admin_client.get(f"/ai/assistant/tasks/{task_uuid}/knowledge").json()["places"]
    assert next(p for p in places if p["kind"] == "table" and p["table_id"] == world.orders_id)["kept"] == [fact]


def test_the_ask_tells_the_model_a_tables_facts_and_leaves_out_one_naming_a_kept_back_column(admin_client, world):
    say(world.dataset("orders"), "description", "One row per order.")
    code = _code(world, "answer = orders.select(ff.col('amount').sum())")
    task_uuid = _task(1, "Which region sold most?", code, _sources(world), verdict="not_right")
    fact = 'For "Which region sold most?": revenue is the sum of amount.'
    for text in (fact, "card_number holds the last four digits."):
        kept = admin_client.post(
            f"/ai/assistant/tasks/{task_uuid}/fact", json={"kind": "table", "table_id": world.orders_id, "text": text}
        )
        assert kept.status_code == 200, kept.text
    table = ask.TableSource(world.orders_id, "orders", world.key("orders"), world.sales_id)
    source = ask._Source("orders", "", {}, table, kept=["card_number"])

    about = ask._semantic_facts(PydanticUser(id=1, username="local_user"), [source])

    assert source.facts[0] == f"orders: One row per order.; facts: {fact}"
    assert (about.record()["notes"], about.record()["kept_back"]) == (1, 1)


def test_a_drafted_fact_kept_on_a_column_goes_into_its_facts_and_says_so_in_its_history(admin_client, world):
    say(world.field("orders", "amount"), "description", "Net of tax.")
    say(world.field("orders", "amount"), "ai_instructions", "Never negative.")
    code = _code(world, "answer = orders.select(ff.col('amount').sum())")
    task_uuid = _task(1, "Total amount?", code, _sources(world), verdict="not_right")
    blank = admin_client.post(
        f"/ai/assistant/tasks/{task_uuid}/fact",
        json={"kind": "column", "table_id": world.orders_id, "column": "amount", "text": "   "},
    )
    assert (blank.status_code, blank.json()["detail"]) == (422, knowledge.NO_TEXT)

    saved = admin_client.post(
        f"/ai/assistant/tasks/{task_uuid}/fact",
        json={"kind": "column", "table_id": world.orders_id, "column": "amount", "text": "In euros.", "drafted": True},
    )

    assert saved.status_code == 200, saved.text
    label = "as a fact on column orders.amount"
    assert saved.json() == {"status": "accepted", "label": label, "too_long": False}
    model = admin_client.get(f"/catalog/namespaces/{world.sales_id}/semantic-model").json()
    orders = next(t for t in model["tables"] if t["table_id"] == world.orders_id)
    amount = next(f for f in orders["fields"] if f["name"] == "amount")
    assert amount["facts"]["description"]["value"] == "Net of tax."
    assert amount["ai_instructions"] == "Never negative."
    assert [n["text"] for n in amount["notes"]] == ["In euros."]
    kept = amount["facts"]["notes"]
    assert (kept["status"], kept["source_kind"]) == ("accepted", "human")
    assert kept["rationale"] == "From the answer to: Total amount? Drafted by AI."

    long = admin_client.post(
        f"/ai/assistant/tasks/{task_uuid}/fact",
        json={"kind": "table", "table_id": world.orders_id, "text": "Amounts " + "x" * ask.DESCRIPTION_CHARS},
    )
    assert (long.status_code, long.json()["too_long"]) == (200, True)


def test_a_fact_past_the_most_a_table_keeps_is_refused_in_words_a_person_reads(admin_client, world):
    held = [{"text": f"Fact {i}."} for i in range(50)]
    proposal = {"kind": "table", "table_id": world.orders_id, "attribute": "notes", "value": held}
    stored = admin_client.post(
        f"/catalog/namespaces/{world.sales_id}/semantic-model/proposals", json={"proposals": [proposal]}
    )
    assert stored.status_code == 200, stored.text
    code = _code(world, "answer = orders.select(ff.col('amount').sum())")
    task_uuid = _task(1, "Total amount?", code, _sources(world), verdict="not_right")

    one_more = {"kind": "table", "table_id": world.orders_id, "text": "One more."}
    refused = admin_client.post(f"/ai/assistant/tasks/{task_uuid}/fact", json=one_more)

    assert (refused.status_code, refused.json()["detail"]) == (
        422,
        "A table or a column holds at most 50 facts. Remove one first.",
    )


def test_the_fact_draft_writes_a_record_of_what_it_sent(admin_client, world, monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    say(world.field("orders", "card_number"), "confidentiality", "restricted")
    task_uuid = _task(1, "Total amount?", _code(world, "answer = orders.select(ff.col('amount').sum())"), _sources(world))
    fake_litellm(monkeypatch, then=json.dumps({"place": 1, "text": "In euros."}))

    drafted = admin_client.post(
        f"/ai/assistant/tasks/{task_uuid}/fact/draft", json={"reason": "amounts are in euros", "provider": "openai"}
    )

    assert drafted.status_code == 200, drafted.text
    body = drafted.json()
    assert (body["place_index"], body["text"]) == (1, "In euros.")
    kept = record.read(1, body["record_id"])
    assert (kept["kind"], kept["status"], kept["outcome"]) == ("fact_draft", "done", "answered")
    assert kept["request"] == {"task_id": task_uuid, "reason": "amounts are in euros"}
    assert kept["sent"] == {
        "level": "structure",
        "sources": [
            {"name": world.key("orders"), "kind": "table", "columns": 1, "rows_sampled": 0, "columns_kept_back": 1},
            {"name": world.key("customers"), "kind": "table", "columns": 0, "rows_sampled": 0, "columns_kept_back": 0},
        ],
        "facts": {},
        "calls": ["fact_draft"],
        "on_device": False,
    }


def test_a_reversed_join_is_refused_with_the_join_checks_sentence(admin_client, world):
    code = _code(world, "answer = customers.join(orders, on='customer_id')")
    task_uuid = _task(1, "Orders per customer?", code, _sources(world), verdict="right")

    refused = admin_client.post(f"/ai/assistant/tasks/{task_uuid}/remember", json={"index": 0})

    assert refused.status_code == 422, refused.text
    assert refused.json()["detail"].startswith("This join is the wrong way round")


def test_an_answer_over_a_file_only_can_keep_no_fact(admin_client, tmp_path):
    path = str(tmp_path / "sales.csv")
    code = f"import flowfile as ff\nsales = ff.read_csv({path!r})\nanswer = sales.select(ff.col('amount').sum())\n"
    task_uuid = _task(1, "Total amount?", code, [{"path": path}], verdict="not_right")

    body = admin_client.get(f"/ai/assistant/tasks/{task_uuid}/knowledge").json()

    assert body == {"can_save": False, "why_not": knowledge.NO_TABLE, "joins": [], "measures": [], "places": []}


def test_another_persons_answer_reads_as_missing_on_every_route(admin_client, new_user):
    with get_db_context() as db:
        other_id = new_user(db)
        db.commit()
    base = f"/ai/assistant/tasks/{_task(other_id, 'Theirs?', 'import flowfile as ff', [], verdict='right')}"

    answers = [
        admin_client.get(f"{base}/knowledge"),
        admin_client.post(f"{base}/fact/draft", json={"reason": "wrong period"}),
        admin_client.post(f"{base}/fact", json={"kind": "table", "table_id": 1, "text": "One row per order."}),
        admin_client.post(f"{base}/remember", json={"index": 0}),
        admin_client.post(f"{base}/metric", json={"table_id": 1, "column": "amount", "aggregate": "sum", "name": "x"}),
    ]

    assert [a.status_code for a in answers] == [404, 404, 404, 404, 404]


def test_examples_are_the_persons_own_right_answers_over_the_same_tables(new_user):
    with get_db_context() as db:
        owner_id, other_id = new_user(db), new_user(db)
        db.commit()
    both = [{"table_id": 9001, "name": "shop.sales.orders"}, {"table_id": 9002, "name": "shop.crm.customers"}]
    older = _task(owner_id, "Which city sold most?", "code older", both, verdict="right")
    newer = _task(owner_id, "Total per city?", "code newer", both, verdict="right")
    _task(owner_id, "Wrong one?", "code wrong", both, verdict="not_right")
    _task(owner_id, "Not judged?", "code not judged", both)
    _task(owner_id, "One table?", "code one table", both[:1], verdict="right")
    _task(other_id, "Theirs?", "code theirs", both, verdict="right")

    found = knowledge.examples_for(owner_id, [9002, 9001], [])

    assert [(a.task_id, a.question, a.code) for a in found] == [
        (newer, "Total per city?", "code newer"),
        (older, "Which city sold most?", "code older"),
    ]
    again = knowledge.same_question(owner_id, "  which CITY   sold most? ", [9001, 9002], [])
    assert again is not None and again.task_id == older
    assert knowledge.same_question(owner_id, "Which city sold most?", [9001], []) is None


def test_a_kept_answer_on_todays_date_or_judged_not_right_later_is_neither_offered_nor_an_example(new_user):
    with get_db_context() as db:
        owner_id = new_user(db)
        db.commit()
    tables = [{"table_id": 9101, "name": "shop.sales.orders"}]
    source = "import flowfile as ff\norders = ff.read_catalog_table('orders', namespace_full_name='shop.sales')\n"
    total = source + "answer = orders.select(ff.col('amount').sum())\n"
    since = source + (
        "recent = orders.filter(ff.col('ordered_on') >= ff.lit('2026-11-01'))\n"
        "answer = recent.select(ff.col('amount').sum())\n"
    )
    mean = source + "answer = orders.select(ff.col('amount').mean())\n"
    _task(owner_id, "Revenue last month?", total, tables, verdict="right")
    _task(owner_id, "Revenue since November?", since, tables, verdict="right")
    kept = _task(owner_id, "Total revenue?", total, tables, verdict="right")
    _task(owner_id, "Average order?", mean, tables, verdict="right")
    _task(owner_id, "Average order?", mean, tables, verdict="not_right")

    assert knowledge.same_question(owner_id, "Revenue last month?", [9101], []) is None
    assert knowledge.same_question(owner_id, "Revenue since November?", [9101], []) is None
    assert knowledge.same_question(owner_id, "Average order?", [9101], []) is None
    assert knowledge.same_question(owner_id, "Total revenue?", [9101], []).task_id == kept
    assert [a.task_id for a in knowledge.examples_for(owner_id, [9101], [])] == [kept]


def test_more_periods_count_as_today_and_an_answer_with_a_warning_is_offered_but_not_an_example(new_user):
    for question in (
        "Revenue over the last twelve months?",
        "Orders in the past few weeks?",
        "Sales in the latest month?",
        "Customers older than 90 days?",
        "Revenue month to date?",
        "Recent signups?",
    ):
        assert knowledge._depends_on_today(question, "answer = orders"), question
    for literal in ('"2025Q3"', '"Q3 2025"', '"FY2026"', '"Dec 2026"', '"202507"', "202507"):
        assert knowledge._depends_on_today("Revenue?", f"answer = orders.filter(ff.col('p') == {literal})"), literal

    with get_db_context() as db:
        owner_id = new_user(db)
        db.commit()
    tables = [{"table_id": 9201, "name": "shop.sales.orders"}]
    code = "import flowfile as ff\norders = ff.read_catalog_table('orders', namespace_full_name='shop.sales')\n"
    fan_out = [{"kind": "fan_out", "text": "This join returns more rows than orders has."}]
    plain = _task(owner_id, "Total revenue?", code + "answer = orders.select(ff.col('amount').sum())\n", tables, "right")
    warned = _task(owner_id, "Revenue with items?", code + "answer = orders\n", tables, "right", notes=fan_out)

    assert [a.task_id for a in knowledge.examples_for(owner_id, [9201], [])] == [plain]
    assert knowledge.same_question(owner_id, "Revenue with items?", [9201], []).task_id == warned
