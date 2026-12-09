"""What a judged answer adds to the semantic model: the joins its code made, each saying whether the model holds it; a
fact saved on a column goes first in its description, counts at once on a desktop, says when the text is longer than
the ask sends and names the answer's question in its history; the fact draft writes a record of what it sent; a
reversed join is refused with the join check's sentence; an answer over a file only keeps nothing; another person's answer reads as missing; only the person's own
right answers over the same tables are examples, and a right answer to the same question is found, unless the question
or its code depends on today's date or a later Not right was given to its code."""

import json
from types import SimpleNamespace

import pytest

from flowfile_core.ai import record
from flowfile_core.ai.providers import _litellm_base
from flowfile_core.assistant import knowledge, tasks
from flowfile_core.database.connection import get_db_context
from tests.semantic.world import build_world, drop_world, say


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
        task_id, task_uuid = task.id, task.task_uuid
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


def test_a_fact_saved_on_a_column_goes_first_says_when_too_long_and_names_its_question(admin_client, world):
    say(world.field("orders", "amount"), "description", "Net of tax.")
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
    assert saved.json() == {"status": "accepted", "label": "Column orders.amount", "too_long": False}
    model = admin_client.get(f"/catalog/namespaces/{world.sales_id}/semantic-model").json()
    orders = next(t for t in model["tables"] if t["table_id"] == world.orders_id)
    fact = next(f for f in orders["fields"] if f["name"] == "amount")["facts"]["description"]
    assert (fact["value"], fact["status"], fact["source_kind"]) == ("In euros. Net of tax.", "accepted", "human")
    assert fact["rationale"] == "From the answer to: Total amount? The words were drafted by AI."

    say(world.dataset("orders"), "description", "Orders as the shop took them. " + "x" * 380)
    long = admin_client.post(
        f"/ai/assistant/tasks/{task_uuid}/fact",
        json={"kind": "table", "table_id": world.orders_id, "text": "One row per order line."},
    )
    assert (long.status_code, long.json()["too_long"]) == (200, True)


def test_the_fact_draft_writes_a_record_of_what_it_sent(admin_client, world, monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    say(world.field("orders", "card_number"), "confidentiality", "restricted")
    task_uuid = _task(1, "Total amount?", _code(world, "answer = orders.select(ff.col('amount').sum())"), _sources(world))

    async def acompletion(**kwargs):
        message = SimpleNamespace(content=json.dumps({"place": 1, "text": "In euros."}), tool_calls=None)
        return SimpleNamespace(choices=[SimpleNamespace(message=message, finish_reason="stop")], usage=None)

    monkeypatch.setattr(_litellm_base, "_lazy_litellm", lambda: SimpleNamespace(acompletion=acompletion))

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

    assert body == {"can_save": False, "why_not": knowledge.NO_TABLE, "joins": [], "places": []}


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
    ]

    assert [a.status_code for a in answers] == [404, 404, 404, 404]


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
