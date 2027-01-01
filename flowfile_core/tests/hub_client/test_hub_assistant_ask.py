"""The assistant's ask, profile and Run again on a table a hub's catalog keeps, by the routes.

A hub table is named by its id in this Flowfile (negative). The route reads its row from the hub as the person, the
sandbox reads its storage on MinIO with the keys the hub vends to each run of it, and the worker counts: the hub is
asked for the tree, the table, the facts and the keys, and computes nothing. A table the hub does not answer the
person for is an unknown table before anything is vended or sent to a model. The approved metric of a hub schema
answers first, with the number its own query gives, and opens as a flow of readers by qualified name.

A question that names no table finds a hub table when it is asked from that table's schema or catalog, or names it:
the menu holds it with its accepted description and without a column kept from AI, and holds nothing of the hub's for
someone the hub closes out. The chat reads a hub table and schema on the page the same way.

The module skips when MinIO is not available, and every test skips without the session worker, which reads the rows.
"""

import json
from collections import Counter
from pathlib import Path

import httpx
import pytest

from flowfile_core import flow_file_handler
from flowfile_core.ai import chat_routes
from flowfile_core.ai.providers.base import StreamChunk
from flowfile_core.assistant import knowledge
from flowfile_core.catalog import table_sources
from flowfile_core.configs.settings import FEATURE_FLAG_AI
from flowfile_core.notebook.runner import install_notebook_runner
from tests.ai.fake_providers import fake_litellm
from tests.flowfile.execution import test_hub_tables_e2e as e2e
from tests.hub_client import test_hub_semantic_compute as compute
from tests.test_catalog_cloud_virtual import requires_minio

pytestmark = [requires_minio, pytest.mark.usefixtures("running_worker")]
serve_fake, store, seeded, api = e2e.serve_fake, e2e.store, compute.seeded, compute.api

QUESTION = "How many rows are there per country?"
BY_COUNTRY = '```python\nanswer = orders.group_by(["country"]).agg(ff.col("id").count().alias("rows"))\n```'
TOTAL = '```python\nanswer = orders.group_by([]).agg(ff.col("amount").sum().alias("total"))\n```'
ORDER_COUNT = '{"metric": "order_count", "dimensions": [], "filters": []}'
PROFILED = '{"summary": "Orders by country.", "questions": ["Which country orders most?"]}'


class ClosedHub(compute.SemanticHub):
    """The semantic fake, answering the accounts in ``closed`` as a hub answers someone with no grant on the schema:
    an empty tree and an unknown table, by id and by name."""

    closed: frozenset[str] = frozenset()

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if self._bearer_user(request) in self.closed and path.startswith(("/catalog/tables", "/catalog/namespaces")):
            if path == "/catalog/namespaces/tree":
                return httpx.Response(200, json=[])
            return httpx.Response(404, json={"detail": "Catalog table not found"})
        return super().handle(request)


@pytest.fixture(autouse=True)
def _assistant(monkeypatch):
    install_notebook_runner()
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    monkeypatch.delenv("FLOWFILE_AI_SEND_DATA", raising=False)
    original = FEATURE_FLAG_AI.value
    FEATURE_FLAG_AI.set(True)
    try:
        yield
    finally:
        FEATURE_FLAG_AI.set(original)


@pytest.fixture
def hub(seeded):
    """A served hub with ``orders`` in ``sales`` on MinIO and its facts; user 1 is connected to it as ``ana``."""
    fake = ClosedHub({"ana": "s3cret", "bo": "b0"})
    fake.url = seeded(fake)
    compute._connect(1, fake.url)
    fake.calls.clear()
    return fake


def _ask(api, **body) -> dict:
    started = api.post("/ai/assistant/ask", json={"provider": "openai", **body})
    assert started.status_code == 200, started.text
    return api.get(f"/ai/assistant/tasks/{started.json()['id']}").json()


def _name(hub) -> str:
    return f"{hub.root['name']}.sales.orders"


def _hub_calls(hub) -> Counter:
    """The catalog requests the hub got, by kind."""
    kinds = Counter()
    for path, _query in hub.catalog_calls:
        tree = path == "/catalog/namespaces/tree"
        kinds["tree" if tree else "table" if path.startswith("/catalog/tables") else path] += 1
    return kinds


def test_a_question_on_a_hub_table_is_answered_from_its_storage_equal_to_a_count_by_hand(api, hub, monkeypatch):
    recorder = fake_litellm(monkeypatch, [BY_COUNTRY])
    orders = compute._orders_id(hub)

    task = _ask(api, question=QUESTION, table_ids=[orders])

    assert (task["status"], task["outcome"]) == ("done", "answer"), task
    assert {country: rows for country, rows in task["table"]["rows"]} == Counter(e2e.ORDERS["country"])
    assert task["tables"] == [{"table_id": orders, "name": _name(hub)}]
    assert (
        f"ff.read_catalog_table('orders', namespace_full_name='{hub.root['name']}.sales', source='hub')"
        in (task["code"])
    )
    assert task["sent"]["sources"][0]["name"] == _name(hub) and task["sent"]["level"] == "structure"
    assert len(recorder.calls) == 1 and "country" in recorder.first_prompt()
    asked = ["sql" if c["run_id"].startswith("sql-") else "run" for c in hub.vend_calls]
    assert asked == ["sql", "run", "run"], "the menu's known values, the answer and its count check; no probe"
    assert all(c["read_namespace_ids"] == [hub.sales["id"]] and not c["write_namespace_ids"] for c in hub.vend_calls)
    assert set(_hub_calls(hub)) == {"tree", "table", "/hub/vend"}, _hub_calls(hub)
    assert all(path.endswith("/facts") for _method, path in hub.semantic_calls)


def test_code_that_needs_a_hub_tables_columns_when_it_is_built_is_built(api, hub, monkeypatch):
    largest = '```python\nanswer = orders.sort(["amount"], descending=[True]).head(1).select(["id", "amount"])\n```'
    recorder = fake_litellm(monkeypatch, [largest, largest])
    top = max(zip(e2e.ORDERS["amount"], e2e.ORDERS["id"], strict=True))

    task = _ask(api, question="Which order is the largest?", table_ids=[compute._orders_id(hub)])

    assert (task["status"], task["outcome"]) == ("done", "answer"), task
    assert task["table"]["rows"] == [[top[1], top[0]]] and len(recorder.calls) == 1, "no repair round"


def test_what_goes_back_to_the_model_after_a_failed_build_names_no_kept_column_of_a_hub_table(api, hub, monkeypatch):
    compute._kept_country(hub)
    wrong = '```python\nanswer = orders.sort(["nope"], descending=[True]).head(1)\n```'
    recorder = fake_litellm(monkeypatch, [wrong, TOTAL])

    task = _ask(api, question="What do the amounts add up to?", table_ids=[compute._orders_id(hub)])

    assert task["outcome"] == "answer" and len(recorder.calls) == 2, task
    sent_back = recorder.calls[1][-1]["content"]
    assert "amount" in sent_back and "country" not in sent_back, "the columns that may go, and no other"


def test_a_column_kept_from_ai_in_a_hub_table_reaches_no_prompt(api, hub, monkeypatch):
    compute._kept_country(hub)
    recorder = fake_litellm(monkeypatch, [TOTAL])

    task = _ask(api, question="What do the amounts add up to?", table_ids=[compute._orders_id(hub)], send_values=True)

    assert task["outcome"] == "answer" and task["table"]["rows"] == [[sum(e2e.ORDERS["amount"])]], task
    assert task["sent"]["sources"][0]["columns_kept_back"] == 1
    said = recorder.first_prompt()
    assert "amount" in said and str(e2e.ORDERS["amount"][0]) in said, "the columns that may go went, with values"
    for word in [*compute.SECRET_WORDS, "country", *e2e.ORDERS["country"]]:
        assert word not in said, f"{word} reached the prompt"


def test_a_hub_table_the_hub_does_not_answer_for_is_an_unknown_table(api, hub, monkeypatch):
    recorder = fake_litellm(monkeypatch, [BY_COUNTRY, BY_COUNTRY])
    orders = compute._orders_id(hub)
    task = _ask(api, question=QUESTION, table_ids=[orders])
    assert task["outcome"] == "answer", task
    asked, vends = len(recorder.calls), len(hub.vend_calls)
    unknown = api.post("/ai/assistant/ask", json={"provider": "openai", "question": QUESTION, "table_ids": [-999]})

    hub.closed = frozenset({"ana"})
    closed = [
        api.post("/ai/assistant/ask", json={"provider": "openai", "question": QUESTION, "table_ids": [orders]}),
        api.post("/ai/assistant/ask", json={"provider": "openai", "question": "And by id?", "follows": task["id"]}),
        api.post("/ai/assistant/profile", json={"provider": "openai", "table_id": orders}),
        api.post(f"/ai/assistant/tasks/{task['id']}/rerun"),
    ]

    assert unknown.status_code == 404, unknown.text
    for answered in closed:
        assert (answered.status_code, answered.json()) == (404, unknown.json()), answered.text
    assert (len(recorder.calls), len(hub.vend_calls)) == (asked, vends), "nothing was sent and nothing vended"
    zero = api.post("/ai/assistant/ask", json={"provider": "openai", "question": QUESTION, "table_ids": [0]})
    assert zero.status_code == 422


def test_an_answer_on_a_hub_table_runs_again_and_is_followed_up_as_the_same_sign_in_only(api, hub, seeded, monkeypatch):
    recorder = fake_litellm(monkeypatch, [BY_COUNTRY, TOTAL])
    orders = compute._orders_id(hub)
    task = _ask(api, question=QUESTION, table_ids=[orders])

    again = api.post(f"/ai/assistant/tasks/{task['id']}/rerun")
    followed = _ask(api, question="And what do the amounts add up to?", follows=task["id"])

    # Countries with the same count come in no promised order.
    assert again.status_code == 200 and sorted(again.json()["table"]["rows"]) == sorted(task["table"]["rows"]), again.text
    assert followed["outcome"] == "answer" and followed["table"]["rows"] == [[sum(e2e.ORDERS["amount"])]], followed
    assert followed["tables"] == task["tables"] and len(recorder.calls) == 2

    other = ClosedHub({"bo": "b0"})
    other.url = seeded(other)
    compute._connect(1, other.url, "bo", "b0")
    assert compute._orders_id(other) == orders and _name(other) != _name(hub), "the same id names another table"

    rerun = api.post(f"/ai/assistant/tasks/{task['id']}/rerun")
    follow = api.post("/ai/assistant/ask", json={"provider": "openai", "question": "By id?", "follows": task["id"]})

    assert (rerun.status_code, follow.status_code) == (404, 404), (rerun.text, follow.text)
    assert other.vend_calls == [] and len(recorder.calls) == 2


def test_a_hub_table_is_profiled_with_its_kept_back_column_out_of_the_prompt(api, hub, monkeypatch):
    compute._kept_country(hub)
    recorder = fake_litellm(monkeypatch, then=PROFILED)
    started = api.post("/ai/assistant/profile", json={"provider": "openai", "table_id": compute._orders_id(hub)})
    assert started.status_code == 200, started.text

    task = api.get(f"/ai/assistant/tasks/{started.json()['id']}").json()

    assert (task["kind"], task["outcome"], task["profile"]["rows"]) == ("profile", "answer", 5), task
    columns = {c["name"]: c for c in task["profile"]["columns"]}
    assert columns["country"]["kept_back"] and not columns["amount"]["kept_back"]
    assert task["sent"]["sources"] == [
        {"name": _name(hub), "kind": "table", "columns": 2, "rows_sampled": 0, "columns_kept_back": 1}
    ]
    assert len(recorder.calls) == 1 and "amount" in recorder.first_prompt()
    assert "country" not in recorder.first_prompt()
    assert len(hub.vend_calls) == 1


def test_an_answer_on_a_hub_table_keeps_no_fact_here_and_says_where_to_propose_it(api, hub, monkeypatch):
    fake_litellm(monkeypatch, [BY_COUNTRY])
    task = _ask(api, question=QUESTION, table_ids=[compute._orders_id(hub)])
    hub.semantic_calls.clear()

    read = api.get(f"/ai/assistant/tasks/{task['id']}/knowledge")
    kept = api.post(f"/ai/assistant/tasks/{task['id']}/remember", json={"index": 0})

    assert read.status_code == 200 and read.json()["can_save"] is False, read.text
    assert read.json()["why_not"] == knowledge.IN_ITS_MODEL and "hub" not in knowledge.IN_ITS_MODEL.lower()
    assert (kept.status_code, kept.json()["detail"]) == (422, knowledge.IN_ITS_MODEL)
    assert hub.semantic_calls == [], "nothing was written to the hub's model"


def test_the_approved_metric_of_a_hub_schema_answers_first_with_its_own_number_and_opens_as_a_flow(
    api, hub, monkeypatch
):
    recorder = fake_litellm(monkeypatch, [ORDER_COUNT])
    orders = compute._orders_id(hub)
    own = api.post(f"{compute._model(hub)}/query", json={"metric": "order_count"}).json()

    task = _ask(api, question="What is our order count?", table_ids=[orders])

    assert (task["outcome"], task["sentence"]) == ("answer", "order_count is 5."), task
    assert task["table"]["rows"] == own["rows"] == [[len(e2e.ORDERS["id"])]]
    assert task["metric"]["name"] == "order_count" and task["uses"] == ["order_count"]
    assert task["sent"]["calls"] == ["metric"] and len(recorder.calls) == 1
    assert task["sent"]["sources"][0]["name"] == _name(hub)

    opened = api.post(f"/ai/assistant/tasks/{task['id']}/open")
    assert opened.status_code == 200, opened.text
    flow = flow_file_handler.get_flow(opened.json()["flow_id"], 1)
    try:
        [reader] = [node for node in flow.nodes if node.node_type == "catalog_reader"]
        [sql] = [node for node in flow.nodes if node.node_type == "sql_query"]
        assert (reader.setting_input.source, reader.setting_input.catalog_full_table_name) == ("hub", _name(hub))
        assert sql.setting_input.sql_query_input.sql_code == task["code"]
        vends = len(hub.vend_calls)
        ran = flow.run_graph()
        assert ran.success, [step.error for step in ran.node_step_result]
        assert len(hub.vend_calls) == vends + 1, "the draft's run asks for its own keys, as any flow's run"
    finally:
        saved = Path(flow.flow_settings.path)
        flow_file_handler.delete_flow(flow.flow_id, 1)
        saved.unlink(missing_ok=True)

    again = api.post(f"/ai/assistant/tasks/{task['id']}/rerun")

    assert again.status_code == 200 and again.json()["sentence"] == "order_count is 5.", again.text
    assert again.json()["metric"]["name"] == "order_count" and len(recorder.calls) == 1


NOTHING_FITS = json.dumps({"tables": [], "none": "Nothing fits."})


def _menu(api, monkeypatch, question: str, near: int | None = None) -> tuple[list[str], dict]:
    """The table lines of the finder's menu for ``question`` asked near the namespace ``near``, with the task; no line
    when no menu went to a model."""
    recorder = fake_litellm(monkeypatch, [NOTHING_FITS])
    task = _ask(api, question=question, find_tables=True, **({"near": {"namespace_id": near}} if near else {}))
    assert task["reason"] == "no_table_found", task
    lines = recorder.first_prompt().splitlines() if recorder.calls else []
    return [line for line in lines if line.startswith("- ")], task


def test_a_question_asked_on_a_hub_schemas_page_finds_its_table_and_answers_from_it(api, hub, monkeypatch):
    from glosslayer.ledger import Proposal

    name, orders = _name(hub), compute._orders_id(hub)
    described = Proposal(f"dataset:{name}", "description", "One row per order placed.")
    compute._state(hub, [*compute._kept_facts(hub), described])
    recorder = fake_litellm(monkeypatch, [json.dumps({"tables": [name]}), TOTAL])

    task = _ask(
        api, question="What do the amounts add up to?", find_tables=True, near={"namespace_id": -hub.sales["id"]}
    )

    menu = recorder.first_prompt().split("## Tables", 1)[1]
    assert f"- {name}: One row per order placed." in menu and "amount (Int64)" in menu
    for word in [*compute.SECRET_WORDS, "country", *e2e.ORDERS["country"]]:
        assert word not in menu + recorder.calls[1][-1]["content"], f"{word} reached a prompt"
    assert task["outcome"] == "answer" and task["table"]["rows"] == [[sum(e2e.ORDERS["amount"])]], task
    assert task["picked"] == task["tables"] == [{"table_id": orders, "name": name}]
    assert task["sent"]["calls"] == ["find", "ask"]
    assert task["sent"]["looked_first"] == {"kind": "schema", "name": "sales"}
    [offered] = [s for s in task["sent"]["sources"] if s.get("offered")]
    assert (offered["name"], offered["near"], offered["chosen"], offered["columns_kept_back"]) == (name, True, True, 1)


def test_an_ask_that_finds_no_table_names_the_columns_kept_from_ai_that_the_model_was_not_shown(api, hub, monkeypatch):
    compute._kept_country(hub)
    recorder = fake_litellm(monkeypatch, [json.dumps({"tables": [], "none": "Nothing listed is about places."})])

    task = _ask(api, question="Which country buys most?", find_tables=True, near={"namespace_id": -hub.sales["id"]})

    assert (task["outcome"], task["reason"]) == ("abstain", "no_table_found"), task
    assert task["detail"] == "Kept from AI, so no question about them is answered: country."
    menu = recorder.first_prompt().split("## Tables")[-1].split("## Question")[0]
    assert "amount" in menu and "country" not in menu


def test_a_hub_table_is_on_the_menu_near_its_page_or_named_and_never_for_someone_closed_out(api, hub, monkeypatch):
    name, sales, root = _name(hub), -hub.sales["id"], -hub.root["id"]
    table_sources._listed.clear()
    hub.catalog_calls.clear()

    elsewhere, _task = _menu(api, monkeypatch, "How much did it rain last week?")
    named, _task = _menu(api, monkeypatch, "How many orders are there?")
    in_schema, at_schema = _menu(api, monkeypatch, "How much did it rain last week?", sales)
    in_catalog, at_catalog = _menu(api, monkeypatch, "How much did it rain last week?", root)

    assert elsewhere == [] and named == in_schema == in_catalog == [f"- {name}"]
    assert at_schema["sent"]["looked_first"] == {"kind": "schema", "name": "sales"}
    assert at_catalog["sent"]["looked_first"] == {"kind": "catalog", "name": hub.root["name"]}
    assert _hub_calls(hub)["tree"] == 1, "four menus in a row read the tree kept for the person once"

    hub.closed = frozenset({"ana"})
    table_sources._listed.clear()
    vends = len(hub.vend_calls)
    for near in (None, sales, root):
        listed, task = _menu(api, monkeypatch, "How many orders are there?", near)
        assert listed == [] and hub.root["name"] not in json.dumps(task), task
    assert len(hub.vend_calls) == vends


def test_an_ask_that_sends_a_kept_hub_table_again_is_refused_when_the_id_names_another_table(api, hub, monkeypatch):
    recorder = fake_litellm(monkeypatch, [BY_COUNTRY])
    orders = compute._orders_id(hub)
    body = {"provider": "openai", "question": QUESTION, "table_ids": [orders]}

    other = api.post("/ai/assistant/ask", json={**body, "table_names": {str(orders): "another.sales.orders"}})
    same = _ask(api, question=QUESTION, table_ids=[orders], table_names={str(orders): _name(hub)})

    many = api.post("/ai/assistant/ask", json={**body, "table_names": {str(-i): "a.b.c" for i in range(1, 9)}})

    assert other.status_code == 404 and other.json()["detail"] == "Catalog table not found", other.text
    assert same["outcome"] == "answer" and len(recorder.calls) == 1, same
    assert many.status_code == 422, many.text


def test_the_chat_reads_a_hub_table_and_schema_on_the_page_as_the_person(api, hub, monkeypatch):
    compute._kept_country(hub)
    seen: list[str] = []

    class Recording:
        name, model, supports_tools, supports_streaming = "openai", "gpt-test", True, True

        def stream(self, messages, **_kw):
            seen[:] = [m.content or "" for m in messages]

            async def chunks():
                yield StreamChunk(content_delta="ok")
                yield StreamChunk(finish_reason="stop")

            return chunks()

    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: Recording())
    name = _name(hub)
    refs = [{"kind": "table", "id": compute._orders_id(hub)}, {"kind": "namespace", "id": -hub.sales["id"]}]

    def chat() -> tuple[str, list]:
        body = {"provider": "openai", "messages": [{"role": "user", "content": "What is this?"}]}
        response = api.post("/ai/chat/stream", json={**body, "page": {"name": "catalog", "refs": refs}})
        assert response.status_code == 200, response.text
        done = json.loads(response.text.split("event: done\ndata: ", 1)[1].split("\n", 1)[0])
        return next(m for m in seen if m.startswith("## On the page")), done["sent"]["sources"]

    page, sources = chat()

    assert f"Table {name}" in page and "amount (Int64)" in page and "1 column kept back from AI." in page
    assert f"Schema {hub.root['name']}.sales" in page and "Tables in it the person may read (1): orders" in page
    for word in [*compute.SECRET_WORDS, "country"]:
        assert word not in page, f"{word} reached the chat"
    assert not any(word in message for word in compute.SECRET_WORDS for message in seen)
    assert [(s["name"], s["kind"]) for s in sources] == [(name, "table"), (f"{hub.root['name']}.sales", "namespace")]

    hub.closed = frozenset({"ana"})
    table_sources._listed.clear()
    page, sources = chat()

    assert "2 more items on the page left out" in page and sources == []
    assert hub.root["name"] not in "\n".join(seen)


def test_the_hubs_tree_is_kept_for_the_steps_of_one_question_and_never_for_another_sign_in(hub):
    hub.catalog_calls.clear()

    def trees() -> int:
        return _hub_calls(hub)["tree"]

    first = table_sources.listed_tree(1)
    again = table_sources.listed_tree(1)

    assert [root.name for root in first] == [root.name for root in again] == [hub.root["name"]] and trees() == 1

    compute._connect(1, hub.url, "bo", "b0")
    table_sources.listed_tree(1)
    assert trees() == 2, "another sign-in reads the tree anew"

    hub.closed = frozenset({"ana"})
    compute._connect(1, hub.url)

    assert table_sources.listed_tree(1) == [], "and is never answered the tree kept for the one before"


def test_a_reader_of_a_hub_table_keeps_its_catalog_in_exported_code(hub):
    from flowfile_core.flowfile.code_generator import export_flow_to_flowframe
    from flowfile_core.schemas import input_schema
    from tests.flowfile.execution.graph_helpers import add_promise, make_graph

    graph = make_graph(9931)
    add_promise(graph, 1, "catalog_reader")
    reader = input_schema.NodeCatalogReader(
        flow_id=9931,
        node_id=1,
        user_id=1,
        source="hub",
        catalog_full_table_name=_name(hub),
        catalog_table_name="orders",
    )
    graph.add_catalog_reader(reader)

    code = export_flow_to_flowframe(graph)

    assert f'namespace_full_name="{hub.root["name"]}.sales",' in code and 'source="hub",' in code, code
