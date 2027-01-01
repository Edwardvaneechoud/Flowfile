"""A remote catalog's table the browser kept from an earlier sign-in, sent again with its name: its id is that
catalog's own count, so once it names another table a profile of it is a 404 and a chat on a page holding it leaves it
out. The remote catalog is a stub with one table; no hub and no worker is needed."""

import json

import pytest

from flowfile_core.ai import chat_routes
from flowfile_core.assistant import profile, routes
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import AssistantTask
from tests.ai.test_chat_page import _Recording
from tests.assistant.test_find_tables import _Remote, _remote_tree, lake  # noqa: F401

NAME = "lake.trade.invoices"


class _Kept(_Remote):
    """The remote catalog of the finder's tests, answering a table's own row too."""

    def table(self, user_id, table_id):
        for schema in self.listed[0].children:
            for table in schema.tables:
                if table.id == table_id:
                    return table.model_copy(update={"qualified_name": f"lake.{schema.name}.{table.name}"})
        raise LookupError("No such table")


@pytest.fixture
def invoices(lake) -> int:  # noqa: F811
    """The id that names :data:`NAME` for the person now."""
    tree = _remote_tree(("lake", None, {"trade": [("invoices", "physical")]}))
    lake(_Kept(tree))
    return tree[0].children[0].tables[0].id


def test_a_profile_of_a_kept_table_whose_id_names_another_one_now_is_an_unknown_table(client, invoices, monkeypatch):
    profiled = []
    monkeypatch.setattr(profile, "run_task", lambda _id, _user, _provider, request: profiled.append(request.table))
    monkeypatch.setattr(routes, "resolve", lambda *_a, **_k: _Recording())

    def start(**named):
        return client.post("/ai/assistant/profile", json={"provider": "openai", "table_id": invoices, **named})

    other = start(table_name="other.trade.invoices")
    assert other.status_code == 404 and other.json()["detail"] == "Catalog table not found", other.text
    assert profiled == []

    kept, unnamed = start(table_name=NAME), start()
    assert (kept.status_code, unnamed.status_code) == (200, 200), kept.text
    assert [table.qualified_name for table in profiled] == [NAME, NAME]
    with get_db_context() as db:
        task = db.query(AssistantTask).filter_by(task_uuid=kept.json()["id"]).one()
        assert "table_name" not in json.loads(task.request_json)


@pytest.mark.parametrize(("name", "reads"), [(NAME, True), (None, True), ("other.trade.invoices", False)])
def test_a_chat_leaves_out_a_kept_table_whose_id_names_another_one_now(client, invoices, monkeypatch, name, reads):
    provider = _Recording()
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: provider)
    ref = {"kind": "table", "id": invoices, **({"name": name} if name else {})}
    body = {"provider": "openai", "messages": [{"role": "user", "content": "What is this?"}]}

    response = client.post("/ai/chat/stream", json={**body, "page": {"name": "catalog", "refs": [ref]}})

    assert response.status_code == 200, response.text
    sources = json.loads(response.text.split("event: done\ndata: ", 1)[1].split("\n", 1)[0])["sent"]["sources"]
    page = next(m for m in provider.seen if m.startswith("## On the page"))
    assert (f"Table {NAME}" in page) is reads and ("1 more item on the page left out" in page) is not reads
    named = [s["name"] for s in sources if s["kind"] == "table" and s["name"].endswith("trade.invoices")]
    assert named == ([NAME] if reads else []), "tables other tests left in the catalog may be listed too"
    with get_db_context() as db:
        task = db.query(AssistantTask).filter_by(kind="chat").order_by(AssistantTask.id.desc()).first()
        assert json.loads(task.request_json)["page"]["refs"] == [{"kind": "table", "id": invoices}]
