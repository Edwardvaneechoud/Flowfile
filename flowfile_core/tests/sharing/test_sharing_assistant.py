"""On a shared server the assistant answers a person from what they may read: no route is switched off, the sandbox
reads a catalog table only for a person who may use it and words another person's like one that does not exist, and an
ask, its task and its record are the asker's own."""

import re

from fastapi.routing import APIRoute, iter_route_contexts

from flowfile_core import main
from flowfile_core.assistant import sandbox
from tests.ai.fake_providers import fake_litellm
from tests.semantic.world import build_world, drop_world, reset_process_state

_BODY = {
    "question": "Which city sold the most?",
    "files": ["sales.csv"],
    "file": "sales.csv",
    "provider": "openai",
    "verdict": "right",
    "flow_id": 1,
    "text": "SELECT 1",
}
"""One body every assistant route reads as valid; none of it names anything the caller has."""

_BY_SEGMENT = (
    '```python\nanswer = customers.group_by(["segment"]).agg(ff.col("customer_id").count().alias("customers"))'
    '.sort(["customers"], descending=[True])\n```'
)


def _assistant_routes() -> list[tuple[str, str]]:
    """Every live ``/ai/assistant`` route by its mounted path (routers stay nested in ``app.routes``)."""
    return sorted(
        (method, route.path)
        for route in iter_route_contexts(main.app.routes)
        if isinstance(route.original_route, APIRoute) and route.path.startswith("/ai/assistant")
        for method in route.methods
    )


def _read(world, table: str = "customers") -> str:
    return (
        "import flowfile as ff\n"
        f"{table} = ff.read_catalog_table('{table}', namespace_full_name='{world.catalog}.crm')\n"
        f"answer = {table}\n"
    )


def test_no_assistant_route_is_switched_off_on_a_shared_server(client_for, ai_enabled):
    alice = client_for("alice")
    routes = _assistant_routes()
    assert len(routes) >= 9

    for method, path in routes:
        url = re.sub(r"\{[^}]+\}", "00000000-0000-0000-0000-000000000000", path)
        response = alice.request(method, url, json=_BODY if method == "POST" else None)
        switched_off = response.status_code == 404 and response.json().get("detail") == "Not Found"
        assert not switched_off, (method, path)
        assert response.status_code < 500, (method, path, response.status_code, response.text[:200])


def test_the_sandbox_reads_a_catalog_table_only_for_a_person_who_may_use_it(
    users, group_factory, grant_factory, running_worker
):
    alice, bob = users["alice"].id, users["bob"].id
    reset_process_state()
    world = build_world(owner_id=alice)
    try:
        not_theirs = sandbox.run(_read(world), bob)
        no_such = sandbox.run(_read(world, "nothere"), bob)

        assert not_theirs.rows is None and no_such.rows is None
        assert not_theirs.refusal == no_such.refusal.replace("nothere", "customers")
        assert "was not found" in not_theirs.refusal

        own = sandbox.run(_read(world), alice)
        assert (own.refusal, own.error) == (None, None)
        assert own.rows.height == 3

        team = group_factory("sandbox-team", users["admin"].id, {alice: "owner", bob: "member"})
        grant_factory("catalog_table", world.customers_id, team, granted_by=alice)

        shared = sandbox.run(_read(world), bob)
        assert (shared.refusal, shared.error) == (None, None)
        assert sorted(shared.rows["segment"].to_list()) == ["Business", "Retail", "Retail"]
    finally:
        drop_world(world)


def test_an_ask_on_a_shared_server_is_the_askers_own(
    users, client_for, group_factory, grant_factory, ai_enabled, monkeypatch, running_worker
):
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    alice, bob = users["alice"].id, users["bob"].id
    reset_process_state()
    world = build_world(owner_id=alice)
    try:
        as_bob, as_alice = client_for("bob"), client_for("alice")
        body = {"provider": "openai", "question": "How many customers per segment?", "table_ids": [world.customers_id]}

        refused = as_bob.post("/ai/assistant/ask", json=body)
        assert refused.status_code in (403, 404), refused.text

        team = group_factory("ask-team", users["admin"].id, {alice: "owner", bob: "member"})
        grant_factory("catalog_table", world.customers_id, team, granted_by=alice)
        fake_litellm(monkeypatch, [_BY_SEGMENT])

        started = as_bob.post("/ai/assistant/ask", json=body)
        assert started.status_code == 200, started.text
        task_id = started.json()["id"]
        task = as_bob.get(f"/ai/assistant/tasks/{task_id}").json()

        assert (task["status"], task["outcome"]) == ("done", "answer"), task
        assert "Retail" in task["sentence"]
        assert as_alice.get(f"/ai/assistant/tasks/{task_id}").status_code == 404
        assert as_alice.post(f"/ai/assistant/tasks/{task_id}/open").status_code == 404
        assert [line["id"] for line in as_bob.get("/ai/assistant/tasks").json()] == [task_id]
        assert as_alice.get("/ai/assistant/tasks").json() == []
        assert [r["id"] for r in as_bob.get("/ai/records").json()["records"]] == [task_id]
        assert as_alice.get("/ai/records").json() == {"records": [], "more": False}
        assert as_alice.get(f"/ai/records/{task_id}").status_code == 404
    finally:
        drop_world(world)
