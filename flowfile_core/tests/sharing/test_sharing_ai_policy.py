"""A server's own AI: a provider an administrator offers everyone, the policy every AI request is held to, the list of
what AI read, and the two hooks a server's extension answers in their place."""

import json
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from flowfile_core import flow_file_handler
from flowfile_core.ai import agent_routes, call, chat_routes, generate_routes, policy
from flowfile_core.ai.feature_flag import send_data_allowed
from flowfile_core.ai.providers import LOCAL_PROVIDER_ID
from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.main import install_notebook_runner
from flowfile_core.schemas import input_schema, schemas, transform_schema
from shared.tests import toy_server_extension
from tests.ai.fake_providers import ScriptedProvider
from tests.ai.test_agent_routes import _RecordingProvider
from tests.ai.test_code_build import LINEAR, StubProvider, fenced


@pytest.fixture(autouse=True)
def _clean(users, monkeypatch):
    """No provider key in the environment, the on-device model absent, and no policy or provider row left behind."""
    for name in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY", "GROQ_API_KEY"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
    monkeypatch.delenv("FLOWFILE_AI_SEND_DATA", raising=False)
    monkeypatch.setattr(call, "_local_status", lambda: (False, False))
    policy.forget()
    yield
    with get_db_context() as db:
        db.query(db_models.AiServerPolicy).delete()
        for row in db.query(db_models.AiProviderCredential).all():
            db.delete(row)
        db.commit()
    policy.forget()


def _resolve(user_id: int, **named):
    with get_db_context() as db:
        return call.resolve(db, user_id, provider=named.get("provider"), model=named.get("model"), surface="chat")


def _refused(user_id: int, **named) -> str:
    with pytest.raises(HTTPException) as refused:
        _resolve(user_id, **named)
    assert refused.value.status_code == 403
    return refused.value.detail


def _status(client, name: str) -> dict:
    return next(p for p in client.get("/ai/providers").json() if p["provider"] == name)


def test_an_administrators_provider_answers_for_everyone_without_a_key_of_their_own(client_for, users):
    admin, alice, bob = client_for("admin"), client_for("alice"), client_for("bob")

    assert bob.post("/ai/providers/openai", json={"api_key": "sk-bob", "for_everyone": True}).status_code == 422
    assert _status(bob, "openai")["status"] == "unconfigured"
    with pytest.raises(HTTPException) as nothing:
        _resolve(users["bob"].id)
    assert nothing.value.status_code == 409

    saved = admin.post(
        "/ai/providers/openai",
        json={
            "api_key": "sk-server",
            "default_model": "gpt-server",
            "models": ["gpt-server-mini"],
            "for_everyone": True,
        },
    )
    assert saved.status_code == 200 and saved.json()["for_everyone"] is True

    seen = _status(bob, "openai")
    assert (seen["status"], seen["credential"]) == ("server", None)
    assert (seen["default_model"], seen["served_models"]) == ("gpt-server", ["gpt-server-mini"])
    assert "sk-server" not in bob.get("/ai/providers").text
    answering = _resolve(users["bob"].id)
    assert (answering.name, answering.api_key, answering.model) == ("openai", "sk-server", "openai/gpt-server")

    # a key of a person's own answers before the server's
    assert alice.post("/ai/providers/openai", json={"api_key": "sk-alice"}).status_code == 200
    assert _status(alice, "openai")["status"] == "configured"
    assert _resolve(users["alice"].id).api_key == "sk-alice"

    # the row of someone who is no longer an administrator offers nothing
    with get_db_context() as db:
        db.get(db_models.User, users["admin"].id).is_admin = False
        db.commit()
    try:
        assert _status(bob, "openai")["status"] == "unconfigured"
    finally:
        with get_db_context() as db:
            db.get(db_models.User, users["admin"].id).is_admin = True
            db.commit()


def test_the_policy_holds_the_provider_the_model_whose_key_and_the_data(client_for, users):
    admin, bob = client_for("admin"), client_for("bob")
    assert bob.post("/ai/providers/anthropic", json={"api_key": "sk-bob-anthropic"}).status_code == 200
    assert bob.post("/ai/providers/openai", json={"api_key": "sk-bob-openai"}).status_code == 200
    assert admin.post("/ai/providers/openai", json={"api_key": "sk-server", "for_everyone": True}).status_code == 200
    assert send_data_allowed() is True

    rules = {"providers": ["openai"], "models": {"openai": ["gpt-a", "gpt-b"]}, "personal_keys": False}
    assert bob.put("/system/ai_policy", json=rules).status_code == 403
    assert admin.put("/system/ai_policy", json={"providers": ["nothere"]}).status_code == 422
    kept = admin.put("/system/ai_policy", json={**rules, "send_values": False})
    assert kept.status_code == 200, kept.text
    assert admin.get("/system/ai_policy").json() == {
        "policy": {**rules, "send_values": False, "groups": None},
        "set_by": None,
        "note": None,
    }

    bob_id = users["bob"].id
    assert _refused(bob_id, provider="anthropic") == "This server does not allow anthropic. It allows: openai."
    assert _refused(bob_id, provider="openai", model="gpt-z") == (
        "This server does not allow the model gpt-z (openai). It allows: gpt-a, gpt-b."
    )
    unnamed, named = _resolve(bob_id), _resolve(bob_id, provider="openai", model="gpt-b")
    assert (unnamed.name, unnamed.model, unnamed.api_key) == ("openai", "openai/gpt-a", "sk-server")
    assert (named.model, named.api_key) == ("openai/gpt-b", "sk-server")
    assert _resolve(bob_id, provider="openai", model="openai/gpt-b").model == "openai/gpt-b"

    assert bob.post("/ai/providers/openai", json={"api_key": "sk-new"}).status_code == 403
    ping = bob.post("/ai/providers/anthropic/test").json()
    assert ping == {
        "ok": False,
        "error": "This server does not allow anthropic. It allows: openai.",
    }
    assert _status(bob, "openai")["status"] == "server"
    assert (_status(bob, "anthropic")["allowed"], _status(bob, "openai")["allowed_models"]) == (
        False,
        ["gpt-a", "gpt-b"],
    )
    assert send_data_allowed() is False

    mine = bob.get("/ai/policy").json()
    assert (mine["applies"], mine["may_use"], mine["personal_keys"], mine["send_values"]) == (True, True, False, False)
    assert admin.get("/ai/policy").json()["personal_keys"] is True


def test_the_policy_holds_the_on_device_model_too(client_for, users, monkeypatch):
    admin = client_for("admin")
    monkeypatch.setattr(call, "_local_status", lambda: (True, True))
    monkeypatch.setattr(call, "_local_running", lambda: True)
    assert _resolve(users["bob"].id).name == LOCAL_PROVIDER_ID

    assert admin.put("/system/ai_policy", json={"models": {"local": ["qwen3.5-2b"]}}).status_code == 200
    assert _resolve(users["bob"].id).model == "openai/qwen3.5-2b"
    assert _resolve(users["bob"].id, provider="local", model="qwen3.5-2b").model == "openai/qwen3.5-2b"
    assert "does not allow the model qwen3.5-9b (local)" in _refused(
        users["bob"].id, provider="local", model="qwen3.5-9b"
    )

    assert admin.put("/system/ai_policy", json={"providers": ["openai"]}).status_code == 200
    assert _refused(users["bob"].id, provider="local") == (
        "This server does not allow the on-device model. It allows: openai."
    )
    with pytest.raises(HTTPException) as nothing:
        _resolve(users["bob"].id)
    assert nothing.value.status_code == 409


def test_only_the_named_groups_use_ai_and_an_administrator_always(client_for, users, group_factory):
    admin, bob, carol = client_for("admin"), client_for("bob"), client_for("carol")
    team = group_factory("ai-users", users["admin"].id, {users["carol"].id: "member"})
    assert admin.put("/system/ai_policy", json={"groups": [team]}).status_code == 200

    left_out = bob.post("/ai/providers/openai", json={"api_key": "sk-bob"})
    assert (left_out.status_code, left_out.json()["detail"]) == (403, policy.NOT_ALLOWED)
    assert bob.post("/ai/providers/openai/test").status_code == 403
    assert bob.get("/ai/assistant/tasks").status_code == 403
    assert bob.get("/ai/policy").json()["may_use"] is False
    assert carol.get("/ai/providers").status_code == 200
    assert admin.get("/ai/providers").status_code == 200


def test_a_person_left_out_still_removes_their_own_key_and_records(client_for, users, group_factory):
    admin, bob = client_for("admin"), client_for("bob")
    assert bob.post("/ai/providers/openai", json={"api_key": "sk-bob"}).status_code == 200
    team = group_factory("ai-users-only", users["admin"].id, {})
    assert admin.put("/system/ai_policy", json={"groups": [team]}).status_code == 200

    listed = bob.get("/ai/providers")
    assert listed.status_code == 200
    assert next(p for p in listed.json() if p["provider"] == "openai")["credential"] is not None
    assert bob.get("/ai/records").json() == {"records": [], "more": False}
    assert bob.delete("/ai/records/no-such-record").status_code == 404
    assert bob.delete("/ai/providers/openai").status_code == 204
    with get_db_context() as db:
        assert (
            db.query(db_models.AiProviderCredential).filter_by(user_id=users["bob"].id, provider="openai").first()
        ) is None


def test_testing_a_provider_pings_a_model_the_policy_allows(client_for, users, monkeypatch):
    from flowfile_core.ai import byok_routes

    pinged: list[str] = []
    resolve = byok_routes.within_policy

    def _within_policy(*args, **kwargs):
        provider = resolve(*args, **kwargs)

        async def _chat(*_args, **_kwargs):
            pinged.append(provider.model)

        provider.chat = _chat
        return provider

    # on the instance the route built: tests/ai/test_providers.py re-imports the provider modules
    monkeypatch.setattr(byok_routes, "within_policy", _within_policy)
    admin, bob = client_for("admin"), client_for("bob")
    assert bob.post("/ai/providers/openai", json={"api_key": "sk-bob"}).status_code == 200
    served = {"api_key": "sk-server", "default_model": "gpt-server", "for_everyone": True}
    assert admin.post("/ai/providers/openai", json=served).status_code == 200
    rules = {"models": {"openai": ["gpt-a"]}, "personal_keys": False}
    assert admin.put("/system/ai_policy", json=rules).status_code == 200

    assert bob.post("/ai/providers/openai/test").json() == {"ok": True, "error": None}
    assert pinged == ["openai/gpt-a"]
    # the server's key answered, so bob's own unused row keeps no test outcome
    with get_db_context() as db:
        own = db.query(db_models.AiProviderCredential).filter_by(user_id=users["bob"].id, provider="openai").one()
        assert own.last_test_status is None


def test_an_administrator_reads_what_ai_read_and_nobodys_words(client_for, users):
    state = {
        "sentence": "SECRET-ANSWER 42",
        "sent": {
            "level": "values",
            "sources": [{"name": "shop.sales.orders", "kind": "table", "columns": 5, "rows_sampled": 3}],
        },
        "usage": {"calls": 2, "total_tokens": 321},
    }
    with get_db_context() as db:
        db.add(
            db_models.AssistantTask(
                kind="ask",
                status="done",
                outcome="answer",
                owner_id=users["alice"].id,
                provider="openai",
                model="gpt-a",
                request_json=json.dumps({"question": "SECRET-QUESTION about orders"}),
                state_json=json.dumps(state),
            )
        )
        db.commit()

    assert client_for("bob").get("/system/ai_activity").status_code == 403
    listed = client_for("admin").get("/system/ai_activity")

    assert listed.status_code == 200, listed.text
    [line] = [r for r in listed.json()["requests"] if r["user_id"] == users["alice"].id]
    assert (line["username"], line["kind"], line["provider"], line["model"]) == (
        "share_alice",
        "ask",
        "openai",
        "gpt-a",
    )
    assert (line["level"], line["total_tokens"], line["calls"]) == ("values", 321, 2)
    assert line["sources"] == [
        {"name": "shop.sales.orders", "kind": "table", "columns": 5, "rows_sampled": 3, "columns_kept_back": None}
    ]
    assert "SECRET" not in listed.text


def test_what_ai_read_comes_in_pages_newest_first_with_a_total(client_for, users):
    admin = client_for("admin")
    before = admin.get("/system/ai_activity", params={"limit": 1}).json()["total"]
    with get_db_context() as db:
        for n in range(5):
            db.add(
                db_models.AssistantTask(
                    kind="ask",
                    status="done",
                    owner_id=users["alice"].id,
                    model=f"page-{n}",
                    result_json=json.dumps({"rows": ["x" * 1000]}),
                )
            )
        db.commit()

    seen: list[str] = []
    cursor = None
    while True:
        params = {"limit": 2, **({"before": cursor} if cursor else {})}
        answer = admin.get("/system/ai_activity", params=params).json()
        assert answer["total"] == before + 5
        assert len(answer["requests"]) <= 2
        seen += [r["model"] for r in answer["requests"]]
        if not answer["more"]:
            break
        cursor = answer["requests"][-1]["id"]

    ours = [m for m in seen if m and m.startswith("page-")]
    assert ours == ["page-4", "page-3", "page-2", "page-1", "page-0"]
    assert len(seen) == before + 5


def test_a_servers_extension_sets_the_policy_and_the_provider_in_their_place(client_for, users, monkeypatch):
    admin, bob = client_for("admin"), client_for("bob")
    assert admin.put("/system/ai_policy", json={"providers": ["anthropic"]}).status_code == 200
    asked: list[str] = []

    def ai_provider(name):
        asked.append(name)
        return {"api_key": "sk-from-controller", "default_model": "gpt-c"} if name == "openai" else None

    extension = SimpleNamespace(
        ai_policy=lambda: {"providers": ["openai"], "personal_keys": False},
        ai_provider=ai_provider,
        ai_policy_set_by="the hub",
    )
    toy_server_extension.use(monkeypatch, extension)
    policy.forget()

    held = admin.get("/system/ai_policy").json()
    assert (held["policy"]["providers"], held["set_by"]) == (["openai"], "the hub")
    refused = admin.put("/system/ai_policy", json={})
    assert (refused.status_code, refused.json()["detail"]) == (
        409,
        "This server's AI policy is set by the hub and cannot be changed here.",
    )
    assert bob.get("/ai/policy").json()["set_by"] == "the hub"

    assert _status(bob, "openai")["status"] == "server"
    answering = _resolve(users["bob"].id)
    assert (answering.name, answering.api_key, answering.model) == ("openai", "sk-from-controller", "openai/gpt-c")
    assert "sk-from-controller" not in bob.get("/ai/providers").text
    assert "openai" in asked
    with get_db_context() as db:
        assert db.query(db_models.AiProviderCredential).count() == 0

    # an answer core cannot read lets no provider answer
    toy_server_extension.use(monkeypatch, SimpleNamespace(ai_policy=lambda: {"providers": "everything"}))
    assert "does not allow openai" in _refused(users["bob"].id, provider="openai")
    assert send_data_allowed() is False


LINK = {"label": "The AI page", "url": "https://controller.invalid/ai"}
SAID = {"title": "OpenAI answers on this server", "note": "Keys are added on the AI page."}


def _controlled(monkeypatch, **hooks) -> None:
    """An extension that sets the policy, and defines ``hooks`` too."""
    toy_server_extension.use(monkeypatch, SimpleNamespace(**{"ai_policy": lambda: {"providers": ["openai"]}, **hooks}))


def test_an_extension_that_sets_the_policy_says_what_it_adds_up_to(client_for, users, group_factory, monkeypatch):
    admin, bob = client_for("admin"), client_for("bob")
    asked: list[int] = []

    def ai_policy_note(user_id):
        asked.append(user_id)
        return {**SAID, "title": f" {SAID['title']} ", "tone": "warning", "link": LINK}

    team = group_factory("ai-note-team", users["admin"].id, {})
    _controlled(
        monkeypatch, ai_policy=lambda: {"providers": ["openai"], "groups": [team]}, ai_policy_note=ai_policy_note
    )

    said = {**SAID, "tone": "warning", "link": LINK}
    assert admin.get("/system/ai_policy").json()["note"] == said
    # also for a person the policy leaves out, who reads nothing else
    mine = bob.get("/ai/policy").json()
    assert (mine["may_use"], mine["note"]) == (False, said)
    assert asked == [users["admin"].id, users["bob"].id]


def test_a_note_needs_no_tone_and_no_link(client_for, monkeypatch):
    _controlled(monkeypatch, ai_policy_note=lambda user_id: SAID)
    assert client_for("bob").get("/ai/policy").json()["note"] == {**SAID, "tone": "info", "link": None}


@pytest.mark.parametrize(
    "answer",
    [
        None,
        RuntimeError("no answer"),
        "OpenAI answers on this server",
        {},
        {"title": SAID["title"]},
        {"note": SAID["note"]},
        {**SAID, "title": "  "},
        {**SAID, "title": "x" * 121},
        {**SAID, "note": "x" * 501},
        {**SAID, "tone": "error"},
        {**SAID, "link": LINK["url"]},
        {**SAID, "link": {**LINK, "label": "x" * 101}},
        {**SAID, "link": {**LINK, "url": "javascript:alert(1)"}},
    ],
)
def test_a_note_of_the_wrong_shape_is_none_and_the_policy_still_answers(client_for, monkeypatch, answer):
    def ai_policy_note(user_id):
        if isinstance(answer, Exception):
            raise answer
        return answer

    _controlled(monkeypatch, ai_policy_note=ai_policy_note)
    for path, name in (("/ai/policy", "bob"), ("/system/ai_policy", "admin")):
        read = client_for(name).get(path)
        assert read.status_code == 200, read.text
        assert (read.json()["note"], read.json()["set_by"]) == (None, "this server's controller")


def test_an_extension_that_sets_no_policy_is_asked_for_no_note(client_for, monkeypatch):
    asked: list[int] = []
    _controlled(monkeypatch, ai_policy=lambda: None, ai_policy_note=asked.append)
    assert client_for("bob").get("/ai/policy").json()["note"] is None
    assert client_for("admin").get("/system/ai_policy").json()["note"] is None
    assert asked == []


def test_the_list_says_which_provider_the_extension_provides(client_for, monkeypatch):
    admin, bob = client_for("admin"), client_for("bob")
    for name in ("openai", "anthropic"):
        saved = admin.post(f"/ai/providers/{name}", json={"api_key": "sk-server", "for_everyone": True})
        assert saved.status_code == 200
    assert [p["provider"] for p in bob.get("/ai/providers").json() if p["from_extension"]] == []

    _controlled(
        monkeypatch,
        ai_policy=lambda: {},
        ai_provider=lambda name: {"api_key": "sk-controller"} if name == "openai" else None,
    )
    # an administrator's own key answers them, and the extension provides the provider all the same
    for client, status in ((bob, "server"), (admin, "configured")):
        assert (_status(client, "openai")["status"], _status(client, "openai")["from_extension"]) == (status, True)
        assert (_status(client, "anthropic")["status"], _status(client, "anthropic")["from_extension"]) == (
            status,
            False,
        )


def test_a_desktop_has_no_policy(client_for, users, monkeypatch):
    admin = client_for("admin")
    assert admin.put("/system/ai_policy", json={"providers": []}).status_code == 200
    policy.forget()

    monkeypatch.setenv("FLOWFILE_MODE", "electron")

    assert policy.effective() is None
    assert policy.provider_allowed("openai") and send_data_allowed() is True


CANARIES = ("ROWCANARY-71", "LITCANARY-42")


@pytest.fixture
def typed_in_flow(users):
    """A flow open in bob's session: a Manual Input row and a filter literal, each a value only a person typed."""
    flow_id = 987_650_001
    flow = FlowGraph(
        flow_settings=schemas.FlowSettings(
            flow_id=flow_id, execution_mode="Performance", execution_location="local", path="/tmp/ai_policy_canary"
        ),
        name="typed_in",
    )
    flow.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=flow_id,
            node_id=1,
            raw_data_format=input_schema.RawData(
                columns=[input_schema.MinimalFieldInfo(name="region", data_type="String")],
                data=[["ROWCANARY-71", "US"]],
            ),
        )
    )
    flow.add_filter(
        input_schema.NodeFilter(
            flow_id=flow_id,
            node_id=2,
            depending_on_id=1,
            filter_input=transform_schema.FilterInput(mode="advanced", advanced_filter="[region]=='LITCANARY-42'"),
        )
    )
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    flow_file_handler._flows[flow_id] = flow
    flow_file_handler._register_user_session(users["bob"].id, flow_id)
    try:
        yield flow
    finally:
        flow_file_handler._flows.pop(flow_id, None)


def _chat_prompt(bob, monkeypatch, flow, name: str) -> str:
    scripted = ScriptedProvider()
    scripted.name = name
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: scripted)
    body = {"provider": name, "flow_id": flow.flow_id, "send_values": True}
    answered = bob.post("/ai/chat/stream", json={**body, "messages": [{"role": "user", "content": "what is this?"}]})
    assert answered.status_code == 200, answered.text
    return scripted.prompt


def _agent_prompt(bob, monkeypatch, flow) -> str:
    recording = _RecordingProvider()
    monkeypatch.setattr(agent_routes, "resolve", lambda *_a, **_k: recording)
    body = {"flow_id": flow.flow_id, "prompt": "sort it", "surface": "agent_complex", "provider": "anthropic"}
    answered = bob.post("/ai/agent/start", json={**body, "send_values": True})
    assert answered.status_code == 200 and "event: complete" in answered.text, answered.text
    return "\n".join(recording.seen)


def _simple_build_prompt(bob, monkeypatch, flow, name: str) -> str:
    install_notebook_runner()
    stub = StubProvider(fenced(LINEAR))
    stub.name = name
    monkeypatch.setattr(generate_routes, "resolve", lambda *_a, **_k: stub)
    body = {"flow_id": flow.flow_id, "user_request": "read orders.csv", "provider": name, "mode": "code"}
    answered = bob.post("/ai/generate", json={**body, "send_values": True})
    assert answered.status_code == 200, answered.text
    return "".join(str(m.content) for sent in stub.calls for m in sent)


def test_with_the_policys_data_switch_off_no_typed_value_reaches_a_model(client_for, users, typed_in_flow, monkeypatch):
    """Chat, the agent and Simple build, each through its own route with the person's own switch on; chat and Simple
    build also for the on-device model, which the agent does not take."""
    admin, bob = client_for("admin"), client_for("bob")

    def prompts(name: str) -> dict[str, str]:
        asked = {
            "chat": _chat_prompt(bob, monkeypatch, typed_in_flow, name),
            "simple build": _simple_build_prompt(bob, monkeypatch, typed_in_flow, name),
        }
        if name != LOCAL_PROVIDER_ID:
            asked["agent"] = _agent_prompt(bob, monkeypatch, typed_in_flow)
        return asked

    allowed = prompts("scripted")
    for place in ("chat", "agent"):
        assert all(canary in allowed[place] for canary in CANARIES), place

    assert admin.put("/system/ai_policy", json={"send_values": False}).status_code == 200
    assert bob.get("/ai/data_policy").json() == {"send_data_allowed": False}

    for name in ("scripted", LOCAL_PROVIDER_ID):
        for place, prompt in prompts(name).items():
            assert "region" in prompt or place == "simple build", (name, place)
            for canary in CANARIES:
                assert canary not in prompt, (name, place, canary)
