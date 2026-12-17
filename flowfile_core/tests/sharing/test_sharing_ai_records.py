"""On a shared server every AI place writes its record as on a desktop, and a record is its owner's alone: a chat
answer leaves a row and carries its id, its owner reads it, and another person neither lists, reads, judges nor
deletes it."""

import json
import re

from flowfile_core.ai import chat_routes
from flowfile_core.ai.providers.base import StreamChunk
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import AssistantTask


class _Provider:
    name = "fake"
    model = "fake-model"
    supports_tools = True
    supports_streaming = True

    def stream(self, messages, **kwargs):
        async def chunks():
            yield StreamChunk(content_delta="hello")
            yield StreamChunk(finish_reason="stop")

        return chunks()


def test_a_chat_answer_on_a_shared_server_writes_a_record_only_its_owner_reads(
    client_for, users, ai_enabled, monkeypatch
):
    monkeypatch.setattr(chat_routes, "resolve", lambda *args, **kwargs: _Provider())
    alice, bob = client_for("alice"), client_for("bob")

    answer = alice.post("/ai/chat/stream", json={"messages": [{"role": "user", "content": "Which city sold most?"}]})

    assert answer.status_code == 200, answer.text
    record_id = re.search(r'"record_id": "([0-9a-f-]{36})"', answer.text).group(1)
    with get_db_context() as db:
        rows = db.query(AssistantTask).filter_by(owner_id=users["alice"].id).all()
        assert [row.task_uuid for row in rows] == [record_id]
    assert alice.get(f"/ai/records/{record_id}").status_code == 200

    assert bob.get(f"/ai/records/{record_id}").status_code == 404
    assert bob.post(f"/ai/records/{record_id}/verdict", json={"verdict": "right"}).status_code == 404
    assert bob.delete(f"/ai/records/{record_id}").status_code == 404
    assert alice.get(f"/ai/records/{record_id}").status_code == 200


def test_the_list_of_records_on_a_shared_server_holds_the_callers_own(client_for, users, ai_enabled, resource_factory):
    resource_factory(AssistantTask, kind="ask", status="done", owner_id=users["alice"].id, request_json=json.dumps({}))

    assert len(client_for("alice").get("/ai/records").json()["records"]) == 1
    assert client_for("bob").get("/ai/records").json() == {"records": [], "more": False}
