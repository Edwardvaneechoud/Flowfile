"""A flow's catalog registration is the server's to resolve, and Lineage reads only the runs its caller may see."""

import uuid
from datetime import datetime, timezone

from flowfile_core import flow_file_handler
from flowfile_core.ai import lineage_routes
from flowfile_core.ai.providers.base import StreamChunk
from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context
from flowfile_core.schemas import input_schema

_FLOW_ID = 987771


class _Recorder:
    name = "recorder"
    model = "recorder"
    supports_tools = True
    supports_streaming = True

    def __init__(self):
        self.messages = []

    def stream(self, **kwargs):
        self.messages = kwargs["messages"]

        async def _chunks():
            yield StreamChunk(finish_reason="stop")

        return _chunks()


def test_another_persons_registration_id_reads_none_of_their_runs(users, client_for, resource_factory, monkeypatch):
    alice = users["alice"].id
    namespace = resource_factory(
        db_models.CatalogNamespace, name=f"lineage_{uuid.uuid4().hex[:8]}", level=0, owner_id=alice
    )
    registration = resource_factory(
        db_models.FlowRegistration,
        name="alice_lineage_flow",
        flow_path="/tmp/alice_lineage.flowfile",
        namespace_id=namespace,
        owner_id=alice,
    )
    with get_db_context() as db:
        flow_uuid = db.get(db_models.FlowRegistration, registration).flow_uuid
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    run_id = resource_factory(
        db_models.FlowRun,
        registration_id=registration,
        flow_uuid=flow_uuid,
        flow_name="alice_lineage_run",
        user_id=alice,
        started_at=now,
        ended_at=now,
        success=True,
        run_type="manual",
    )
    recorder = _Recorder()
    monkeypatch.setattr(lineage_routes, "get_configured_provider", lambda *_a, **_kw: recorder)

    bob = client_for("bob")
    registered = bob.post(
        "/flow/register/", json={"flow_id": _FLOW_ID, "name": "bob_flow", "source_registration_id": registration}
    )
    assert registered.status_code == 200, registered.text
    try:
        flow = flow_file_handler.get_flow(_FLOW_ID)
        assert flow.flow_settings.source_registration_id is None
        flow.add_manual_input(
            input_schema.NodeManualInput(
                flow_id=_FLOW_ID, node_id=1, raw_data_format=input_schema.RawData.from_pylist([{"a": 1}])
            )
        )
        flow.flow_settings.source_registration_id = registration
        answered = bob.post(
            "/ai/lineage_question", json={"flow_id": _FLOW_ID, "question": "why", "provider": "anthropic"}
        )
        assert answered.status_code == 200, answered.text
        prompt = recorder.messages[-1].content
        assert "## Run history" in prompt
        assert f"| #{run_id} |" not in prompt
    finally:
        bob.post("/editor/close_flow/", params={"flow_id": _FLOW_ID})


def test_registering_a_flow_takes_none_of_the_posted_server_owned_settings(client_for):
    bob = client_for("bob")
    flow_id = _FLOW_ID + 1
    posted = {
        "flow_id": flow_id,
        "name": "bob_owned",
        "hub_origin": {"hub_url": "https://hub.example", "flow_uuid": "u", "version": 3},
        "is_running": True,
        "is_canceled": True,
        "track_history": False,
        "modified_on": 1.0,
    }
    registered = bob.post("/flow/register/", json=posted)
    assert registered.status_code == 200, registered.text
    try:
        settings = flow_file_handler.get_flow(flow_id).flow_settings
        assert settings.name == "bob_owned"
        assert (settings.hub_origin, settings.is_running, settings.is_canceled) == (None, False, False)
        assert settings.track_history is True and settings.modified_on is None
    finally:
        bob.post("/editor/close_flow/", params={"flow_id": flow_id})
