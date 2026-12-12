"""GET /catalog/save-places: what each schema the person may write means for a flow saved into it.

Core says one thing itself (General left out of the open project); a server's extension says the rest through its
``save_places`` hook, whose entries replace core's for the same schema.
"""

import uuid
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.catalog import save_places, table_sources
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import CatalogNamespace
from flowfile_core.project import project_sync
from shared.tests import toy_server_extension as toy

OWNER = 1


@pytest.fixture
def client() -> TestClient:
    client = TestClient(main.app)
    token = client.post("/auth/token").json()["access_token"]
    client.headers = {"Authorization": f"Bearer {token}"}
    return client


@pytest.fixture
def no_extension(monkeypatch):
    toy.use(monkeypatch, None)


@pytest.fixture
def the_toy(monkeypatch):
    toy.calls.clear()
    toy.answers.clear()
    toy.use(monkeypatch, toy)
    yield toy
    toy.calls.clear()
    toy.answers.clear()


@pytest.fixture
def no_project():
    project_sync.close_project(OWNER)
    yield
    project_sync.close_project(OWNER)


@pytest.fixture
def project(tmp_path):
    """An open project named ``Ledger``; ``project(track_general=False)`` leaves General out."""
    project_sync.close_project(OWNER)

    def _open(track_general: bool = True):
        project_sync.init_project(str(tmp_path / "project"), "Ledger", OWNER)
        if not track_general:
            project_sync.update_settings(OWNER, None, False)

    yield _open
    project_sync.close_project(OWNER)


@pytest.fixture
def own_schema():
    """A catalog and schema of the owner's, removed afterwards: ``(catalog id, schema id, catalog name)``."""
    name = f"Places_{uuid.uuid4().hex[:6]}"
    with get_db_context() as db:
        catalog = CatalogNamespace(name=name, parent_id=None, level=0, owner_id=OWNER)
        db.add(catalog)
        db.commit()
        schema = CatalogNamespace(name="reports", parent_id=catalog.id, level=1, owner_id=OWNER)
        db.add(schema)
        db.commit()
        ids = (catalog.id, schema.id, name)
    yield ids
    with get_db_context() as db:
        for row_id in (ids[1], ids[0]):
            row = db.get(CatalogNamespace, row_id)
            if row is not None:
                db.delete(row)
        db.commit()


def _general_default_id() -> int:
    with get_db_context() as db:
        general = db.query(CatalogNamespace).filter_by(name="General", parent_id=None).one()
        return db.query(CatalogNamespace).filter_by(name="default", parent_id=general.id).one().id


def _hook_schemas(the_toy) -> list[dict]:
    calls = [call for call in the_toy.calls if call[0] == "save_places"]
    assert len(calls) == 1
    return calls[0][2]


def test_nothing_is_said_with_no_project_and_no_extension(client, no_extension, no_project):
    answer = client.get("/catalog/save-places")

    assert (answer.status_code, answer.json()) == (200, [])


def test_general_is_noted_while_the_open_project_leaves_it_out(client, no_extension, project, own_schema):
    project(track_general=False)

    answer = client.get("/catalog/save-places").json()

    general = _general_default_id()
    by_id = {place["namespace_id"]: place for place in answer}
    assert by_id[general] == {
        "namespace_id": general,
        "label": None,
        "note": save_places.GENERAL_LEFT_OUT.format(project="Ledger"),
        "refusal": None,
        "preferred": False,
    }
    assert by_id[general]["note"] == (
        "Flows saved in General are not part of the project Ledger. A flow saved here is in none of its versions. "
        "Save it in one of your own schemas to add it to the project."
    )
    assert own_schema[1] not in by_id


def test_nothing_is_said_while_the_project_tracks_general(client, no_extension, project):
    project(track_general=True)

    assert client.get("/catalog/save-places").json() == []


def test_the_extension_is_told_whether_each_schema_is_in_the_project(client, the_toy, project, own_schema):
    project_sync.close_project(OWNER)
    client.get("/catalog/save-places")
    rows = {row["namespace_id"]: row for row in _hook_schemas(the_toy)}
    general = _general_default_id()
    assert rows[general] == {"namespace_id": general, "catalog": "General", "schema": "default", "in_project": None}
    assert rows[own_schema[1]] == {
        "namespace_id": own_schema[1],
        "catalog": own_schema[2],
        "schema": "reports",
        "in_project": None,
    }
    assert {row["schema"] for row in rows.values()}.isdisjoint({"Unnamed Flows", "Local Flows", "Python Editor"})

    the_toy.calls.clear()
    project(track_general=False)
    client.get("/catalog/save-places")
    rows = {row["namespace_id"]: row for row in _hook_schemas(the_toy)}
    assert rows[general]["in_project"] is False
    assert rows[own_schema[1]]["in_project"] is True


def test_the_extension_s_entries_replace_core_s_and_the_rest_is_dropped(client, the_toy, project, own_schema):
    project(track_general=False)
    general = _general_default_id()
    the_toy.answers["save_places"] = [
        {"namespace_id": general, "refusal": "Not here.", "unknown": "ignored"},
        {"namespace_id": own_schema[1], "label": "Project home", "preferred": True},
        {"namespace_id": 987654321, "note": "No such schema."},
        {"label": "No id"},
    ]

    answer = client.get("/catalog/save-places").json()

    by_id = {place["namespace_id"]: place for place in answer}
    assert by_id[general] == {
        "namespace_id": general,
        "label": None,
        "note": None,
        "refusal": "Not here.",
        "preferred": False,
    }
    assert by_id[own_schema[1]]["label"] == "Project home"
    assert by_id[own_schema[1]]["preferred"] is True
    assert set(by_id) == {general, own_schema[1]}


def test_an_extension_that_answers_none_leaves_core_s_own(client, the_toy, project):
    project(track_general=False)
    the_toy.answers["save_places"] = None

    answer = client.get("/catalog/save-places").json()

    assert [place["namespace_id"] for place in answer] == [_general_default_id()]
    assert answer[0]["note"].startswith("Flows saved in General are not part of the project Ledger.")


@pytest.mark.parametrize("answer", [7, {"namespace_id": 1, "refusal": "Not here."}, "no"])
def test_an_answer_that_is_no_list_leaves_core_s_own(client, the_toy, project, answer):
    project(track_general=False)
    the_toy.answers["save_places"] = answer

    reply = client.get("/catalog/save-places")

    assert reply.status_code == 200
    assert [place["namespace_id"] for place in reply.json()] == [_general_default_id()]
    assert reply.json()[0]["refusal"] is None


def test_nothing_is_said_while_this_machine_s_catalog_is_not_offered(client, the_toy, project, monkeypatch):
    project(track_general=False)
    monkeypatch.setattr(table_sources, "local_catalog_offered", lambda: False)

    assert client.get("/catalog/save-places").json() == []
    assert [call for call in the_toy.calls if call[0] == "save_places"] == []


def test_a_catalog_kept_elsewhere_is_not_among_the_schemas(client, the_toy, no_project):
    name = f"Elsewhere_{uuid.uuid4().hex[:6]}"
    with get_db_context() as db:
        catalog = CatalogNamespace(name=name, parent_id=None, level=0, owner_id=OWNER, kept_elsewhere=True)
        db.add(catalog)
        db.commit()
        schema = CatalogNamespace(name="sales", parent_id=catalog.id, level=1, owner_id=OWNER, kept_elsewhere=True)
        db.add(schema)
        db.commit()
        ids = (schema.id, catalog.id)
    try:
        client.get("/catalog/save-places")
        assert ids[0] not in {row["namespace_id"] for row in _hook_schemas(the_toy)}
    finally:
        with get_db_context() as db:
            for row_id in ids:
                db.delete(db.get(CatalogNamespace, row_id))
            db.commit()


def test_the_hook_gets_the_person(the_toy, no_project):
    with get_db_context() as db:
        save_places.for_user(db, SimpleNamespace(id=OWNER), None)

    assert [call[1] for call in the_toy.calls if call[0] == "save_places"] == [OWNER]
