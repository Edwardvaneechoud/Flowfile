"""On a multi-user server GET /catalog/save-places hands the extension only the schemas the person may write."""

import pytest

from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context
from shared.tests import toy_server_extension as toy


@pytest.fixture
def alice_ns(users, resource_factory):
    catalog_id = resource_factory(
        db_models.CatalogNamespace, name="PlacesPrivate", parent_id=None, level=0, owner_id=users["alice"].id
    )
    schema_id = resource_factory(
        db_models.CatalogNamespace, name="places_schema", parent_id=catalog_id, level=1, owner_id=users["alice"].id
    )
    return {"catalog": catalog_id, "schema": schema_id}


@pytest.fixture
def team(users, group_factory):
    return group_factory("places-team", users["admin"].id, {users["alice"].id: "owner", users["bob"].id: "member"})


@pytest.fixture
def the_toy(monkeypatch):
    toy.calls.clear()
    toy.answers.clear()
    toy.use(monkeypatch, toy)
    yield toy
    toy.calls.clear()


def _schemas_for(client, the_toy) -> set[int]:
    the_toy.calls.clear()
    answer = client.get("/catalog/save-places")
    assert (answer.status_code, answer.json()) == (200, [])
    [call] = [call for call in the_toy.calls if call[0] == "save_places"]
    return {row["namespace_id"] for row in call[2]}


def test_a_schema_held_with_a_use_grant_is_not_among_the_schemas(
    users, client_for, alice_ns, team, grant_factory, the_toy
):
    bob = client_for("bob")
    assert alice_ns["schema"] not in _schemas_for(bob, the_toy)
    assert alice_ns["schema"] in _schemas_for(client_for("alice"), the_toy)

    grant_factory("catalog_namespace", alice_ns["schema"], team, permission="use", granted_by=users["alice"].id)
    assert alice_ns["schema"] not in _schemas_for(bob, the_toy)

    with get_db_context() as db:
        db.query(db_models.ResourceGrant).filter_by(resource_id=alice_ns["schema"], group_id=team).update(
            {"permission": "manage"}
        )
        db.commit()
    assert alice_ns["schema"] in _schemas_for(bob, the_toy)
