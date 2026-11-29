"""Delta Sharing on a multi-user server: only a table's managers share it, and a share follows its owner's rights."""

from __future__ import annotations

import polars as pl
import pytest
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context
from tests.delta_sharing.helpers import Catalog, clear_delta_sharing, make_share


@pytest.fixture
def team(users, group_factory):
    return group_factory("ds-team", users["alice"].id, {users["alice"].id: "owner", users["bob"].id: "member"})


@pytest.fixture
def alice_table(users):
    cat = Catalog(owner_id=users["alice"].id, schema_name="private")
    table_id, _ = cat.table("payroll", pl.DataFrame({"id": [1, 2]}))
    yield table_id
    clear_delta_sharing("ds-%")
    cat.cleanup()


def _add(client, share_id, table_id):
    return client.post(f"/delta-sharing/manage/shares/{share_id}/tables", json={"table_id": table_id})


def test_a_use_grant_is_not_enough_to_share_a_table(users, client_for, alice_table, team, grant_factory):
    bob = client_for("bob")
    share_id = bob.post("/delta-sharing/manage/shares", json={"name": "bobs"}).json()["id"]
    assert _add(bob, share_id, alice_table).status_code == 403
    grant_factory("catalog_table", alice_table, team, permission="use", granted_by=users["alice"].id)
    assert _add(bob, share_id, alice_table).status_code == 403
    assert alice_table not in {t["table_id"] for t in bob.get("/delta-sharing/manage/eligible-tables").json()}

    with get_db_context() as db:
        db.query(db_models.ResourceGrant).filter_by(resource_type="catalog_table", resource_id=alice_table).update(
            {"permission": "manage"}
        )
        db.commit()
    assert _add(bob, share_id, alice_table).status_code == 200


def test_a_share_stops_serving_a_table_its_owner_no_longer_manages(users, client_for, alice_table, team,
                                                                  grant_factory):
    grant_factory("catalog_table", alice_table, team, permission="manage", granted_by=users["alice"].id)
    bob = client_for("bob")
    shared = make_share(bob, alice_table, name="bobs", consumer_name="ds-bob")
    share_id = shared.share["id"]
    recipient = TestClient(main.app)
    headers = shared.headers
    table_url = "/delta-sharing/shares/bobs/schemas/private/tables/payroll"
    assert recipient.get(f"{table_url}/version", headers=headers).status_code == 200

    with get_db_context() as db:
        db.query(db_models.ResourceGrant).filter_by(resource_type="catalog_table", resource_id=alice_table).delete()
        db.commit()
    assert recipient.get(f"{table_url}/version", headers=headers).status_code == 404
    assert recipient.get("/delta-sharing/shares/bobs/all-tables", headers=headers).json()["items"] == []
    shown = bob.get(f"/delta-sharing/manage/shares/{share_id}").json()["tables"][0]
    assert shown["served"] is False and "no longer manages" in shown["refusal"]


def test_only_the_owner_or_an_admin_changes_a_share_and_grants_go_to_own_consumers(users, client_for, alice_table):
    alice, bob, admin = client_for("alice"), client_for("bob"), client_for("admin")
    share_id = alice.post("/delta-sharing/manage/shares", json={"name": "alices"}).json()["id"]
    assert bob.get(f"/delta-sharing/manage/shares/{share_id}").status_code == 404
    assert bob.delete(f"/delta-sharing/manage/shares/{share_id}").status_code == 404
    assert [s["name"] for s in bob.get("/delta-sharing/manage/shares").json()] == []
    assert admin.get(f"/delta-sharing/manage/shares/{share_id}").status_code == 200

    bobs_consumer = bob.post("/api-consumers", json={"name": "ds-bob-c"}).json()["id"]
    granted = alice.post(f"/delta-sharing/manage/shares/{share_id}/recipients", json={"consumer_id": bobs_consumer})
    assert granted.status_code == 404


def test_deleting_a_user_takes_their_shares(users, client_for, alice_table):
    carol = client_for("carol")
    share_id = carol.post("/delta-sharing/manage/shares", json={"name": "carols"}).json()["id"]
    admin = client_for("admin")
    assert admin.delete(f"/auth/users/{users['carol'].id}").status_code in (200, 204)
    with get_db_context() as db:
        assert db.get(db_models.DeltaShare, share_id) is None
