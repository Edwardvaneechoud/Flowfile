"""Tests for the Catalog API endpoints.

Covers namespace CRUD, flow registration, favorites, follows,
run history, stats, and the default namespace seeding.
"""

import logging
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.catalog import CatalogService, FlowExistsError
from flowfile_core.catalog.repository import SQLAlchemyCatalogRepository
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.init_db import init_db
from flowfile_core.database.models import (
    CatalogNamespace,
    CatalogTable,
    CatalogTableReadLink,
    FlowFavorite,
    FlowFollow,
    FlowRegistration,
    FlowRun,
    FlowSchedule,
    ScheduleTriggerTable,
    User,
)
from flowfile_core.flowfile.catalog_helpers import auto_register_flow
from flowfile_core.routes.routes import flow_file_handler
from shared.run_logs import run_log_path
from shared.storage_config import storage
from tests.flowfile_core_test_utils import as_server

# Helpers


def _get_auth_token() -> str:
    with TestClient(main.app) as client:
        response = client.post("/auth/token")
        return response.json()["access_token"]


def _get_test_client() -> TestClient:
    token = _get_auth_token()
    client = TestClient(main.app)
    client.headers = {"Authorization": f"Bearer {token}"}
    return client


client = _get_test_client()


def _cleanup_catalog():
    """Remove all catalog-related rows so tests start clean."""
    with get_db_context() as db:
        db.query(ScheduleTriggerTable).delete()
        db.query(FlowSchedule).delete()
        db.query(CatalogTableReadLink).delete()
        db.query(CatalogTable).delete()
        db.query(FlowFollow).delete()
        db.query(FlowFavorite).delete()
        db.query(FlowRun).delete()
        db.query(FlowRegistration).delete()
        db.query(CatalogNamespace).delete()
        db.commit()


# Fixtures


@pytest.fixture(autouse=True)
def clean_catalog():
    """Ensure a clean catalog state for every test."""
    _cleanup_catalog()
    yield
    _cleanup_catalog()


@pytest.fixture
def run_log_file():
    """Write a run's subprocess log where the service resolves it, and clean up."""
    written: list[Path] = []

    def _write(run_id: int, content: str) -> Path:
        path = run_log_path(run_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
        written.append(path)
        return path

    yield _write

    for path in written:
        path.unlink(missing_ok=True)


# Namespace tests


class TestNamespaces:
    def test_create_catalog(self):
        resp = client.post(
            "/catalog/namespaces",
            json={"name": "TestCatalog", "description": "A test catalog"},
        )
        assert resp.status_code == 201
        data = resp.json()
        assert data["name"] == "TestCatalog"
        assert data["level"] == 0
        assert data["parent_id"] is None

    def test_create_schema_under_catalog(self):
        cat = client.post("/catalog/namespaces", json={"name": "Cat"}).json()
        resp = client.post(
            "/catalog/namespaces",
            json={"name": "Schema1", "parent_id": cat["id"]},
        )
        assert resp.status_code == 201
        data = resp.json()
        assert data["level"] == 1
        assert data["parent_id"] == cat["id"]

    def test_reject_deep_nesting(self):
        cat = client.post("/catalog/namespaces", json={"name": "Cat"}).json()
        schema = client.post("/catalog/namespaces", json={"name": "S", "parent_id": cat["id"]}).json()
        resp = client.post("/catalog/namespaces", json={"name": "Deep", "parent_id": schema["id"]})
        assert resp.status_code == 422

    def test_duplicate_name_same_parent_rejected(self):
        client.post("/catalog/namespaces", json={"name": "Dup"})
        resp = client.post("/catalog/namespaces", json={"name": "Dup"})
        assert resp.status_code == 409

    def test_list_namespaces(self):
        client.post("/catalog/namespaces", json={"name": "A"})
        client.post("/catalog/namespaces", json={"name": "B"})
        resp = client.get("/catalog/namespaces")
        assert resp.status_code == 200
        assert len(resp.json()) >= 2

    def test_update_namespace(self):
        ns = client.post("/catalog/namespaces", json={"name": "Old"}).json()
        resp = client.put(f"/catalog/namespaces/{ns['id']}", json={"name": "New"})
        assert resp.status_code == 200
        assert resp.json()["name"] == "New"

    def test_delete_namespace(self):
        ns = client.post("/catalog/namespaces", json={"name": "Del"}).json()
        resp = client.delete(f"/catalog/namespaces/{ns['id']}")
        assert resp.status_code == 204

    def test_namespace_tree(self):
        cat = client.post("/catalog/namespaces", json={"name": "TreeCat"}).json()
        client.post(
            "/catalog/namespaces",
            json={"name": "TreeSchema", "parent_id": cat["id"]},
        )
        resp = client.get("/catalog/namespaces/tree")
        assert resp.status_code == 200
        tree = resp.json()
        root = next(n for n in tree if n["name"] == "TreeCat")
        assert len(root["children"]) == 1
        assert root["children"][0]["name"] == "TreeSchema"


# Flow registration tests


class TestFlowRegistration:
    def _make_namespace(self) -> int:
        cat = client.post("/catalog/namespaces", json={"name": "FC"}).json()
        schema = client.post("/catalog/namespaces", json={"name": "FS", "parent_id": cat["id"]}).json()
        return schema["id"]

    def test_register_flow(self):
        ns_id = self._make_namespace()
        resp = client.post(
            "/catalog/flows",
            json={
                "name": "my_flow",
                "flow_path": "/tmp/test_flow.yaml",
                "namespace_id": ns_id,
            },
        )
        assert resp.status_code == 201
        data = resp.json()
        assert data["name"] == "my_flow"
        assert data["namespace_id"] == ns_id

    # Caller-supplied flow_uuid

    @staticmethod
    def _register(name: str, **kwargs):
        with get_db_context() as db:
            return CatalogService(SQLAlchemyCatalogRepository(db)).register_flow(
                name=name, flow_path=f"/tmp/{name}.yaml", owner_id=1, **kwargs
            )

    @staticmethod
    def _stored_uuids() -> list[str]:
        with get_db_context() as db:
            return [row.flow_uuid for row in db.query(FlowRegistration).order_by(FlowRegistration.id)]

    def test_register_flow_keeps_the_given_flow_uuid(self):
        given = "5f0e6a52-1c3b-4d7e-9a4f-2b8c6d0e1f37"
        flow = self._register("known_flow", flow_uuid=given)
        with get_db_context() as db:
            assert db.get(FlowRegistration, flow.id).flow_uuid == given

    def test_register_flow_stores_the_given_flow_uuid_in_canonical_form(self):
        self._register("braced_flow", flow_uuid="{5F0E6A52-1C3B-4D7E-9A4F-2B8C6D0E1F37}")
        assert self._stored_uuids() == ["5f0e6a52-1c3b-4d7e-9a4f-2b8c6d0e1f37"]

    def test_register_flow_refuses_a_flow_uuid_already_registered(self):
        given = "5f0e6a52-1c3b-4d7e-9a4f-2b8c6d0e1f37"
        self._register("first_flow", flow_uuid=given)
        with pytest.raises(FlowExistsError):
            self._register("second_flow", flow_uuid=given.upper())
        assert self._stored_uuids() == [given]

    def test_register_flow_refuses_a_malformed_flow_uuid(self):
        with pytest.raises(ValueError):
            self._register("bad_uuid_flow", flow_uuid="not-a-uuid")
        assert self._stored_uuids() == []

    def test_register_flow_without_flow_uuid_generates_one(self):
        self._register("fresh_a")
        self._register("fresh_b")
        stored = self._stored_uuids()
        assert len(stored) == 2 and stored[0] != stored[1]
        assert [str(uuid.UUID(u)) for u in stored] == stored

    def test_list_flows(self):
        ns_id = self._make_namespace()
        client.post(
            "/catalog/flows",
            json={"name": "f1", "flow_path": "/tmp/f1.yaml", "namespace_id": ns_id},
        )
        client.post(
            "/catalog/flows",
            json={"name": "f2", "flow_path": "/tmp/f2.yaml", "namespace_id": ns_id},
        )
        resp = client.get("/catalog/flows", params={"namespace_id": ns_id})
        assert resp.status_code == 200
        assert len(resp.json()) == 2

    def test_get_flow(self):
        ns_id = self._make_namespace()
        created = client.post(
            "/catalog/flows",
            json={"name": "single", "flow_path": "/tmp/single.yaml", "namespace_id": ns_id},
        ).json()
        resp = client.get(f"/catalog/flows/{created['id']}")
        assert resp.status_code == 200
        assert resp.json()["name"] == "single"

    def test_update_flow(self):
        ns_id = self._make_namespace()
        created = client.post(
            "/catalog/flows",
            json={"name": "old", "flow_path": "/tmp/old.yaml", "namespace_id": ns_id},
        ).json()
        resp = client.put(f"/catalog/flows/{created['id']}", json={"name": "new_name"})
        assert resp.status_code == 200
        assert resp.json()["name"] == "new_name"

    def test_update_flow_rejects_duplicate_name_in_namespace(self):
        ns_id = self._make_namespace()
        client.post(
            "/catalog/flows",
            json={"name": "taken", "flow_path": "/tmp/taken.yaml", "namespace_id": ns_id},
        )
        other = client.post(
            "/catalog/flows",
            json={"name": "other", "flow_path": "/tmp/other.yaml", "namespace_id": ns_id},
        ).json()
        resp = client.put(f"/catalog/flows/{other['id']}", json={"name": "taken"})
        assert resp.status_code == 409
        assert client.get(f"/catalog/flows/{other['id']}").json()["name"] == "other"

    def test_update_flow_rename_to_own_name_succeeds(self):
        ns_id = self._make_namespace()
        created = client.post(
            "/catalog/flows",
            json={"name": "same", "flow_path": "/tmp/same.yaml", "namespace_id": ns_id},
        ).json()
        resp = client.put(f"/catalog/flows/{created['id']}", json={"name": "same"})
        assert resp.status_code == 200
        assert resp.json()["name"] == "same"

    def test_update_flow_namespace_move_with_name_clash_rejected(self, tmp_path):
        ns_a = self._make_namespace()
        cat_b = client.post("/catalog/namespaces", json={"name": "FC2"}).json()
        ns_b = client.post("/catalog/namespaces", json={"name": "FS2", "parent_id": cat_b["id"]}).json()["id"]
        # The flow holding the name has its file: one whose file is gone gives its name up to a move.
        clash_b = tmp_path / "clash_b.yaml"
        clash_b.write_text("flow: {}")
        client.post(
            "/catalog/flows",
            json={"name": "clash", "flow_path": str(clash_b), "namespace_id": ns_b},
        )
        moving = client.post(
            "/catalog/flows",
            json={"name": "clash", "flow_path": "/tmp/clash_a.yaml", "namespace_id": ns_a},
        ).json()
        resp = client.put(f"/catalog/flows/{moving['id']}", json={"namespace_id": ns_b})
        assert resp.status_code == 409
        assert client.get(f"/catalog/flows/{moving['id']}").json()["namespace_id"] == ns_a

    def test_delete_flow(self):
        ns_id = self._make_namespace()
        created = client.post(
            "/catalog/flows",
            json={"name": "del", "flow_path": "/tmp/del.yaml", "namespace_id": ns_id},
        ).json()
        resp = client.delete(f"/catalog/flows/{created['id']}")
        assert resp.status_code == 204

    def test_delete_flow_removes_file_when_requested(self, tmp_path):
        """A desktop's own flow lives anywhere on the machine and is removed on request."""
        ns_id = self._make_namespace()
        flow_file = tmp_path / "to_delete.yaml"
        flow_file.write_text("flow: {}")
        created = client.post(
            "/catalog/flows",
            json={"name": "df", "flow_path": str(flow_file), "namespace_id": ns_id},
        ).json()
        resp = client.delete(f"/catalog/flows/{created['id']}", params={"delete_file": True})
        assert resp.status_code == 204
        assert not flow_file.exists()

    def test_delete_flow_keeps_file_by_default(self, tmp_path):
        ns_id = self._make_namespace()
        flow_file = tmp_path / "keep.yaml"
        flow_file.write_text("flow: {}")
        created = client.post(
            "/catalog/flows",
            json={"name": "kf", "flow_path": str(flow_file), "namespace_id": ns_id},
        ).json()
        resp = client.delete(f"/catalog/flows/{created['id']}")
        assert resp.status_code == 204
        assert flow_file.exists()

    def test_delete_flow_keeps_file_while_another_registration_points_at_it(self, tmp_path):
        ns_id = self._make_namespace()
        flow_file = tmp_path / "shared.yaml"
        flow_file.write_text("flow: {}")
        a = client.post(
            "/catalog/flows",
            json={"name": "a", "flow_path": str(flow_file), "namespace_id": ns_id},
        ).json()
        b = client.post(
            "/catalog/flows",
            json={"name": "b", "flow_path": str(flow_file), "namespace_id": ns_id},
        ).json()
        # Deleting one registration must not delete the file while another still points at it.
        client.delete(f"/catalog/flows/{a['id']}", params={"delete_file": True})
        assert flow_file.exists()
        # Deleting the last registration removes the file.
        client.delete(f"/catalog/flows/{b['id']}", params={"delete_file": True})
        assert not flow_file.exists()

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_server_delete_leaves_a_file_outside_the_flow_folders(self, tmp_path, monkeypatch, caplog, mode):
        """A registration stores any path, so a multi-user server never removes a file it points at elsewhere."""
        ns_id = self._make_namespace()
        outside = tmp_path / "server_config.yaml"
        outside.write_text("token: canary-7f3a\n")
        created = client.post(
            "/catalog/flows", json={"name": "outside", "flow_path": str(outside), "namespace_id": ns_id}
        ).json()
        as_server(monkeypatch, mode)
        with caplog.at_level(logging.WARNING, logger="flowfile_core.catalog.services.flows"):
            resp = client.delete(f"/catalog/flows/{created['id']}", params={"delete_file": True})
        assert resp.status_code == 204
        assert outside.exists()
        assert client.get(f"/catalog/flows/{created['id']}").status_code == 404
        assert "outside the server's flow folders and was left in place" in caplog.text
        assert "canary-7f3a" not in caplog.text

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_server_delete_removes_a_file_inside_the_flow_folders(self, monkeypatch, mode):
        ns_id = self._make_namespace()
        storage.flows_directory.mkdir(parents=True, exist_ok=True)
        inside = storage.flows_directory / f"to_delete_{os.getpid()}.yaml"
        inside.write_text("flow: {}")
        try:
            created = client.post(
                "/catalog/flows", json={"name": "inside", "flow_path": str(inside), "namespace_id": ns_id}
            ).json()
            as_server(monkeypatch, mode)
            resp = client.delete(f"/catalog/flows/{created['id']}", params={"delete_file": True})
            assert resp.status_code == 204
            assert not inside.exists()
        finally:
            inside.unlink(missing_ok=True)

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_server_delete_leaves_a_link_whose_place_or_target_is_outside(self, tmp_path, monkeypatch, mode):
        """The path checked is the path removed: a link outside pointing in and a link inside pointing out both stay."""
        ns_id = self._make_namespace()
        storage.flows_directory.mkdir(parents=True, exist_ok=True)
        inside = storage.flows_directory / f"link_target_{os.getpid()}.yaml"
        inside.write_text("flow: {}")
        outside = tmp_path / "server_config.yaml"
        outside.write_text("token: canary-7f3a\n")
        link_out = tmp_path / "points_in.yaml"
        link_out.symlink_to(inside)
        link_in = storage.flows_directory / f"points_out_{os.getpid()}.yaml"
        link_in.symlink_to(outside)
        try:
            regs = [
                client.post("/catalog/flows", json={"name": n, "flow_path": str(p), "namespace_id": ns_id}).json()
                for n, p in (("points_in", link_out), ("points_out", link_in))
            ]
            as_server(monkeypatch, mode)
            for reg in regs:
                assert client.delete(f"/catalog/flows/{reg['id']}", params={"delete_file": True}).status_code == 204
            assert link_out.is_symlink() and inside.exists()
            assert link_in.is_symlink() and outside.exists()
        finally:
            link_in.unlink(missing_ok=True)
            inside.unlink(missing_ok=True)

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_server_refuses_to_register_a_flow_outside_the_flow_folders(self, tmp_path, monkeypatch, mode):
        """Registration is where an outside path would get in, so a server refuses it there first."""
        ns_id = self._make_namespace()
        outside = tmp_path / "elsewhere.yaml"
        outside.write_text("flow: {}")
        as_server(monkeypatch, mode)
        resp = client.post(
            "/catalog/flows", json={"name": "outside", "flow_path": str(outside), "namespace_id": ns_id}
        )
        assert resp.status_code == 422, resp.text
        assert resp.json()["detail"] == "the flow's file is outside the server's flow folders"
        assert client.get("/catalog/flows").json() == []

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_server_stores_a_registered_path_resolved(self, monkeypatch, mode):
        """One spelling per file, so a second registration cannot hide behind ``flows/sub/../a.yaml``."""
        ns_id = self._make_namespace()
        storage.flows_directory.mkdir(parents=True, exist_ok=True)
        spelled = storage.flows_directory / "sub" / ".." / f"resolved_{os.getpid()}.yaml"
        as_server(monkeypatch, mode)
        resp = client.post(
            "/catalog/flows", json={"name": "spelled", "flow_path": str(spelled), "namespace_id": ns_id}
        )
        assert resp.status_code == 201, resp.text
        assert resp.json()["flow_path"] == str(storage.flows_directory.resolve() / spelled.name)

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_server_finds_a_registration_under_every_spelling_of_its_path(self, tmp_path, monkeypatch, mode):
        """A flows folder reached through a link: registered by the link's spelling, stored resolved, found by
        both, and two registrations spelling the one file two ways count as one for the delete."""
        from flowfile_core.flowfile.catalog_helpers import find_registration_by_path

        ns_id = self._make_namespace()
        storage.flows_directory.mkdir(parents=True, exist_ok=True)
        link = tmp_path / "store_link"
        link.symlink_to(storage.flows_directory, target_is_directory=True)
        name = f"linked_{os.getpid()}.yaml"
        real_file = storage.flows_directory / name
        real_file.write_text("flow: {}")
        real = str(storage.flows_directory.resolve() / name)
        as_server(monkeypatch, mode)
        try:
            by_link = client.post(
                "/catalog/flows", json={"name": "by_link", "flow_path": str(link / name), "namespace_id": ns_id}
            ).json()
            assert by_link["flow_path"] == real
            for spelling in (str(link / name), real):
                assert find_registration_by_path(spelling).id == by_link["id"]
                with get_db_context() as db:
                    service = CatalogService(SQLAlchemyCatalogRepository(db))
                    assert service.resolve_registration_id(spelling) == by_link["id"]
            by_real = client.post(
                "/catalog/flows", json={"name": "by_real", "flow_path": real, "namespace_id": ns_id}
            ).json()
            assert client.delete(f"/catalog/flows/{by_link['id']}", params={"delete_file": True}).status_code == 204
            assert real_file.exists()
            assert client.delete(f"/catalog/flows/{by_real['id']}", params={"delete_file": True}).status_code == 204
            assert not real_file.exists()
        finally:
            real_file.unlink(missing_ok=True)

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_server_finds_a_row_from_before_the_rule_under_the_links_spelling(self, tmp_path, monkeypatch, mode):
        """A row stored before the rule under a link's spelling is found by that spelling before anything resolves,
        so auto-registration adds no second row at the same file."""
        from flowfile_core.flowfile.catalog_helpers import find_registration_by_path

        ns_id = self._make_namespace()
        storage.flows_directory.mkdir(parents=True, exist_ok=True)
        link = tmp_path / "store_link"
        link.symlink_to(storage.flows_directory, target_is_directory=True)
        name = f"pre_rule_{os.getpid()}.yaml"
        (storage.flows_directory / name).write_text("flow: {}")
        with get_db_context() as db:
            row = FlowRegistration(name="pre_rule", flow_path=str(link / name), namespace_id=ns_id, owner_id=1)
            db.add(row)
            db.commit()
            row_id = row.id
        as_server(monkeypatch, mode)
        try:
            with get_db_context() as db:
                service = CatalogService(SQLAlchemyCatalogRepository(db))
                assert service.auto_register_flow(str(link / name), "pre_rule", 1) is None
                assert db.query(FlowRegistration).filter_by(name="pre_rule").count() == 1
            assert find_registration_by_path(str(link / name)).id == row_id
        finally:
            (storage.flows_directory / name).unlink(missing_ok=True)

    def test_desktop_stores_a_registered_path_as_given(self):
        ns_id = self._make_namespace()
        resp = client.post(
            "/catalog/flows", json={"name": "given", "flow_path": "/tmp/sub/../given.yaml", "namespace_id": ns_id}
        )
        assert resp.status_code == 201, resp.text
        assert resp.json()["flow_path"] == "/tmp/sub/../given.yaml"

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_server_does_not_say_whether_a_file_outside_the_flow_folders_exists(self, tmp_path, monkeypatch, mode):
        """A registration from before the rule may point anywhere; its ``file_exists`` tells nobody what is there."""
        ns_id = self._make_namespace()
        outside = tmp_path / "exists.yaml"
        outside.write_text("flow: {}")
        created = client.post(
            "/catalog/flows", json={"name": "exists", "flow_path": str(outside), "namespace_id": ns_id}
        ).json()
        assert created["file_exists"] is True
        as_server(monkeypatch, mode)
        assert client.get(f"/catalog/flows/{created['id']}").json()["file_exists"] is False
        assert [f["file_exists"] for f in client.get("/catalog/flows").json()] == [False]

    def test_delete_flow_leaves_its_scheduled_runs_with_no_schedule(self):
        """A run its schedule started stays as history and names no schedule that is gone, which a database that holds
        the link (Postgres) refuses to delete under it."""
        from datetime import datetime, timezone

        flow = client.post(
            "/catalog/flows",
            json={"name": "nightly", "flow_path": "/tmp/nightly.yaml", "namespace_id": self._make_namespace()},
        ).json()
        made = {"registration_id": flow["id"], "schedule_type": "interval", "interval_seconds": 3600}
        schedule = client.post("/catalog/schedules", json=made).json()
        with get_db_context() as db:
            started = {"user_id": 1, "started_at": datetime.now(timezone.utc), "number_of_nodes": 1}
            run = FlowRun(registration_id=flow["id"], flow_name="nightly", schedule_id=schedule["id"],
                          run_type="scheduled", **started)  # fmt: skip
            db.add(run)
            db.commit()
            run_id = run.id

        assert client.delete(f"/catalog/flows/{flow['id']}").status_code == 204

        with get_db_context() as db:
            assert db.get(FlowRun, run_id).schedule_id is None

    def test_delete_flow_leaves_its_virtual_table_with_no_producer(self):
        """The virtual table a flow made stays, unchanged, and names no flow that is gone: Postgres refuses to delete a
        flow under that link, and SQLite gives the id to a later flow."""
        namespace_id = self._make_namespace()
        flow = client.post(
            "/catalog/flows", json={"name": "maker", "flow_path": "/tmp/maker.yaml", "namespace_id": namespace_id}
        ).json()
        with get_db_context() as db:
            table = CatalogTable(
                name="made",
                namespace_id=namespace_id,
                owner_id=1,
                table_type="virtual",
                producer_registration_id=flow["id"],
            )
            db.add(table)
            db.commit()
            table_id, updated_at = table.id, table.updated_at

        assert client.delete(f"/catalog/flows/{flow['id']}").status_code == 204

        with get_db_context() as db:
            table = db.get(CatalogTable, table_id)
            assert table.producer_registration_id is None
            assert table.updated_at == updated_at

    def test_delete_flow_detaches_runs_preserves_uuid(self):
        """Deleting a flow nulls FlowRun.registration_id but preserves flow_uuid.

        The orphaned runs stay in the global Run History (attributed via uuid)
        but never surface under another flow's per-flow page.
        """
        from datetime import datetime, timezone

        ns_id = self._make_namespace()
        flow = client.post(
            "/catalog/flows",
            json={"name": "victim", "flow_path": "/tmp/victim.yaml", "namespace_id": ns_id},
        ).json()

        with get_db_context() as db:
            reg_uuid = db.query(FlowRegistration.flow_uuid).filter_by(id=flow["id"]).scalar()
            assert reg_uuid is not None
            db.add(
                FlowRun(
                    registration_id=flow["id"],
                    flow_uuid=reg_uuid,
                    flow_name="victim",
                    flow_path="/tmp/victim.yaml",
                    user_id=1,
                    started_at=datetime.now(timezone.utc),
                    number_of_nodes=1,
                    run_type="in_designer_run",
                )
            )
            db.commit()

        client.delete(f"/catalog/flows/{flow['id']}")

        with get_db_context() as db:
            run = db.query(FlowRun).filter_by(flow_uuid=reg_uuid).one()
            assert run.registration_id is None
            assert run.flow_uuid == reg_uuid

    def test_run_history_does_not_leak_after_id_reuse(self):
        """A new flow that happens to take a deleted flow's registration_id
        must not inherit the deleted flow's run history.
        """
        from datetime import datetime, timezone

        ns_id = self._make_namespace()
        original = client.post(
            "/catalog/flows",
            json={"name": "first", "flow_path": "/tmp/first.yaml", "namespace_id": ns_id},
        ).json()
        original_id = original["id"]

        with get_db_context() as db:
            reg_uuid = db.query(FlowRegistration.flow_uuid).filter_by(id=original_id).scalar()
            db.add(
                FlowRun(
                    registration_id=original_id,
                    flow_uuid=reg_uuid,
                    flow_name="first",
                    flow_path="/tmp/first.yaml",
                    user_id=1,
                    started_at=datetime.now(timezone.utc),
                    number_of_nodes=1,
                    run_type="in_designer_run",
                )
            )
            db.commit()

        client.delete(f"/catalog/flows/{original_id}")

        # Force a new registration row to claim the same id (simulating SQLite
        # reusing the freed id, which is what was contaminating the user's
        # per-flow Run History page).
        with get_db_context() as db:
            new_reg = FlowRegistration(
                id=original_id,
                flow_uuid="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                name="reused",
                flow_path="/tmp/reused.yaml",
                namespace_id=ns_id,
                owner_id=1,
            )
            db.add(new_reg)
            db.commit()

        resp = client.get("/catalog/runs", params={"registration_id": original_id})
        assert resp.status_code == 200
        # Must be empty: the orphaned run still has the original flow_uuid,
        # but the new registration has a different flow_uuid.
        assert resp.json()["total"] == 0
        assert resp.json()["items"] == []

    def test_run_history_uses_current_registration_name(self):
        """Run-history list must show the registration's current user-typed name,
        not the file-stem snapshot baked into FlowRun.flow_name at run time.
        """
        from datetime import datetime, timezone

        ns_id = self._make_namespace()
        flow = client.post(
            "/catalog/flows",
            json={"name": "nice_name", "flow_path": "/tmp/nice.yaml", "namespace_id": ns_id},
        ).json()

        with get_db_context() as db:
            reg_uuid = db.query(FlowRegistration.flow_uuid).filter_by(id=flow["id"]).scalar()
            db.add(
                FlowRun(
                    registration_id=flow["id"],
                    flow_uuid=reg_uuid,
                    # Simulate the buggy historical capture: prefixed file stem.
                    flow_name="9_nice_name",
                    flow_path="/tmp/nice.yaml",
                    user_id=1,
                    started_at=datetime.now(timezone.utc),
                    number_of_nodes=1,
                    run_type="in_designer_run",
                )
            )
            db.commit()

        items = client.get("/catalog/runs").json()["items"]
        assert len(items) == 1
        # Display must use the registration's current name, not the snapshot.
        assert items[0]["flow_name"] == "nice_name"

    def test_flow_file_exists_false_for_missing_path(self):
        ns_id = self._make_namespace()
        created = client.post(
            "/catalog/flows",
            json={
                "name": "ghost",
                "flow_path": "/tmp/nonexistent_flow_xyz.yaml",
                "namespace_id": ns_id,
            },
        ).json()
        resp = client.get(f"/catalog/flows/{created['id']}")
        assert resp.json()["file_exists"] is False

    def test_missing_file_warning_is_deduped(self, caplog):
        """First lookup of a missing-file flow logs a warning; subsequent lookups
        within the same process must not re-log it (avoids per-page-load spam)."""
        import logging

        from flowfile_core.catalog.services import flows as flows_module

        ns_id = self._make_namespace()
        created = client.post(
            "/catalog/flows",
            json={
                "name": "ghost_dedupe",
                "flow_path": "/tmp/missing_dedupe_xyz.yaml",
                "namespace_id": ns_id,
            },
        ).json()

        # Reset the process-local memo so this test is order-independent.
        flows_module._warned_missing_paths.clear()
        # Drop any records left over from the POST above; we only want to
        # count what gets emitted by the GETs below.
        caplog.clear()

        with caplog.at_level(logging.WARNING, logger=flows_module.logger.name):
            client.get(f"/catalog/flows/{created['id']}")
            client.get(f"/catalog/flows/{created['id']}")
            client.get(f"/catalog/flows/{created['id']}")

        warnings = [r for r in caplog.records if "references missing file" in r.getMessage()]
        assert len(warnings) == 1, f"expected 1 warning, got {len(warnings)}: {warnings}"

    def test_repository_flow_lookup_by_uuid_and_name(self):
        cat = client.post("/catalog/namespaces", json={"name": "LookupCat"}).json()
        ns_a = client.post("/catalog/namespaces", json={"name": "A", "parent_id": cat["id"]}).json()["id"]
        ns_b = client.post("/catalog/namespaces", json={"name": "B", "parent_id": cat["id"]}).json()["id"]
        first = client.post(
            "/catalog/flows", json={"name": "shared", "flow_path": "/tmp/shared_a.yaml", "namespace_id": ns_a}
        ).json()
        second = client.post(
            "/catalog/flows", json={"name": "shared", "flow_path": "/tmp/shared_b.yaml", "namespace_id": ns_b}
        ).json()

        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            flow_uuid = repo.get_flow(second["id"]).flow_uuid
            assert repo.get_flow_by_uuid(flow_uuid).id == second["id"]
            assert repo.get_flow_by_uuid("00000000-0000-0000-0000-000000000000") is None
            assert [r.id for r in repo.list_flows_by_name("shared")] == [first["id"], second["id"]]
            assert [r.id for r in repo.list_flows_by_name("shared", namespace_id=ns_b)] == [second["id"]]
            assert repo.list_flows_by_name("absent") == []

    def test_ambiguous_flow_error_lists_candidates(self):
        from flowfile_core.catalog import AmbiguousFlowError, CatalogError

        candidates = [
            {"id": 1, "name": "shared", "namespace_id": 3, "namespace_name": "Demo.a"},
            {"id": 2, "name": "shared", "namespace_id": 4, "namespace_name": None},
        ]
        err = AmbiguousFlowError("shared", candidates)
        assert isinstance(err, CatalogError)
        assert err.name == "shared"
        assert err.candidates == candidates
        assert str(err) == "Flow name 'shared' is ambiguous; candidates: Demo.a.shared (id=1), <root>.shared (id=2)"


class TestCatalogTableMaterialization:
    def test_register_table_uses_worker_metadata(self, monkeypatch):
        with get_db_context() as db:
            ns = CatalogNamespace(name="Cat", level=0, owner_id=1)
            db.add(ns)
            db.commit()
            db.refresh(ns)

            schema = CatalogNamespace(name="Schema", level=1, parent_id=ns.id, owner_id=1)
            db.add(schema)
            db.commit()
            db.refresh(schema)

            repo = SQLAlchemyCatalogRepository(db)
            service = CatalogService(repo)

            response_payload = {
                "table_path": "/tmp/fake_delta",
                "column_schema": [{"name": "col_a", "dtype": "Int64"}],
                "row_count": 12,
                "column_count": 1,
                "size_bytes": 2048,
            }

            class FakeResponse:
                ok = True
                status_code = 200
                text = ""

                def json(self):
                    return response_payload

            def fake_trigger(*args, **kwargs):
                return FakeResponse()

            monkeypatch.setattr(
                "flowfile_core.catalog.service.trigger_catalog_materialize",
                fake_trigger,
            )

            table_out = service.register_table(
                name="test_table",
                file_path="/tmp/source.xlsx",
                owner_id=1,
                namespace_id=schema.id,
            )

            assert table_out.row_count == response_payload["row_count"]
            assert table_out.column_count == response_payload["column_count"]
            assert table_out.size_bytes == response_payload["size_bytes"]
            assert table_out.schema_columns[0].name == "col_a"
            assert table_out.schema_columns[0].dtype == "Int64"


# Favorites tests


class TestFavorites:
    def _make_flow(self) -> int:
        cat = client.post("/catalog/namespaces", json={"name": "FavCat"}).json()
        schema = client.post("/catalog/namespaces", json={"name": "FavSch", "parent_id": cat["id"]}).json()
        flow = client.post(
            "/catalog/flows",
            json={"name": "fav_flow", "flow_path": "/tmp/fav.yaml", "namespace_id": schema["id"]},
        ).json()
        return flow["id"]

    def test_add_favorite(self):
        fid = self._make_flow()
        resp = client.post(f"/catalog/flows/{fid}/favorite")
        assert resp.status_code == 201

    def test_list_favorites(self):
        fid = self._make_flow()
        client.post(f"/catalog/flows/{fid}/favorite")
        resp = client.get("/catalog/favorites")
        assert resp.status_code == 200
        assert any(f["id"] == fid for f in resp.json())

    def test_remove_favorite(self):
        fid = self._make_flow()
        client.post(f"/catalog/flows/{fid}/favorite")
        resp = client.delete(f"/catalog/flows/{fid}/favorite")
        assert resp.status_code == 204
        favs = client.get("/catalog/favorites").json()
        assert not any(f["id"] == fid for f in favs)

    def test_favorite_idempotent(self):
        fid = self._make_flow()
        client.post(f"/catalog/flows/{fid}/favorite")
        resp = client.post(f"/catalog/flows/{fid}/favorite")
        assert resp.status_code == 201


# Follows tests


class TestFollows:
    def _make_flow(self) -> int:
        cat = client.post("/catalog/namespaces", json={"name": "FolCat"}).json()
        schema = client.post("/catalog/namespaces", json={"name": "FolSch", "parent_id": cat["id"]}).json()
        flow = client.post(
            "/catalog/flows",
            json={"name": "fol_flow", "flow_path": "/tmp/fol.yaml", "namespace_id": schema["id"]},
        ).json()
        return flow["id"]

    def test_add_follow(self):
        fid = self._make_flow()
        resp = client.post(f"/catalog/flows/{fid}/follow")
        assert resp.status_code == 201

    def test_list_following(self):
        fid = self._make_flow()
        client.post(f"/catalog/flows/{fid}/follow")
        resp = client.get("/catalog/following")
        assert resp.status_code == 200
        assert any(f["id"] == fid for f in resp.json())

    def test_remove_follow(self):
        fid = self._make_flow()
        client.post(f"/catalog/flows/{fid}/follow")
        resp = client.delete(f"/catalog/flows/{fid}/follow")
        assert resp.status_code == 204


# Runs tests


class TestRuns:
    @staticmethod
    def _register(flow_path: Path) -> int:
        cat = client.post("/catalog/namespaces", json={"name": "RunCat"}).json()
        schema = client.post("/catalog/namespaces", json={"name": "RunSch", "parent_id": cat["id"]}).json()
        created = client.post(
            "/catalog/flows", json={"name": "run_flow", "flow_path": str(flow_path), "namespace_id": schema["id"]}
        )
        assert created.status_code == 201, created.text
        return created.json()["id"]

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_server_refuses_to_run_a_file_outside_the_flow_folders(self, tmp_path, monkeypatch, mode):
        spawned: list[str] = []
        monkeypatch.setattr(
            "flowfile_core.catalog.services.runs.spawn_flow_subprocess",
            lambda path, run_id, **kw: spawned.append(path) or 4242,
        )
        outside = tmp_path / "outside.yaml"
        outside.write_text("flow: {}")
        reg_id = self._register(outside)
        as_server(monkeypatch, mode)
        resp = client.post(f"/catalog/flows/{reg_id}/run")
        assert resp.status_code == 422, resp.text
        assert resp.json()["detail"] == "the flow's file is outside the server's flow folders"
        assert spawned == []
        with get_db_context() as db:
            assert db.query(FlowRun).filter_by(registration_id=reg_id).count() == 0

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_server_runs_a_flow_inside_the_flow_folders(self, monkeypatch, mode):
        spawned: list[str] = []
        monkeypatch.setattr(
            "flowfile_core.catalog.services.runs.spawn_flow_subprocess",
            lambda path, run_id, **kw: spawned.append(path) or 4242,
        )
        storage.flows_directory.mkdir(parents=True, exist_ok=True)
        inside = storage.flows_directory / f"run_inside_{os.getpid()}.yaml"
        inside.write_text("flow: {}")
        try:
            reg_id = self._register(inside)
            as_server(monkeypatch, mode)
            resp = client.post(f"/catalog/flows/{reg_id}/run")
            assert resp.status_code == 200, resp.text
            assert spawned == [str(inside.resolve())]
        finally:
            inside.unlink(missing_ok=True)

    def test_list_runs_empty(self):
        resp = client.get("/catalog/runs")
        assert resp.status_code == 200
        data = resp.json()
        assert "items" in data
        assert "total" in data
        assert isinstance(data["items"], list)
        assert data["total"] == 0

    def test_get_run_not_found(self):
        resp = client.get("/catalog/runs/999999")
        assert resp.status_code == 404

    def test_list_runs_pagination(self):
        """Create multiple runs and verify pagination works."""
        from datetime import datetime, timezone

        cat = client.post("/catalog/namespaces", json={"name": "RunCat"}).json()
        schema = client.post(
            "/catalog/namespaces", json={"name": "RunSch", "parent_id": cat["id"]}
        ).json()
        flow = client.post(
            "/catalog/flows",
            json={"name": "run_flow", "flow_path": "/tmp/run_flow.yaml", "namespace_id": schema["id"]},
        ).json()

        # Create 5 runs directly in DB. flow_uuid must be copied from the
        # registration so the per-flow filter (which routes through flow_uuid)
        # finds them.
        with get_db_context() as db:
            reg_uuid = db.query(FlowRegistration.flow_uuid).filter_by(id=flow["id"]).scalar()
            for i in range(5):
                run = FlowRun(
                    registration_id=flow["id"],
                    flow_uuid=reg_uuid,
                    flow_name="run_flow",
                    flow_path="/tmp/run_flow.yaml",
                    user_id=1,
                    started_at=datetime.now(timezone.utc),
                    number_of_nodes=3,
                    run_type="in_designer_run",
                )
                db.add(run)
            db.commit()

        resp = client.get("/catalog/runs", params={"limit": 2, "offset": 0})
        assert resp.status_code == 200
        data = resp.json()
        assert len(data["items"]) == 2
        assert data["total"] == 5

        resp = client.get("/catalog/runs", params={"limit": 2, "offset": 2})
        data = resp.json()
        assert len(data["items"]) == 2
        assert data["total"] == 5

        resp = client.get("/catalog/runs", params={"limit": 2, "offset": 4})
        data = resp.json()
        assert len(data["items"]) == 1
        assert data["total"] == 5

        resp = client.get("/catalog/runs", params={"registration_id": flow["id"]})
        data = resp.json()
        assert data["total"] == 5

        resp = client.get("/catalog/runs", params={"registration_id": 99999})
        data = resp.json()
        assert data["total"] == 0
        assert len(data["items"]) == 0

    # Run logs

    @staticmethod
    def _make_run(run_type: str) -> int:
        """Insert a FlowRun of the given type against a fresh registration."""
        cat = client.post("/catalog/namespaces", json={"name": f"LogCat_{run_type}"}).json()
        schema = client.post(
            "/catalog/namespaces", json={"name": f"LogSch_{run_type}", "parent_id": cat["id"]}
        ).json()
        flow = client.post(
            "/catalog/flows",
            json={
                "name": f"log_flow_{run_type}",
                "flow_path": f"/tmp/log_flow_{run_type}.yaml",
                "namespace_id": schema["id"],
            },
        ).json()
        with get_db_context() as db:
            reg_uuid = db.query(FlowRegistration.flow_uuid).filter_by(id=flow["id"]).scalar()
            run = FlowRun(
                registration_id=flow["id"],
                flow_uuid=reg_uuid,
                flow_name=f"log_flow_{run_type}",
                flow_path=f"/tmp/log_flow_{run_type}.yaml",
                user_id=1,
                started_at=datetime.now(timezone.utc),
                number_of_nodes=1,
                run_type=run_type,
            )
            db.add(run)
            db.commit()
            return run.id

    def test_run_log_endpoint_serves_on_demand_runs(self, run_log_file):
        """A schedule's 'run now' advertises has_log — the endpoint must serve it."""
        run_id = self._make_run("on_demand")
        run_log_file(run_id, "on-demand run output")

        resp = client.get(f"/catalog/runs/{run_id}/log")

        assert resp.status_code == 200
        assert resp.json()["log"] == "on-demand run output"

    @pytest.mark.parametrize(
        "run_type", ["scheduled", "manual", "on_demand", "in_designer_run"]
    )
    def test_has_log_agrees_with_log_endpoint(self, run_log_file, run_type):
        """has_log must be true exactly when the log endpoint returns 200."""
        run_id = self._make_run(run_type)
        run_log_file(run_id, "output")

        has_log = client.get(f"/catalog/runs/{run_id}").json()["has_log"]
        served = client.get(f"/catalog/runs/{run_id}/log").status_code == 200

        assert has_log == served

    def test_run_log_404_when_file_absent(self):
        run_id = self._make_run("scheduled")

        assert client.get(f"/catalog/runs/{run_id}").json()["has_log"] is False
        assert client.get(f"/catalog/runs/{run_id}/log").status_code == 404

    def test_runs_filter_by_the_dispatched_run_type(self):
        run_id = self._make_run("dispatched")

        resp = client.get("/catalog/runs", params={"run_type": "dispatched"})

        assert resp.status_code == 200
        assert run_id in [run["id"] for run in resp.json()["items"]]

    # Completed-run fallback

    @staticmethod
    def _completed_run(service: CatalogService, registration_id: int | None, **kwargs) -> FlowRun:
        now = datetime.now(timezone.utc)
        return service.create_completed_run(
            registration_id=registration_id,
            flow_name="done_flow",
            flow_path="/tmp/done_flow.yaml",
            user_id=1,
            started_at=now,
            ended_at=now,
            success=True,
            nodes_completed=1,
            number_of_nodes=1,
            run_type="in_designer_run",
            **kwargs,
        )

    def test_create_completed_run_takes_the_registrations_flow_uuid(self):
        cat = client.post("/catalog/namespaces", json={"name": "DoneCat"}).json()
        schema = client.post("/catalog/namespaces", json={"name": "DoneSch", "parent_id": cat["id"]}).json()
        flow = client.post(
            "/catalog/flows",
            json={"name": "done_flow", "flow_path": "/tmp/done_flow.yaml", "namespace_id": schema["id"]},
        ).json()
        with get_db_context() as db:
            reg_uuid = db.query(FlowRegistration.flow_uuid).filter_by(id=flow["id"]).scalar()
            run = self._completed_run(CatalogService(SQLAlchemyCatalogRepository(db)), flow["id"])
            assert db.get(FlowRun, run.id).flow_uuid == reg_uuid

        resp = client.get("/catalog/runs", params={"registration_id": flow["id"]})
        assert [item["id"] for item in resp.json()["items"]] == [run.id]

    def test_a_run_whose_start_record_failed_is_written_with_its_flow_uuid(self, tmp_path, monkeypatch):
        """When the start record cannot be written, the completion write still ties the run to its flow."""
        from flowfile_core.routes import routes

        flow_path = tmp_path / "fallback_flow.yaml"
        flow_id = flow_file_handler.add_flow(name="fallback_flow", flow_path=str(flow_path), user_id=1)
        try:
            flow = flow_file_handler.get_flow(flow_id)
            flow.save_flow(str(flow_path))
            auto_register_flow(str(flow_path), "fallback_flow", 1)
            with get_db_context() as db:
                reg = db.query(FlowRegistration).filter_by(flow_path=str(flow_path)).one()
                reg_id, reg_uuid = reg.id, reg.flow_uuid

            def failing_start_run(self, *args, **kwargs):
                raise RuntimeError("run table unavailable")

            monkeypatch.setattr(CatalogService, "start_run", failing_start_run)
            assert flow.try_claim_run()
            routes._run_and_track(flow, user_id=1)

            with get_db_context() as db:
                runs = db.query(FlowRun).filter_by(flow_path=str(flow_path)).all()
                assert [(r.registration_id, r.flow_uuid) for r in runs] == [(reg_id, reg_uuid)]
        finally:
            flow_file_handler.delete_flow(flow_id)


def test_open_run_snapshot_does_not_reuse_registration(tmp_path):
    """A run snapshot serializes source_registration_id; opening it must NOT let that id be
    matched by the registration-scoped reuse — the snapshot opens as a fresh, unlinked tab."""
    from datetime import datetime, timezone

    # Build a real flow and serialize it as the run snapshot. save_flow now scrubs an id that
    # resolves to no registration, so the foreign id is injected into the snapshot text instead.
    flow_path = tmp_path / "snap_src.yaml"
    flow_id = flow_file_handler.add_flow(name="snap_src", flow_path=str(flow_path), user_id=1)
    flow = flow_file_handler.get_flow(flow_id)
    flow.save_flow(str(flow_path))
    snapshot_text = flow_path.read_text().replace("source_registration_id: null", "source_registration_id: 4242")
    flow_file_handler.delete_flow(flow_id)
    assert "4242" in snapshot_text  # sanity: the id is baked into the snapshot

    with get_db_context() as db:
        run = FlowRun(
            registration_id=None,
            flow_name="snap_src",
            flow_path=str(flow_path),
            user_id=1,
            started_at=datetime.now(timezone.utc),
            number_of_nodes=0,
            run_type="in_designer_run",
            flow_snapshot=snapshot_text,
        )
        db.add(run)
        db.commit()
        run_id = run.id

    resp = client.post(f"/catalog/runs/{run_id}/open")
    assert resp.status_code == 200, resp.text
    opened = flow_file_handler.get_flow(resp.json()["flow_id"])
    assert opened.flow_settings.source_registration_id is None  # nulled, cannot hijack reuse


# Stats tests


class TestStats:
    def test_stats_returns_data(self):
        resp = client.get("/catalog/stats")
        assert resp.status_code == 200
        data = resp.json()
        assert "total_namespaces" in data
        assert "total_flows" in data
        assert "total_runs" in data
        assert "total_favorites" in data
        assert "total_virtual_tables" in data
        assert "recent_runs" in data

    def test_stats_counts_only_catalogs(self):
        cat = client.post("/catalog/namespaces", json={"name": "StatCat"}).json()
        client.post("/catalog/namespaces", json={"name": "StatSch", "parent_id": cat["id"]})
        resp = client.get("/catalog/stats")
        assert resp.json()["total_namespaces"] == 1


# Overview tests


class TestOverview:
    """``GET /catalog/overview`` mirrors the per-resource endpoints the catalog screen used to fan out to."""

    def _seed(self) -> dict:
        cat = client.post("/catalog/namespaces", json={"name": "OvCat"}).json()
        schema = client.post("/catalog/namespaces", json={"name": "OvSchema", "parent_id": cat["id"]}).json()
        flow = client.post(
            "/catalog/flows",
            json={"name": "ov_flow", "flow_path": "/tmp/ov_flow.yaml", "namespace_id": schema["id"]},
        ).json()
        client.post(f"/catalog/flows/{flow['id']}/favorite")
        schedule = client.post(
            "/catalog/schedules",
            json={"registration_id": flow["id"], "schedule_type": "interval", "interval_seconds": 3600},
        ).json()
        with get_db_context() as db:
            reg_uuid = db.query(FlowRegistration.flow_uuid).filter_by(id=flow["id"]).scalar()
            for i in range(3):
                db.add(
                    FlowRun(
                        registration_id=flow["id"],
                        flow_uuid=reg_uuid,
                        flow_name="ov_flow",
                        flow_path="/tmp/ov_flow.yaml",
                        user_id=1,
                        started_at=datetime.now(timezone.utc),
                        ended_at=None if i == 0 else datetime.now(timezone.utc),
                        success=None if i == 0 else True,
                        number_of_nodes=1,
                        run_type="manual",
                    )
                )
            db.commit()
        return {"flow": flow, "schedule": schedule}

    def test_overview_matches_individual_endpoints(self):
        seeded = self._seed()
        resp = client.get("/catalog/overview")
        assert resp.status_code == 200
        data = resp.json()

        assert data["stats"] == client.get("/catalog/stats").json()
        assert data["tree"] == client.get("/catalog/namespaces/tree").json()
        assert data["flows"] == client.get("/catalog/flows").json()
        assert data["tables"] == client.get("/catalog/tables").json()
        assert data["favorites"] == client.get("/catalog/favorites").json()
        assert data["schedules"] == client.get("/catalog/schedules").json()
        assert data["active_runs"] == client.get("/catalog/active-runs").json()
        assert data["runs"] == client.get("/catalog/runs", params={"limit": 25, "offset": 0}).json()
        assert data["scheduler"] == client.get("/catalog/scheduler/status").json()
        assert data["schedulers"] == client.get("/catalog/schedulers").json()
        assert data["schedulers"] == [client.get("/catalog/scheduler/status").json()]
        assert data["default_namespace_id"] == client.get("/catalog/default-namespace-id").json()

        assert [f["id"] for f in data["favorites"]] == [seeded["flow"]["id"]]
        assert [s["id"] for s in data["schedules"]] == [seeded["schedule"]["id"]]
        assert len(data["active_runs"]) == 1
        assert data["runs"]["total"] == 3

    def test_overview_runs_limit(self):
        self._seed()
        data = client.get("/catalog/overview", params={"runs_limit": 2}).json()
        assert len(data["runs"]["items"]) == 2
        assert data["runs"]["total"] == 3

        assert client.get("/catalog/overview", params={"runs_limit": 0}).status_code == 422


# Default namespace tests


class TestDefaultNamespace:
    def test_default_namespace_after_init(self):
        """After init_db the General > default namespace should exist."""
        init_db()
        resp = client.get("/catalog/default-namespace-id")
        assert resp.status_code == 200
        ns_id = resp.json()
        assert isinstance(ns_id, int)

        with get_db_context() as db:
            ns = db.get(CatalogNamespace, ns_id)
            assert ns is not None
            assert ns.name == "default"
            assert ns.level == 1
            parent = db.get(CatalogNamespace, ns.parent_id)
            assert parent is not None
            assert parent.name == "General"

    def test_seeded_namespaces_cannot_be_deleted(self):
        """The General catalog and its default schema are refused; a user catalog's own "default" is not."""
        init_db()
        default_id = client.get("/catalog/default-namespace-id").json()
        with get_db_context() as db:
            general_id = db.get(CatalogNamespace, default_id).parent_id
        for ns_id in (default_id, general_id):
            resp = client.delete(f"/catalog/namespaces/{ns_id}")
            assert resp.status_code == 422, resp.text
            assert "relies on it" in resp.json()["detail"]
        assert client.get("/catalog/default-namespace-id").json() == default_id

        cat = client.post("/catalog/namespaces", json={"name": "Mine"}).json()
        own = client.post("/catalog/namespaces", json={"name": "default", "parent_id": cat["id"]}).json()
        assert client.delete(f"/catalog/namespaces/{own['id']}").status_code == 204

    def test_default_namespace_idempotent(self):
        """Calling init_db twice should not duplicate the default namespace."""
        init_db()
        init_db()
        with get_db_context() as db:
            generals = db.query(CatalogNamespace).filter_by(name="General", parent_id=None).all()
            assert len(generals) == 1

    def test_local_flows_namespace_created_on_init(self):
        """init_db should seed General > Local Flows for disk-backed flow registration."""
        init_db()
        with get_db_context() as db:
            general = db.query(CatalogNamespace).filter_by(name="General", parent_id=None).first()
            assert general is not None
            local_flows = (
                db.query(CatalogNamespace).filter_by(name="Local Flows", parent_id=general.id).first()
            )
            assert local_flows is not None
            assert local_flows.level == 1

    def test_local_flows_namespace_idempotent(self):
        """Running init_db twice shouldn't duplicate the Local Flows namespace."""
        init_db()
        init_db()
        with get_db_context() as db:
            general = db.query(CatalogNamespace).filter_by(name="General", parent_id=None).first()
            local_flows_rows = (
                db.query(CatalogNamespace).filter_by(name="Local Flows", parent_id=general.id).all()
            )
            assert len(local_flows_rows) == 1

    def test_ensure_local_flows_namespace_creates_when_missing(self):
        """ensure_local_flows_namespace() self-heals a missing namespace."""
        init_db()
        with get_db_context() as db:
            general = db.query(CatalogNamespace).filter_by(name="General", parent_id=None).first()
            # Delete the Local Flows namespace to simulate an older DB
            local_flows = (
                db.query(CatalogNamespace).filter_by(name="Local Flows", parent_id=general.id).first()
            )
            if local_flows is not None:
                db.delete(local_flows)
                db.commit()

            service = CatalogService(SQLAlchemyCatalogRepository(db))
            ns = service.ensure_local_flows_namespace()
            assert ns is not None
            assert ns.name == "Local Flows"
            assert ns.parent_id == general.id
            assert ns.owner_id == general.owner_id


# Auto-registration tests


class TestAutoRegisterFlow:
    """Tests for auto_register_flow which registers flows in the default namespace."""

    @staticmethod
    def _ensure_default_namespace():
        init_db()

    @staticmethod
    def _get_local_user_id() -> int:
        with get_db_context() as db:
            user = db.query(User).filter_by(username="local_user").first()
            assert user is not None
            return user.id

    def test_registers_flow_in_local_flows_namespace(self):
        """Disk-backed flows land under General > Local Flows by default."""
        self._ensure_default_namespace()
        user_id = self._get_local_user_id()

        auto_register_flow("/tmp/auto_reg_test.yaml", "auto_flow", user_id)

        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter_by(flow_path="/tmp/auto_reg_test.yaml").first()
            assert reg is not None
            assert reg.name == "auto_flow"
            assert reg.owner_id == user_id
            ns = db.get(CatalogNamespace, reg.namespace_id)
            assert ns is not None
            assert ns.name == "Local Flows"

    def test_registers_unnamed_flow_in_unnamed_namespace(self):
        """Quick-created flows (under unnamed_flows/) land in General > Unnamed Flows."""
        self._ensure_default_namespace()
        user_id = self._get_local_user_id()

        auto_register_flow("/tmp/unnamed_flows/quick_flow.yaml", "quick_flow", user_id)

        with get_db_context() as db:
            reg = (
                db.query(FlowRegistration)
                .filter_by(flow_path="/tmp/unnamed_flows/quick_flow.yaml")
                .first()
            )
            assert reg is not None
            ns = db.get(CatalogNamespace, reg.namespace_id)
            assert ns is not None
            assert ns.name == "Unnamed Flows"

    def test_falls_back_to_default_when_local_flows_missing(self, monkeypatch):
        """If the Local Flows namespace is missing (older DBs), fall back to default."""
        self._ensure_default_namespace()
        user_id = self._get_local_user_id()

        # Remove the Local Flows namespace to simulate a pre-existing DB that
        # predates this change (and prevent auto-create via ensure_*).
        with get_db_context() as db:
            general = db.query(CatalogNamespace).filter_by(name="General", parent_id=None).first()
            local_flows = (
                db.query(CatalogNamespace)
                .filter_by(name="Local Flows", parent_id=general.id)
                .first()
            )
            if local_flows is not None:
                db.delete(local_flows)
                db.commit()

        # Patch ensure_local_flows_namespace to return None to simulate the
        # older "default-only" catalog state.
        monkeypatch.setattr(CatalogService, "ensure_local_flows_namespace", lambda self: None)
        auto_register_flow("/tmp/fallback_flow.yaml", "fallback_flow", user_id)

        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter_by(flow_path="/tmp/fallback_flow.yaml").first()
            assert reg is not None
            ns = db.get(CatalogNamespace, reg.namespace_id)
            assert ns is not None
            assert ns.name == "default"

    def test_skips_duplicate_flow_path(self):
        """Calling twice with the same flow_path should not create a duplicate."""
        self._ensure_default_namespace()
        user_id = self._get_local_user_id()

        auto_register_flow("/tmp/dup_auto.yaml", "first", user_id)
        auto_register_flow("/tmp/dup_auto.yaml", "second", user_id)

        with get_db_context() as db:
            regs = db.query(FlowRegistration).filter_by(flow_path="/tmp/dup_auto.yaml").all()
            assert len(regs) == 1
            assert regs[0].name == "first"

    def test_skips_when_user_id_is_none(self):
        """Should return early without creating anything when user_id is None."""
        self._ensure_default_namespace()

        auto_register_flow("/tmp/no_user.yaml", "no_user_flow", None)

        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter_by(flow_path="/tmp/no_user.yaml").first()
            assert reg is None

    def test_skips_when_flow_path_is_none(self):
        """Should return early without creating anything when flow_path is None."""
        self._ensure_default_namespace()
        user_id = self._get_local_user_id()

        auto_register_flow(None, "no_path", user_id)

        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter_by(name="no_path").first()
            assert reg is None

    def test_self_heals_when_root_namespace_missing(self):
        """A wiped catalog root is re-seeded rather than silently skipping.

        The old behaviour returned None + an INFO log, leaving the flow on disk with
        no registration while callers assumed one existed — the source of
        collection-order flakiness that ``restore_seeded_catalog_namespaces`` guards.
        """
        user_id = self._get_local_user_id()
        with get_db_context() as db:
            assert db.query(CatalogNamespace).filter_by(name="General", parent_id=None).first() is None

        auto_register_flow("/tmp/no_ns.yaml", "orphan", user_id)

        with get_db_context() as db:
            general = db.query(CatalogNamespace).filter_by(name="General", parent_id=None).first()
            assert general is not None
            assert general.is_public is True
            reg = db.query(FlowRegistration).filter_by(flow_path="/tmp/no_ns.yaml").first()
            assert reg is not None
            ns = db.get(CatalogNamespace, reg.namespace_id)
            assert ns is not None
            assert ns.name == "Local Flows"

    def test_uses_filename_stem_when_name_is_empty(self):
        """When name is falsy, should fall back to the filename stem."""
        self._ensure_default_namespace()
        user_id = self._get_local_user_id()

        auto_register_flow("/tmp/my_pipeline.yaml", "", user_id)

        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter_by(flow_path="/tmp/my_pipeline.yaml").first()
            assert reg is not None
            assert reg.name == "my_pipeline"


class TestKafkaSyncRootHeal:
    """The kafka sync path must heal a missing root through the canonical helper.

    ``create_namespace`` would mint a *private* General (invisible to other users in
    docker mode) and snapshot env-default catalog storage onto it — a different root
    than init_db seeds and ``ensure_root_catalog`` heals.
    """

    def test_recreated_root_is_public_with_no_storage(self):
        from flowfile_core.routes.kafka import _ensure_sync_namespace

        init_db()
        backup_name = "General_backup_kafka_heal"
        with get_db_context() as db:
            owner_id = db.query(User).filter_by(username="local_user").first().id
            db.query(CatalogNamespace).filter_by(name="General", parent_id=None).first().name = backup_name
            db.commit()

        healed_root_id = None
        sync_id = None
        try:
            with get_db_context() as db:
                service = CatalogService(SQLAlchemyCatalogRepository(db))
                sync_id = _ensure_sync_namespace(service, owner_id)
                sync_ns = db.get(CatalogNamespace, sync_id)
                assert sync_ns is not None
                assert sync_ns.is_public is True
                root = db.get(CatalogNamespace, sync_ns.parent_id)
                healed_root_id = root.id
                assert root.name == "General"
                assert root.is_public is True, "a healed root must be public, like the init_db seed"
                assert root.storage_uri is None, "a healed root must not snapshot env-default storage"
        finally:
            with get_db_context() as db:
                for ns_id in (sync_id, healed_root_id):
                    ns = db.get(CatalogNamespace, ns_id) if ns_id is not None else None
                    if ns is not None:
                        db.delete(ns)
                backup = db.query(CatalogNamespace).filter_by(name=backup_name, parent_id=None).first()
                if backup is not None:
                    backup.name = "General"
                db.commit()


class TestScratchNamespaceCleanup:
    """POST /catalog/namespaces/{id}/cleanup_flows — the bulk drop for scratch schemas."""

    @staticmethod
    def _namespace_id(name: str) -> int:
        with get_db_context() as db:
            general = db.query(CatalogNamespace).filter_by(name="General", parent_id=None).first()
            ns = db.query(CatalogNamespace).filter_by(name=name, parent_id=general.id).first()
            assert ns is not None, f"seeded namespace '{name}' missing"
            return ns.id

    def test_cleanup_drops_rows_and_scratch_files_but_keeps_artifact_flows(self):
        from flowfile_core.database.models import GlobalArtifact, User

        init_db()
        ns_id = self._namespace_id("Unnamed Flows")
        with get_db_context() as db:
            user_id = db.query(User).filter_by(username="local_user").first().id

        scratch_dir = storage.unnamed_flows_directory
        scratch_dir.mkdir(parents=True, exist_ok=True)
        path_a = str(scratch_dir / "cleanup_test_a.yaml")
        path_b = str(scratch_dir / "cleanup_test_b.yaml")
        for p in (path_a, path_b):
            Path(p).write_text("flowfile_name: cleanup_test\n")
            auto_register_flow(p, Path(p).stem, user_id)

        artifact_flow_path = str(scratch_dir / "cleanup_test_kept.yaml")
        with get_db_context() as db:
            kept_flow = FlowRegistration(
                name="cleanup_test_kept", flow_path=artifact_flow_path, namespace_id=ns_id, owner_id=user_id
            )
            db.add(kept_flow)
            db.commit()
            db.refresh(kept_flow)
            kept_id = kept_flow.id
            db.add(
                GlobalArtifact(
                    name="cleanup-test-artifact",
                    source_registration_id=kept_id,
                    owner_id=user_id,
                    status="active",
                    serialization_format="joblib",
                )
            )
            db.commit()

        try:
            resp = client.post(f"/catalog/namespaces/{ns_id}/cleanup_flows")
            assert resp.status_code == 200, resp.text
            result = resp.json()
            assert result["deleted"] >= 2
            assert result["kept"] >= 1

            with get_db_context() as db:
                for p in (path_a, path_b):
                    assert (
                        db.query(FlowRegistration).filter_by(flow_path=p).first() is None
                    ), "scratch registration must be dropped"
                assert db.get(FlowRegistration, kept_id) is not None, "a flow with live artifacts must be kept"
            assert not os.path.exists(path_a) and not os.path.exists(path_b), "scratch files must be removed"
        finally:
            for p in (path_a, path_b):
                Path(p).unlink(missing_ok=True)
            with get_db_context() as db:
                db.query(GlobalArtifact).filter_by(source_registration_id=kept_id).delete()
                db.query(FlowRegistration).filter(
                    FlowRegistration.flow_path.in_([path_a, path_b, artifact_flow_path])
                ).delete(synchronize_session=False)
                db.commit()

    def test_cleanup_tolerates_rows_a_concurrent_sweep_already_deleted(self, monkeypatch):
        """A double-fired cleanup must skip rows the other sweep removed, not 500.

        The loop works from an (id, path) snapshot; a row deleted between the
        snapshot and its turn surfaces as FlowNotFoundError (or ObjectDeletedError
        via the session identity map) and is skipped.
        """
        from flowfile_core.catalog.exceptions import FlowNotFoundError
        from flowfile_core.catalog.service import CatalogService as ServiceClass
        from flowfile_core.database.models import User

        init_db()
        ns_id = self._namespace_id("Unnamed Flows")
        with get_db_context() as db:
            user_id = db.query(User).filter_by(username="local_user").first().id

        scratch_dir = storage.unnamed_flows_directory
        scratch_dir.mkdir(parents=True, exist_ok=True)
        path_gone = str(scratch_dir / "cleanup_race_gone.yaml")
        path_live = str(scratch_dir / "cleanup_race_live.yaml")
        for p in (path_gone, path_live):
            Path(p).write_text("flowfile_name: cleanup_race\n")
            auto_register_flow(p, Path(p).stem, user_id)
        with get_db_context() as db:
            gone_id = db.query(FlowRegistration).filter_by(flow_path=path_gone).one().id

        real_delete = ServiceClass.delete_flow

        def racing_delete(self, registration_id, delete_file=False):
            if registration_id == gone_id:
                raise FlowNotFoundError(registration_id=registration_id)
            return real_delete(self, registration_id, delete_file)

        monkeypatch.setattr(ServiceClass, "delete_flow", racing_delete)
        try:
            resp = client.post(f"/catalog/namespaces/{ns_id}/cleanup_flows")
            assert resp.status_code == 200, resp.text
            with get_db_context() as db:
                assert (
                    db.query(FlowRegistration).filter_by(flow_path=path_live).first() is None
                ), "rows after the raced one must still be swept"
        finally:
            for p in (path_gone, path_live):
                Path(p).unlink(missing_ok=True)
            with get_db_context() as db:
                db.query(FlowRegistration).filter(
                    FlowRegistration.flow_path.in_([path_gone, path_live])
                ).delete(synchronize_session=False)
                db.commit()

    def test_cleanup_rejected_outside_scratch_schemas(self):
        init_db()
        local_flows_id = self._namespace_id("Local Flows")
        resp = client.post(f"/catalog/namespaces/{local_flows_id}/cleanup_flows")
        assert resp.status_code == 403, resp.text
        detail = resp.json()["detail"]
        assert "Unnamed Flows" in detail and "Python Editor" in detail, (
            f"the 403 must name the sweepable schemas, got: {detail!r}"
        )

        resp = client.post("/catalog/namespaces/999999/cleanup_flows")
        assert resp.status_code == 404, resp.text

    def test_lazily_created_scratch_schema_is_public(self):
        """'Python Editor' is made on demand, not seeded. A private one is invisible
        to everyone but General's owner in multi-user mode, so neither the tree nor
        the sweep would ever reach it."""
        init_db()
        with get_db_context() as db:
            general = db.query(CatalogNamespace).filter_by(name="General", parent_id=None).first()
            existing = db.query(CatalogNamespace).filter_by(name="Python Editor", parent_id=general.id).first()
            if existing is not None:
                db.query(FlowRegistration).filter_by(namespace_id=existing.id).delete(synchronize_session=False)
                db.delete(existing)
                db.commit()

        with get_db_context() as db:
            service = CatalogService(SQLAlchemyCatalogRepository(db))
            namespace = service.ensure_python_editor_flows_namespace()
            assert namespace is not None
            assert namespace.is_public is True, "app-managed schemas must be public containers"

    def test_init_db_repairs_a_private_app_managed_schema(self):
        """Installs created before the fix carry a private 'Python Editor' row."""
        init_db()
        with get_db_context() as db:
            service = CatalogService(SQLAlchemyCatalogRepository(db))
            namespace_id = service.ensure_python_editor_flows_namespace().id
            db.query(CatalogNamespace).filter_by(id=namespace_id).update({CatalogNamespace.is_public: False})
            db.commit()

        init_db()

        with get_db_context() as db:
            assert db.get(CatalogNamespace, namespace_id).is_public is True


# Read link / lineage repository tests


class TestReadLinks:
    """Tests for CatalogTableReadLink replace and query methods."""

    @staticmethod
    def _setup_flow_and_table(flow_path: str = "/tmp/reader.yaml"):
        """Create a namespace, flow registration, and catalog table for testing."""
        with get_db_context() as db:
            ns = CatalogNamespace(name="LinkCat", level=0, owner_id=1)
            db.add(ns)
            db.commit()
            db.refresh(ns)

            schema = CatalogNamespace(name="LinkSch", level=1, parent_id=ns.id, owner_id=1)
            db.add(schema)
            db.commit()
            db.refresh(schema)

            flow = FlowRegistration(
                name="reader_flow",
                flow_path=flow_path,
                namespace_id=schema.id,
                owner_id=1,
            )
            db.add(flow)
            db.commit()
            db.refresh(flow)

            table = CatalogTable(
                name="test_table",
                namespace_id=schema.id,
                owner_id=1,
                file_path="/tmp/fake.parquet",
            )
            db.add(table)
            db.commit()
            db.refresh(table)

            return flow.id, table.id

    def test_replace_read_links_creates_record(self):
        flow_id, table_id = self._setup_flow_and_table()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            repo.replace_read_links(flow_id, [table_id])

        with get_db_context() as db:
            link = db.query(CatalogTableReadLink).filter_by(table_id=table_id, registration_id=flow_id).first()
            assert link is not None

    def test_replace_read_links_is_idempotent(self):
        flow_id, table_id = self._setup_flow_and_table()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            repo.replace_read_links(flow_id, [table_id])
            repo.replace_read_links(flow_id, [table_id])

        with get_db_context() as db:
            links = db.query(CatalogTableReadLink).filter_by(table_id=table_id, registration_id=flow_id).all()
            assert len(links) == 1

    def test_replace_read_links_prunes_dropped_tables(self):
        flow_id, table_id = self._setup_flow_and_table()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            repo.replace_read_links(flow_id, [table_id])
            repo.replace_read_links(flow_id, [])

        with get_db_context() as db:
            links = db.query(CatalogTableReadLink).filter_by(registration_id=flow_id).all()
            assert links == []

    def test_list_readers_for_table(self):
        flow_id, table_id = self._setup_flow_and_table()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            repo.replace_read_links(flow_id, [table_id])
            readers = repo.list_readers_for_table(table_id)
            assert len(readers) == 1
            assert readers[0].id == flow_id

    def test_list_readers_for_table_empty(self):
        _, table_id = self._setup_flow_and_table()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            readers = repo.list_readers_for_table(table_id)
            assert readers == []

    def test_list_read_tables_for_flow(self):
        flow_id, table_id = self._setup_flow_and_table()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            repo.replace_read_links(flow_id, [table_id])
            tables = repo.list_read_tables_for_flow(flow_id)
            assert len(tables) == 1
            assert tables[0].id == table_id

    def test_list_read_tables_for_flow_empty(self):
        flow_id, _ = self._setup_flow_and_table()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            tables = repo.list_read_tables_for_flow(flow_id)
            assert tables == []

    def test_multiple_flows_read_same_table(self):
        """Two flows reading the same table should both appear as readers."""
        flow_id_1, table_id = self._setup_flow_and_table()
        with get_db_context() as db:
            flow2 = FlowRegistration(
                name="second_reader",
                flow_path="/tmp/reader2.yaml",
                namespace_id=db.get(FlowRegistration, flow_id_1).namespace_id,
                owner_id=1,
            )
            db.add(flow2)
            db.commit()
            db.refresh(flow2)
            flow_id_2 = flow2.id

        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            repo.replace_read_links(flow_id_1, [table_id])
            repo.replace_read_links(flow_id_2, [table_id])
            readers = repo.list_readers_for_table(table_id)
            reader_ids = {r.id for r in readers}
            assert reader_ids == {flow_id_1, flow_id_2}

    def test_delete_flow_removes_read_links(self):
        """A deleted flow leaves no read links behind for a reused id to inherit."""
        flow_id, table_id = self._setup_flow_and_table()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            repo.replace_read_links(flow_id, [table_id])
            repo.delete_flow(flow_id)

        with get_db_context() as db:
            assert db.query(CatalogTableReadLink).filter_by(registration_id=flow_id).all() == []

    def test_delete_flow_clears_the_writer_of_its_tables_and_fires_no_trigger(self):
        """A table a deleted flow wrote names no writer, so a reused id is not shown as one; its updated_at stays."""
        flow_id, table_id = self._setup_flow_and_table()
        with get_db_context() as db:
            table = db.get(CatalogTable, table_id)
            table.source_registration_id = flow_id
            db.commit()
            before = db.get(CatalogTable, table_id).updated_at
            SQLAlchemyCatalogRepository(db).delete_flow(flow_id)

        with get_db_context() as db:
            table = db.get(CatalogTable, table_id)
            assert (table.source_registration_id, table.updated_at) == (None, before)

    def test_removed_reader_drops_out_of_tables_read(self, tmp_path):
        """End-to-end: the catalog stops reporting a table read once its reader node is gone."""
        from flowfile_core.schemas import input_schema

        flow_path = tmp_path / "reader_flow.yaml"
        reg_id, table_id = self._setup_flow_and_table(flow_path=str(flow_path))
        internal_id = flow_file_handler.add_flow(name="reader_flow", flow_path=str(flow_path), user_id=1)
        graph = flow_file_handler.get_flow(internal_id)
        graph.flow_settings.source_registration_id = reg_id
        graph.add_node_promise(
            input_schema.NodePromise(flow_id=graph.flow_id, node_id=1, node_type="catalog_reader")
        )
        graph.add_catalog_reader(
            input_schema.NodeCatalogReader(flow_id=graph.flow_id, node_id=1, catalog_table_id=table_id)
        )
        graph.save_flow(str(flow_path))

        try:
            with get_db_context() as db:
                svc = CatalogService(SQLAlchemyCatalogRepository(db))
                assert [t.id for t in svc.get_flow(reg_id, user_id=1).tables_read] == [table_id]
                listed = [f for f in svc.list_flows(user_id=1) if f.id == reg_id]
                assert [t.id for t in listed[0].tables_read] == [table_id]

            graph.delete_node(1)
            graph.save_flow(str(flow_path))

            with get_db_context() as db:
                svc = CatalogService(SQLAlchemyCatalogRepository(db))
                assert svc.get_flow(reg_id, user_id=1).tables_read == []
                listed = [f for f in svc.list_flows(user_id=1) if f.id == reg_id]
                assert listed[0].tables_read == []
        finally:
            flow_file_handler.delete_flow(internal_id)


# Table lineage tests (source_registration_id on CatalogTable)


class TestTableLineage:
    """Tests for source_registration_id tracking on catalog tables."""

    @staticmethod
    def _make_namespace_and_flow():
        """Create namespace hierarchy and a flow registration."""
        with get_db_context() as db:
            cat = CatalogNamespace(name="LinCat", level=0, owner_id=1)
            db.add(cat)
            db.commit()
            db.refresh(cat)

            schema = CatalogNamespace(name="LinSch", level=1, parent_id=cat.id, owner_id=1)
            db.add(schema)
            db.commit()
            db.refresh(schema)

            flow = FlowRegistration(
                name="producer_flow",
                flow_path="/tmp/producer.yaml",
                namespace_id=schema.id,
                owner_id=1,
            )
            db.add(flow)
            db.commit()
            db.refresh(flow)
            return schema.id, flow.id

    def test_table_stores_source_registration_id(self):
        schema_id, flow_id = self._make_namespace_and_flow()
        with get_db_context() as db:
            table = CatalogTable(
                name="produced_table",
                namespace_id=schema_id,
                owner_id=1,
                file_path="/tmp/produced.parquet",
                source_registration_id=flow_id,
            )
            db.add(table)
            db.commit()
            db.refresh(table)

            assert table.source_registration_id == flow_id

    def test_table_source_registration_id_nullable(self):
        schema_id, _ = self._make_namespace_and_flow()
        with get_db_context() as db:
            table = CatalogTable(
                name="orphan_table",
                namespace_id=schema_id,
                owner_id=1,
                file_path="/tmp/orphan.parquet",
            )
            db.add(table)
            db.commit()
            db.refresh(table)

            assert table.source_registration_id is None

    def test_list_tables_for_flow(self):
        schema_id, flow_id = self._make_namespace_and_flow()
        with get_db_context() as db:
            for i in range(3):
                db.add(
                    CatalogTable(
                        name=f"t_{i}",
                        namespace_id=schema_id,
                        owner_id=1,
                        file_path=f"/tmp/t_{i}.parquet",
                        source_registration_id=flow_id,
                    )
                )
            db.commit()

            repo = SQLAlchemyCatalogRepository(db)
            tables = repo.list_tables_for_flow(flow_id)
            assert len(tables) == 3

    def test_bulk_get_tables_for_flows(self):
        schema_id, flow_id = self._make_namespace_and_flow()
        with get_db_context() as db:
            flow2 = FlowRegistration(
                name="producer2",
                flow_path="/tmp/producer2.yaml",
                namespace_id=schema_id,
                owner_id=1,
            )
            db.add(flow2)
            db.commit()
            db.refresh(flow2)

            db.add(
                CatalogTable(
                    name="t_a",
                    namespace_id=schema_id,
                    owner_id=1,
                    file_path="/tmp/t_a.parquet",
                    source_registration_id=flow_id,
                )
            )
            db.add(
                CatalogTable(
                    name="t_b",
                    namespace_id=schema_id,
                    owner_id=1,
                    file_path="/tmp/t_b.parquet",
                    source_registration_id=flow2.id,
                )
            )
            db.commit()

            repo = SQLAlchemyCatalogRepository(db)
            result = repo.bulk_get_tables_for_flows([flow_id, flow2.id])
            assert len(result[flow_id]) == 1
            assert result[flow_id][0].name == "t_a"
            assert len(result[flow2.id]) == 1
            assert result[flow2.id][0].name == "t_b"

    def test_bulk_get_tables_for_flows_empty_input(self):
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            result = repo.bulk_get_tables_for_flows([])
            assert result == {}


# Service-level lineage enrichment tests


class TestServiceLineageEnrichment:
    """Tests that CatalogService enriches outputs with lineage data."""

    @staticmethod
    def _setup():
        """Create namespace + flow + table with read link."""
        with get_db_context() as db:
            cat = CatalogNamespace(name="SvcCat", level=0, owner_id=1)
            db.add(cat)
            db.commit()
            db.refresh(cat)

            schema = CatalogNamespace(name="SvcSch", level=1, parent_id=cat.id, owner_id=1)
            db.add(schema)
            db.commit()
            db.refresh(schema)

            producer = FlowRegistration(
                name="the_producer",
                flow_path="/tmp/the_producer.yaml",
                namespace_id=schema.id,
                owner_id=1,
            )
            db.add(producer)
            db.commit()
            db.refresh(producer)

            reader = FlowRegistration(
                name="the_reader",
                flow_path="/tmp/the_reader.yaml",
                namespace_id=schema.id,
                owner_id=1,
            )
            db.add(reader)
            db.commit()
            db.refresh(reader)

            table = CatalogTable(
                name="lineage_table",
                namespace_id=schema.id,
                owner_id=1,
                file_path="/tmp/lineage.parquet",
                source_registration_id=producer.id,
            )
            db.add(table)
            db.commit()
            db.refresh(table)

            repo = SQLAlchemyCatalogRepository(db)
            repo.replace_read_links(reader.id, [table.id])

            return schema.id, producer.id, reader.id, table.id

    def test_table_out_includes_source_registration_name(self):
        from flowfile_core.catalog.service import CatalogService

        _, producer_id, _, table_id = self._setup()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            table_out = svc.get_table(table_id)

        assert table_out.source_registration_id == producer_id
        assert table_out.source_registration_name == "the_producer"

    def test_table_out_includes_read_by_flows(self):
        from flowfile_core.catalog.service import CatalogService

        _, _, reader_id, table_id = self._setup()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            table_out = svc.get_table(table_id)

        assert len(table_out.read_by_flows) == 1
        assert table_out.read_by_flows[0].id == reader_id
        assert table_out.read_by_flows[0].name == "the_reader"

    def test_flow_out_includes_tables_produced(self):
        from flowfile_core.catalog.service import CatalogService

        _, producer_id, _, table_id = self._setup()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            flow_out = svc.get_flow(producer_id, user_id=1)

        assert len(flow_out.tables_produced) >= 1
        table_ids = [t.id for t in flow_out.tables_produced]
        assert table_id in table_ids


# Push-driven table trigger tests


class TestPushTableTrigger:
    """Tests for push-driven table_trigger schedule firing on overwrite_table_data."""

    @staticmethod
    def _setup_table_and_schedule(schedule_type="table_trigger"):
        """Create namespace, flow, table, and schedule. Returns (schema_id, flow_id, table_id, schedule_id)."""
        import tempfile

        import polars as pl

        # Write a real parquet file so overwrite_table_data can read it
        tmp = tempfile.NamedTemporaryFile(suffix=".parquet", delete=False)
        pl.DataFrame({"a": [1, 2, 3]}).write_parquet(tmp.name)

        with get_db_context() as db:
            cat = CatalogNamespace(name="PushCat", level=0, owner_id=1)
            db.add(cat)
            db.commit()
            db.refresh(cat)

            schema = CatalogNamespace(name="PushSch", level=1, parent_id=cat.id, owner_id=1)
            db.add(schema)
            db.commit()
            db.refresh(schema)

            flow = FlowRegistration(
                name="triggered_flow",
                flow_path="/tmp/triggered.yaml",
                namespace_id=schema.id,
                owner_id=1,
            )
            db.add(flow)
            db.commit()
            db.refresh(flow)

            table = CatalogTable(
                name="watched_table",
                namespace_id=schema.id,
                owner_id=1,
                file_path=tmp.name,
            )
            db.add(table)
            db.commit()
            db.refresh(table)

            schedule = FlowSchedule(
                registration_id=flow.id,
                owner_id=1,
                enabled=True,
                schedule_type=schedule_type,
                trigger_table_id=table.id if schedule_type == "table_trigger" else None,
            )
            db.add(schedule)
            db.commit()
            db.refresh(schedule)

            return schema.id, flow.id, table.id, schedule.id, tmp.name

    def test_overwrite_fires_push_trigger(self, monkeypatch):
        """Overwriting a table should create a FlowRun for its table_trigger schedule."""
        schema_id, flow_id, table_id, schedule_id, parquet_path = self._setup_table_and_schedule()

        monkeypatch.setattr(
            "flowfile_core.catalog.services.runs.spawn_flow_subprocess",
            lambda *a, **kw: None,
        )

        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            svc.overwrite_table_data(table_id, parquet_path)

            runs = db.query(FlowRun).filter_by(registration_id=flow_id, run_type="scheduled").all()
            assert len(runs) == 1

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_push_trigger_skips_a_refused_flow_and_goes_on(self, monkeypatch, mode):
        """On a server a schedule whose flow lies outside the flow folders is skipped; the next one still fires."""
        schema_id, outside_flow_id, table_id, _schedule_id, parquet_path = self._setup_table_and_schedule()
        storage.flows_directory.mkdir(parents=True, exist_ok=True)
        inside = storage.flows_directory / f"push_inside_{os.getpid()}.yaml"
        inside.write_text("flow: {}")
        with get_db_context() as db:
            flow = FlowRegistration(name="inside_flow", flow_path=str(inside), namespace_id=schema_id, owner_id=1)
            db.add(flow)
            db.commit()
            db.refresh(flow)
            inside_flow_id = flow.id
            db.add(
                FlowSchedule(
                    registration_id=flow.id,
                    owner_id=1,
                    enabled=True,
                    schedule_type="table_trigger",
                    trigger_table_id=table_id,
                )
            )
            db.commit()
        spawned: list[str] = []
        monkeypatch.setattr(
            "flowfile_core.catalog.services.runs.spawn_flow_subprocess",
            lambda path, run_id, **kw: spawned.append(path) or 4242,
        )
        as_server(monkeypatch, mode)
        try:
            with get_db_context() as db:
                svc = CatalogService(SQLAlchemyCatalogRepository(db))
                assert svc._fire_table_trigger_schedules(table_id, datetime.now(timezone.utc)) == 1
                assert db.query(FlowRun).filter_by(registration_id=outside_flow_id).count() == 0
                assert db.query(FlowRun).filter_by(registration_id=inside_flow_id).count() == 1
            assert spawned == [str(inside.resolve())]
        finally:
            inside.unlink(missing_ok=True)

    def test_push_trigger_skips_active_run(self, monkeypatch):
        """If the flow already has an active run, no new FlowRun should be created."""
        from datetime import datetime, timezone

        schema_id, flow_id, table_id, schedule_id, parquet_path = self._setup_table_and_schedule()

        monkeypatch.setattr(
            "flowfile_core.catalog.services.runs.spawn_flow_subprocess",
            lambda *a, **kw: None,
        )

        # Create an active (unfinished) run. flow_uuid must match the
        # registration so has_active_run (which routes through flow_uuid) finds it.
        with get_db_context() as db:
            reg_uuid = db.query(FlowRegistration.flow_uuid).filter_by(id=flow_id).scalar()
            active_run = FlowRun(
                registration_id=flow_id,
                flow_uuid=reg_uuid,
                flow_name="triggered_flow",
                flow_path="/tmp/triggered.yaml",
                user_id=1,
                started_at=datetime.now(timezone.utc),
                number_of_nodes=0,
                run_type="scheduled",
            )
            db.add(active_run)
            db.commit()

        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            svc.overwrite_table_data(table_id, parquet_path)

            runs = db.query(FlowRun).filter_by(registration_id=flow_id, run_type="scheduled").all()
            assert len(runs) == 1

    def test_push_trigger_updates_schedule_timestamps(self, monkeypatch):
        """After firing, the schedule's last_triggered_at and last_trigger_table_updated_at should be set."""
        schema_id, flow_id, table_id, schedule_id, parquet_path = self._setup_table_and_schedule()

        monkeypatch.setattr(
            "flowfile_core.catalog.services.runs.spawn_flow_subprocess",
            lambda *a, **kw: None,
        )

        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            svc.overwrite_table_data(table_id, parquet_path)

            schedule = db.query(FlowSchedule).get(schedule_id)
            assert schedule.last_triggered_at is not None
            assert schedule.last_trigger_table_updated_at is not None

    def test_push_trigger_ignores_table_set_triggers(self, monkeypatch):
        """table_set_trigger schedules should NOT be fired by the push mechanism."""
        schema_id, flow_id, table_id, schedule_id, parquet_path = self._setup_table_and_schedule(
            schedule_type="table_set_trigger"
        )

        monkeypatch.setattr(
            "flowfile_core.catalog.services.runs.spawn_flow_subprocess",
            lambda *a, **kw: None,
        )

        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            svc.overwrite_table_data(table_id, parquet_path)

            runs = db.query(FlowRun).filter_by(registration_id=flow_id, run_type="scheduled").all()
            assert len(runs) == 0

    @pytest.mark.parametrize("owner_state", ["disabled", "deleted"])
    def test_push_trigger_switches_off_a_schedule_whose_owner_is_not_active(self, monkeypatch, owner_state):
        """A write to the watched table starts no run for a disabled or deleted owner and switches the schedule off."""
        from flowfile_scheduler.engine import OWNER_NOT_ACTIVE

        _schema_id, flow_id, table_id, schedule_id, parquet_path = self._setup_table_and_schedule()
        monkeypatch.setattr("flowfile_core.catalog.services.runs.spawn_flow_subprocess", lambda *a, **kw: None)
        with get_db_context() as db:
            owner = User(username=f"push_owner_{uuid.uuid4().hex[:8]}", disabled=True)
            db.add(owner)
            db.flush()
            db.get(FlowSchedule, schedule_id).owner_id = owner.id
            if owner_state == "deleted":
                db.delete(owner)
            db.commit()
            owner_id = owner.id
        try:
            with get_db_context() as db:
                CatalogService(SQLAlchemyCatalogRepository(db)).overwrite_table_data(table_id, parquet_path)
                assert db.query(FlowRun).filter_by(registration_id=flow_id).count() == 0
                schedule = db.get(FlowSchedule, schedule_id)
                assert (schedule.enabled, schedule.disabled_reason) == (False, OWNER_NOT_ACTIVE)
        finally:
            with get_db_context() as db:
                db.query(User).filter_by(id=owner_id).delete()
                db.commit()


# Trigger arming, metadata-edit suppression, scheduler-run visibility


class TestSqlSaveAsFlowOnAServer:
    """``POST /catalog/sql/save-as-flow`` writes into the server's flows folder, so a server can run it; a desktop
    keeps writing to the folder it always used."""

    def test_desktop_saves_a_query_in_its_own_flows_folder(self, tmp_path, monkeypatch):
        monkeypatch.setattr(storage, "_user_data_dir", tmp_path)
        cat = client.post("/catalog/namespaces", json={"name": "SqlCat"}).json()
        ns_id = client.post("/catalog/namespaces", json={"name": "SqlSchema", "parent_id": cat["id"]}).json()["id"]
        saved = client.post(
            "/catalog/sql/save-as-flow", json={"query": "SELECT 1 AS one", "name": "one", "namespace_id": ns_id}
        )
        assert saved.status_code == 200, saved.text
        flow_path = Path(client.get(f"/catalog/flows/{saved.json()['flow_id']}").json()["flow_path"])
        assert flow_path.parent == tmp_path / "flows" and flow_path.exists()

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_saved_query_lands_in_the_flows_folder_and_runs(self, monkeypatch, mode):
        cat = client.post("/catalog/namespaces", json={"name": "SqlCat"}).json()
        ns_id = client.post("/catalog/namespaces", json={"name": "SqlSchema", "parent_id": cat["id"]}).json()["id"]
        spawned: list[str] = []
        monkeypatch.setattr(
            "flowfile_core.catalog.services.runs.spawn_flow_subprocess",
            lambda path, run_id, **kw: spawned.append(path) or 4242,
        )
        as_server(monkeypatch, mode)
        saved = client.post(
            "/catalog/sql/save-as-flow", json={"query": "SELECT 1 AS one", "name": "one", "namespace_id": ns_id}
        )
        assert saved.status_code == 200, saved.text
        reg_id = saved.json()["flow_id"]
        registration = client.get(f"/catalog/flows/{reg_id}").json()
        flow_path = Path(registration["flow_path"])
        try:
            assert flow_path.is_relative_to(storage.flows_directory.resolve())
            assert registration["file_exists"] is True
            code = client.get(f"/catalog/flows/{reg_id}/code", params={"format": "yaml"}).json()
            assert code["error"] is None and "sql_query" in code["content"]
            run = client.post(f"/catalog/flows/{reg_id}/run")
            assert run.status_code == 200, run.text
            assert spawned == [str(flow_path)]
        finally:
            flow_path.unlink(missing_ok=True)


class TestOverwriteFlowInCatalogOnAServer:
    """``POST /overwrite_flow_in_catalog`` writes over a registration's file only inside the flow folders."""

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_server_leaves_a_registered_file_outside_the_flow_folders(self, tmp_path, monkeypatch, mode):
        cat = client.post("/catalog/namespaces", json={"name": "OwCat"}).json()
        ns_id = client.post("/catalog/namespaces", json={"name": "OwSchema", "parent_id": cat["id"]}).json()["id"]
        target = tmp_path / "target.yaml"
        target.write_text("flow: {}")
        created = client.post(
            "/catalog/flows", json={"name": "target", "flow_path": str(target), "namespace_id": ns_id}
        ).json()
        flow_id = flow_file_handler.add_flow(name="source", flow_path=str(tmp_path / "source.yaml"), user_id=1)
        try:
            as_server(monkeypatch, mode)
            resp = client.post(
                "/overwrite_flow_in_catalog", params={"flow_id": flow_id, "target_registration_id": created["id"]}
            )
            assert resp.status_code == 422, resp.text
            assert resp.json()["detail"] == "the flow's file is outside the server's flow folders"
            assert target.read_text() == "flow: {}"
        finally:
            flow_file_handler.delete_flow(flow_id)


class TestEditorOpensRegisteredFilesInsideTheFlowFolders:
    """``GET /import_flow/`` and ``/save_flow`` neither open nor write over a registered flow's file outside the
    server's flow folders, so a registration from before the rule is left alone through the editor too."""

    @staticmethod
    def _register(flow_path: Path, name: str) -> int:
        cat = client.post("/catalog/namespaces", json={"name": f"EdCat_{name}"}).json()
        ns_id = client.post("/catalog/namespaces", json={"name": "EdSchema", "parent_id": cat["id"]}).json()["id"]
        created = client.post("/catalog/flows", json={"name": name, "flow_path": str(flow_path), "namespace_id": ns_id})
        assert created.status_code == 201, created.text
        return created.json()["id"]

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_server_refuses_to_open_or_save_a_registered_file_outside_the_flow_folders(
        self, tmp_path, monkeypatch, mode
    ):
        outside = tmp_path / "outside.yaml"
        TestFlowCode._save_flow(outside)
        before = outside.read_text(encoding="utf-8")
        self._register(outside, "outside")
        opened = client.get("/import_flow/", params={"flow_path": str(outside)})
        assert opened.status_code == 200, opened.text
        flow_id = opened.json()
        try:
            as_server(monkeypatch, mode)
            refused = client.get("/import_flow/", params={"flow_path": str(outside)})
            assert refused.status_code == 422, refused.text
            assert refused.json()["detail"] == "the flow's file is outside the server's flow folders"
            saved = client.post("/save_flow", params={"flow_id": flow_id})
            assert saved.status_code == 422, saved.text
            assert saved.json()["detail"] == "the flow's file is outside the server's flow folders"
            assert outside.read_text(encoding="utf-8") == before
        finally:
            flow_file_handler.delete_flow(flow_id)

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_server_opens_and_saves_a_registered_file_inside_the_flow_folders(self, monkeypatch, mode):
        storage.flows_directory.mkdir(parents=True, exist_ok=True)
        inside = storage.flows_directory / f"editor_inside_{os.getpid()}.yaml"
        TestFlowCode._save_flow(inside)
        try:
            self._register(inside, "inside")
            as_server(monkeypatch, mode)
            opened = client.get("/import_flow/", params={"flow_path": str(inside)})
            assert opened.status_code == 200, opened.text
            flow_id = opened.json()
            try:
                assert client.post("/save_flow", params={"flow_id": flow_id}).status_code == 200
            finally:
                flow_file_handler.delete_flow(flow_id)
        finally:
            inside.unlink(missing_ok=True)

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_server_registers_a_flow_it_runs_only_inside_the_flow_folders(self, tmp_path, monkeypatch, mode):
        """A run's auto-registration, which a catalog write needs, takes a server's flow only from its flow folders:
        the zero-volume compose test therefore copies its flows into core's flows folder."""
        from flowfile_core.flowfile.catalog_helpers import auto_register_flow

        storage.flows_directory.mkdir(parents=True, exist_ok=True)
        inside = storage.flows_directory / f"run_inside_{os.getpid()}.yaml"
        outside = tmp_path / "run_outside.yaml"
        TestFlowCode._save_flow(inside)
        TestFlowCode._save_flow(outside)
        as_server(monkeypatch, mode)
        try:
            auto_register_flow(str(inside), "run_inside", 1)
            auto_register_flow(str(outside), "run_outside", 1)
            registered = {flow["flow_path"] for flow in client.get("/catalog/flows").json()}
            assert str(inside.resolve()) in registered
            assert not {str(outside), str(outside.resolve())} & registered
        finally:
            inside.unlink(missing_ok=True)

    def test_desktop_opens_and_saves_its_own_flow_anywhere(self, tmp_path):
        anywhere = tmp_path / "anywhere.yaml"
        TestFlowCode._save_flow(anywhere)
        self._register(anywhere, "anywhere")
        opened = client.get("/import_flow/", params={"flow_path": str(anywhere)})
        assert opened.status_code == 200, opened.text
        try:
            assert client.post("/save_flow", params={"flow_id": opened.json()}).status_code == 200
        finally:
            flow_file_handler.delete_flow(opened.json())


class TestTriggerArmingAndRunVisibility:
    """A trigger schedule must be armed with the tables' current state at create
    (and re-arm on re-enable) so the scheduler's first tick sees no change; metadata
    edits must not bump ``updated_at``; scheduler-shaped runs must be visible to
    core's registration-scoped run queries."""

    OLD = datetime(2020, 1, 1, 0, 0, 0)

    @staticmethod
    def _setup(n_tables: int = 1, table_updated_at=None):
        """Create namespace + flow + n tables. Returns (flow_id, [table_ids])."""
        with get_db_context() as db:
            cat = CatalogNamespace(name="ArmCat", level=0, owner_id=1)
            db.add(cat)
            db.commit()
            db.refresh(cat)

            schema = CatalogNamespace(name="ArmSch", level=1, parent_id=cat.id, owner_id=1)
            db.add(schema)
            db.commit()
            db.refresh(schema)

            flow = FlowRegistration(
                name="armed_flow",
                flow_path="/tmp/armed.yaml",
                namespace_id=schema.id,
                owner_id=1,
            )
            db.add(flow)
            db.commit()
            db.refresh(flow)

            table_ids = []
            for idx in range(n_tables):
                kwargs = {}
                if table_updated_at is not None:
                    kwargs["updated_at"] = (
                        table_updated_at[idx] if isinstance(table_updated_at, list) else table_updated_at
                    )
                table = CatalogTable(
                    name=f"armed_table_{idx}",
                    namespace_id=schema.id,
                    owner_id=1,
                    file_path=f"/tmp/armed_{idx}.parquet",
                    **kwargs,
                )
                db.add(table)
                db.commit()
                db.refresh(table)
                table_ids.append(table.id)

            return flow.id, table_ids

    def test_create_table_trigger_arms_watermark(self):
        flow_id, table_ids = self._setup(1)
        with get_db_context() as db:
            svc = CatalogService(SQLAlchemyCatalogRepository(db))
            out = svc.create_schedule(
                registration_id=flow_id,
                owner_id=1,
                schedule_type="table_trigger",
                trigger_table_id=table_ids[0],
            )
            table = db.get(CatalogTable, table_ids[0])
            assert out.last_trigger_table_updated_at == table.updated_at

    def test_create_table_set_trigger_arms_watermark_to_max(self):
        stamps = [datetime(2020, 1, 1, 0, 0, 0), datetime(2021, 6, 5, 4, 3, 2)]
        flow_id, table_ids = self._setup(2, table_updated_at=stamps)
        with get_db_context() as db:
            svc = CatalogService(SQLAlchemyCatalogRepository(db))
            out = svc.create_schedule(
                registration_id=flow_id,
                owner_id=1,
                schedule_type="table_set_trigger",
                trigger_table_ids=table_ids,
            )
            assert out.last_trigger_table_updated_at == max(stamps)

    def test_re_enabling_disabled_trigger_re_arms(self):
        flow_id, table_ids = self._setup(1, table_updated_at=self.OLD)
        with get_db_context() as db:
            svc = CatalogService(SQLAlchemyCatalogRepository(db))
            created = svc.create_schedule(
                registration_id=flow_id,
                owner_id=1,
                schedule_type="table_trigger",
                trigger_table_id=table_ids[0],
            )
            svc.update_schedule(created.id, enabled=False)

            # A write lands while the schedule is disabled.
            bumped = datetime(2026, 3, 1, 12, 0, 0)
            db.get(CatalogTable, table_ids[0]).updated_at = bumped
            db.commit()

            out = svc.update_schedule(created.id, enabled=True)
            assert out.last_trigger_table_updated_at >= bumped

    @pytest.mark.parametrize(
        ("more", "moves"), [({}, True), ({"data_changed": False}, False), ({"cdc_enabled_version": 2}, False)]
    )
    def test_a_write_of_the_same_facts_bumps_updated_at_and_maintenance_or_tracking_does_not(self, more, moves):
        """A table rewritten with as many rows and bytes as it had is still written, for the poll and every reader."""
        from sqlalchemy import text

        _flow_id, table_ids = self._setup(1, table_updated_at=self.OLD)
        facts = {"schema": [{"name": "a", "dtype": "Int64"}], "row_count": 3, "column_count": 1, "size_bytes": 9}
        with get_db_context() as db:
            svc = CatalogService(SQLAlchemyCatalogRepository(db))
            svc.overwrite_table_data(table_ids[0], storage_format="delta", **facts)
            db.execute(
                text("UPDATE catalog_tables SET updated_at = :ts WHERE id = :id"),
                {"ts": "2020-01-01 00:00:00.000000", "id": table_ids[0]},
            )
            db.commit()
            db.expire_all()

            svc.overwrite_table_data(table_ids[0], storage_format="delta", **more, **facts)

            assert (db.get(CatalogTable, table_ids[0]).updated_at > self.OLD) is moves

    def test_metadata_edit_does_not_bump_updated_at(self):
        _flow_id, table_ids = self._setup(1, table_updated_at=self.OLD)
        with get_db_context() as db:
            svc = CatalogService(SQLAlchemyCatalogRepository(db))
            svc.update_table(table_ids[0], name="renamed_table", description="new description")
            db.expire_all()
            assert db.get(CatalogTable, table_ids[0]).updated_at == self.OLD

    def test_deleting_prediction_table_does_not_bump_referrer(self):
        _flow_id, table_ids = self._setup(2, table_updated_at=self.OLD)
        base_id, prediction_id = table_ids
        from sqlalchemy import text

        with get_db_context() as db:
            db.get(CatalogTable, base_id).prediction_table_id = prediction_id
            db.commit()
            # Linking is itself an ORM update (onupdate fires) — reset the baseline.
            db.execute(
                text("UPDATE catalog_tables SET updated_at = :ts WHERE id = :id"),
                {"ts": self.OLD, "id": base_id},
            )
            db.commit()

            svc = CatalogService(SQLAlchemyCatalogRepository(db))
            svc.delete_table(prediction_id)

            db.expire_all()
            base = db.get(CatalogTable, base_id)
            assert base.prediction_table_id is None
            assert base.updated_at == self.OLD

    def test_run_is_visible_only_with_flow_uuid(self):
        """Registration-scoped run queries resolve through ``flow_uuid``, so a run row
        without one is invisible to core — which is why the scheduler must stamp it."""
        flow_id, _table_ids = self._setup(1)
        with get_db_context() as db:
            run = FlowRun(
                registration_id=flow_id,
                flow_uuid=None,
                flow_name="armed_flow",
                flow_path="/tmp/armed.yaml",
                user_id=1,
                started_at=datetime.now(timezone.utc),
                number_of_nodes=0,
                run_type="scheduled",
            )
            db.add(run)
            db.commit()

            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            assert svc.list_runs(registration_id=flow_id).total == 0
            assert repo.has_active_run(flow_id) is False

            run.flow_uuid = db.query(FlowRegistration.flow_uuid).filter_by(id=flow_id).scalar()
            db.commit()

            assert svc.list_runs(registration_id=flow_id).total == 1
            assert repo.has_active_run(flow_id) is True

    def test_list_active_runs_exposes_schedule_id(self):
        flow_id, table_ids = self._setup(1)
        with get_db_context() as db:
            svc = CatalogService(SQLAlchemyCatalogRepository(db))
            schedule = svc.create_schedule(
                registration_id=flow_id,
                owner_id=1,
                schedule_type="table_trigger",
                trigger_table_id=table_ids[0],
            )
            reg_uuid = db.query(FlowRegistration.flow_uuid).filter_by(id=flow_id).scalar()
            db.add(
                FlowRun(
                    registration_id=flow_id,
                    flow_uuid=reg_uuid,
                    flow_name="armed_flow",
                    flow_path="/tmp/armed.yaml",
                    user_id=1,
                    started_at=datetime.now(timezone.utc),
                    number_of_nodes=0,
                    run_type="scheduled",
                    schedule_id=schedule.id,
                )
            )
            db.commit()

            active = svc.list_active_runs()
            assert len(active) == 1
            assert active[0].schedule_id == schedule.id


# Cross-namespace table resolution


class TestCrossNamespaceResolution:
    """Two tables with the same name in different namespaces must be addressable
    without collision: via `ns.name`, via `name + default_namespace_id`, or via
    bare `name` (soft-picks + logs a warning; strict mode raises)."""

    def _seed_two_foo_tables(self) -> tuple[int, int, int, int]:
        """Create catalog with two schemas each containing a 'foo' table. Returns
        (catalog_id, schema_a_id, schema_b_id, foo_a_id)."""
        _cleanup_catalog()
        with get_db_context() as db:
            cat = CatalogNamespace(name="cat", level=0, owner_id=1)
            db.add(cat)
            db.commit()
            db.refresh(cat)
            schema_a = CatalogNamespace(name="ns_a", level=1, parent_id=cat.id, owner_id=1)
            schema_b = CatalogNamespace(name="ns_b", level=1, parent_id=cat.id, owner_id=1)
            db.add_all([schema_a, schema_b])
            db.commit()
            db.refresh(schema_a)
            db.refresh(schema_b)

            foo_a = CatalogTable(
                name="foo",
                namespace_id=schema_a.id,
                owner_id=1,
                file_path="/tmp/foo_a.parquet",
                storage_format="parquet",
            )
            foo_b = CatalogTable(
                name="foo",
                namespace_id=schema_b.id,
                owner_id=1,
                file_path="/tmp/foo_b.parquet",
                storage_format="parquet",
            )
            db.add_all([foo_a, foo_b])
            db.commit()
            db.refresh(foo_a)
            return cat.id, schema_a.id, schema_b.id, foo_a.id

    def test_list_tables_by_name_returns_both(self):
        self._seed_two_foo_tables()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            matches = repo.list_tables_by_name("foo")
            assert len(matches) == 2
            assert {t.name for t in matches} == {"foo"}

    def test_resolve_qualified_disambiguates(self):
        _, schema_a_id, schema_b_id, _ = self._seed_two_foo_tables()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            a = svc.resolve_table("ns_a.foo")
            b = svc.resolve_table("ns_b.foo")
            assert a.namespace_id == schema_a_id
            assert b.namespace_id == schema_b_id

    def test_resolve_fully_qualified_catalog_schema_table(self):
        _, schema_a_id, schema_b_id, _ = self._seed_two_foo_tables()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            assert svc.resolve_table("cat.ns_a.foo").namespace_id == schema_a_id
            assert svc.resolve_table("cat.ns_b.foo").namespace_id == schema_b_id

    def test_resolve_fully_qualified_unknown_namespace_raises(self):
        from flowfile_core.catalog.exceptions import NamespaceNotFoundError

        self._seed_two_foo_tables()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            with pytest.raises(NamespaceNotFoundError):
                svc.resolve_table("nope.ns_a.foo")
            with pytest.raises(NamespaceNotFoundError):
                svc.resolve_table("cat.nope.foo")

    def test_resolve_fully_qualified_unknown_table_raises(self):
        from flowfile_core.catalog.exceptions import TableNotFoundError

        self._seed_two_foo_tables()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            with pytest.raises(TableNotFoundError):
                svc.resolve_table("cat.ns_a.nope")

    def test_resolve_too_many_parts_raises(self):
        from flowfile_core.catalog.exceptions import TableNotFoundError

        self._seed_two_foo_tables()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            with pytest.raises(TableNotFoundError):
                svc.resolve_table("extra.cat.ns_a.foo")
            with pytest.raises(TableNotFoundError):
                svc.resolve_table("cat..foo")

    def test_resolve_bare_with_default_namespace(self):
        _, schema_a_id, _, _ = self._seed_two_foo_tables()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            t = svc.resolve_table("foo", default_namespace_id=schema_a_id)
            assert t.namespace_id == schema_a_id

    def test_resolve_bare_ambiguous_warns_and_picks(self, caplog):
        _, schema_a_id, _, _ = self._seed_two_foo_tables()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            with caplog.at_level("WARNING", logger="flowfile_core.catalog.service"):
                t = svc.resolve_table("foo")
            assert t.namespace_id == schema_a_id  # deterministic pick (lowest namespace_id)
            assert any("Ambiguous table reference 'foo'" in r.message for r in caplog.records)

    def test_resolve_bare_ambiguous_strict_raises(self):
        from flowfile_core.catalog.exceptions import AmbiguousTableError

        self._seed_two_foo_tables()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            with pytest.raises(AmbiguousTableError) as excinfo:
                svc.resolve_table("foo", strict=True)
            assert len(excinfo.value.candidates) == 2

    def test_resolve_missing_raises_not_found(self):
        from flowfile_core.catalog.exceptions import TableNotFoundError

        _cleanup_catalog()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            with pytest.raises(TableNotFoundError):
                svc.resolve_table("does_not_exist")

    def test_reject_dot_in_namespace_name(self):
        _cleanup_catalog()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            with pytest.raises(ValueError, match="must not contain '.'"):
                svc.create_namespace(name="bad.name", owner_id=1)

    def test_reject_dot_in_table_name(self):
        _cleanup_catalog()
        with get_db_context() as db:
            cat = CatalogNamespace(name="cat2", level=0, owner_id=1)
            db.add(cat)
            db.commit()
            db.refresh(cat)

            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            with pytest.raises(ValueError, match="must not contain '.'"):
                svc._validate_table_registration("bad.table", cat.id)

    def test_catalog_table_out_exposes_full_table_name(self):
        _, schema_a_id, _, foo_a_id = self._seed_two_foo_tables()
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            out = svc.get_table(foo_a_id, user_id=1)
            assert out.namespace_name == "ns_a"
            assert out.full_table_name == "ns_a.foo"

    def test_resolve_endpoint_soft_picks_with_warnings(self):
        self._seed_two_foo_tables()
        response = client.get("/catalog/tables/resolve", params={"q": "foo"})
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["table"]["name"] == "foo"
        assert len(body["warnings"]) == 2
        names = [w["namespace_name"] for w in body["warnings"]]
        assert sorted(names) == ["ns_a", "ns_b"]

    def test_resolve_endpoint_strict_returns_409(self):
        self._seed_two_foo_tables()
        response = client.get(
            "/catalog/tables/resolve", params={"q": "foo", "strict": "true"}
        )
        assert response.status_code == 409, response.text
        body = response.json()
        assert body["detail"]["name"] == "foo"
        assert len(body["detail"]["candidates"]) == 2

    def test_resolve_endpoint_qualified(self):
        _, schema_a_id, _, _ = self._seed_two_foo_tables()
        response = client.get("/catalog/tables/resolve", params={"q": "ns_a.foo"})
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["table"]["namespace_id"] == schema_a_id
        assert body["warnings"] == []

    def test_resolve_endpoint_fully_qualified(self):
        _, schema_a_id, _, _ = self._seed_two_foo_tables()
        response = client.get("/catalog/tables/resolve", params={"q": "cat.ns_a.foo"})
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["table"]["namespace_id"] == schema_a_id
        assert body["warnings"] == []

    def test_execute_sql_rewrites_unquoted_qualified_names(self, monkeypatch):
        """``FROM default.catalog_tables`` (unquoted) should be rewritten to
        ``FROM "default.catalog_tables"`` before hitting the polars SQL engine,
        so users can write the form polars doesn't otherwise understand."""
        import flowfile_core.catalog.service as svc_module

        _cleanup_catalog()
        with get_db_context() as db:
            cat = CatalogNamespace(name="default", level=0, owner_id=1)
            db.add(cat)
            db.commit()
            db.refresh(cat)
            # Use a delta-shaped path so resolve_all_queryable_tables returns it.
            import tempfile

            tmpdir = tempfile.mkdtemp()
            # Make it look like a Delta table.
            import os

            os.makedirs(os.path.join(tmpdir, "_delta_log"))
            table = CatalogTable(
                name="catalog_tables",
                namespace_id=cat.id,
                owner_id=1,
                file_path=tmpdir,
                storage_format="delta",
            )
            db.add(table)
            db.commit()

            captured: dict = {}

            def fake_trigger(query, tables, max_rows, virtual_refs=None, *, worker_url):
                captured["query"] = query
                return {
                    "columns": [],
                    "dtypes": [],
                    "rows": [],
                    "total_rows": 0,
                    "truncated": False,
                    "execution_time_ms": 0.0,
                    "used_tables": [],
                }

            monkeypatch.setattr(svc_module, "trigger_sql_query", fake_trigger)

            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            svc.execute_sql_query("SELECT * FROM default.catalog_tables")
            assert captured["query"] == 'SELECT * FROM "default.catalog_tables"'

            svc.execute_sql_query('SELECT * FROM "default.catalog_tables"')
            assert captured["query"] == 'SELECT * FROM "default.catalog_tables"'

            svc.execute_sql_query(
                'SELECT t.id FROM "default.catalog_tables" AS t WHERE t.id > 0'
            )
            assert captured["query"] == (
                'SELECT t.id FROM "default.catalog_tables" AS t WHERE t.id > 0'
            )

            svc.execute_sql_query('SELECT * FROM "default"."catalog_tables"')
            assert captured["query"] == 'SELECT * FROM "default.catalog_tables"'

            svc.execute_sql_query('SELECT * FROM "default" . "catalog_tables"')
            assert captured["query"] == 'SELECT * FROM "default.catalog_tables"'

            svc.execute_sql_query('SELECT * FROM default."catalog_tables"')
            assert captured["query"] == 'SELECT * FROM "default.catalog_tables"'

            svc.execute_sql_query('SELECT * FROM "default".catalog_tables')
            assert captured["query"] == 'SELECT * FROM "default.catalog_tables"'

    def test_queryable_tables_include_bare_and_qualified_keys(self):
        """resolve_all_queryable_tables should expose each table under its qualified
        name ('ns.table') and, when the bare name is unique, also under the bare name."""
        _, schema_a_id, schema_b_id, _ = self._seed_two_foo_tables()
        # Add a uniquely-named table in ns_a to cover the "bare is included" path.
        with get_db_context() as db:
            db.add(
                CatalogTable(
                    name="only_here",
                    namespace_id=schema_a_id,
                    owner_id=1,
                    file_path="/tmp/only_here.parquet",
                    storage_format="parquet",
                )
            )
            db.commit()

            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            # With our non-delta seeds the delta_map stays empty — assert against the
            # full catalog table set via a small helper instead.
            tables = repo.list_tables()
            bare_counts: dict[str, int] = {}
            for t in tables:
                bare_counts[t.name] = bare_counts.get(t.name, 0) + 1

            # foo collides across ns_a/ns_b → bare "foo" must be excluded.
            assert bare_counts["foo"] == 2
            # only_here is unique → bare "only_here" must be included alongside qualified.
            assert bare_counts["only_here"] == 1

            # Verify the real method skips the bare-collision case, keeps the uniquely-named
            # bare, and always emits qualified forms — use virtual tables so we exercise virtual_map.
            # Convert our seeded tables to virtual for the assertion.
            for t in tables:
                t.table_type = "virtual"
            db.commit()

            delta_map, virtual_map = svc.resolve_all_queryable_tables()
            assert "ns_a.foo" in virtual_map
            assert "ns_b.foo" in virtual_map
            assert "foo" not in virtual_map  # collision → bare dropped
            assert "ns_a.only_here" in virtual_map
            assert "only_here" in virtual_map  # unique → bare kept
            # Both qualified forms point to distinct ids.
            assert virtual_map["ns_a.foo"] != virtual_map["ns_b.foo"]
            # Bare alias for unique name points to the same id as its qualified alias.
            assert virtual_map["only_here"] == virtual_map["ns_a.only_here"]

    def test_resolve_namespace_path(self):
        cat_id, schema_a_id, _, _ = self._seed_two_foo_tables()
        with get_db_context() as db:
            from flowfile_core.catalog.services.namespaces import NamespaceService

            ns = NamespaceService(SQLAlchemyCatalogRepository(db))
            assert ns.resolve_namespace_path(schema_a_id) == "cat.ns_a"  # catalog.schema
            assert ns.resolve_namespace_path(cat_id) == "cat"  # level-0 catalog
            assert ns.resolve_namespace_path(None) is None

    def test_resolve_namespace_path_walks_full_chain(self):
        """resolve_namespace_path walks the whole parent chain, so a 3-level namespace
        resolves to catalog.schema.sub — not just its two lowest segments. The tree is
        built directly since create_namespace caps nesting at 2 levels."""
        _cleanup_catalog()
        with get_db_context() as db:
            from flowfile_core.catalog.services.namespaces import NamespaceService

            cat = CatalogNamespace(name="cat", level=0, owner_id=1)
            db.add(cat)
            db.commit()
            db.refresh(cat)
            schema = CatalogNamespace(name="schema", level=1, parent_id=cat.id, owner_id=1)
            db.add(schema)
            db.commit()
            db.refresh(schema)
            sub = CatalogNamespace(name="sub", level=2, parent_id=schema.id, owner_id=1)
            db.add(sub)
            db.commit()
            db.refresh(sub)

            ns = NamespaceService(SQLAlchemyCatalogRepository(db))
            assert ns.resolve_namespace_path(sub.id) == "cat.schema.sub"
            assert ns.resolve_namespace_path(schema.id) == "cat.schema"
            assert ns.resolve_namespace_path(cat.id) == "cat"

    def _seed_demo_market_delta(self, db) -> str:
        """Demo(catalog) -> market(schema) -> fx_rates delta-shaped table. Returns its dir."""
        import os
        import tempfile

        tmpdir = tempfile.mkdtemp()
        os.makedirs(os.path.join(tmpdir, "_delta_log"))  # make it look like a Delta table
        demo = CatalogNamespace(name="Demo", level=0, owner_id=1)
        db.add(demo)
        db.commit()
        db.refresh(demo)
        market = CatalogNamespace(name="market", level=1, parent_id=demo.id, owner_id=1)
        db.add(market)
        db.commit()
        db.refresh(market)
        db.add(
            CatalogTable(
                name="fx_rates",
                namespace_id=market.id,
                owner_id=1,
                file_path=tmpdir,
                storage_format="delta",
            )
        )
        db.commit()
        return tmpdir

    def test_queryable_tables_include_three_part_key(self):
        _cleanup_catalog()
        with get_db_context() as db:
            tmpdir = self._seed_demo_market_delta(db)
            svc = CatalogService(SQLAlchemyCatalogRepository(db))
            delta_map, _ = svc.resolve_all_queryable_tables()
            dir_name = Path(tmpdir).name
            # Fully-qualified 3-part, 2-part, and bare all point at the same table.
            assert delta_map.get("Demo.market.fx_rates") == dir_name
            assert delta_map.get("market.fx_rates") == dir_name
            assert delta_map.get("fx_rates") == dir_name

    def test_execute_sql_resolves_three_part_and_quoted_forms(self, monkeypatch):
        """The 3-part catalog.schema.table forms a user naturally writes — bare, per-segment
        quoted, single quoted identifier, and the mixed single/double quoting from the catalog
        tree — all collapse to the registered flat key and reach the worker."""
        import flowfile_core.catalog.service as svc_module

        _cleanup_catalog()
        with get_db_context() as db:
            self._seed_demo_market_delta(db)

            captured: dict = {}

            def fake_trigger(query, tables, max_rows, virtual_refs=None, *, worker_url):
                captured["query"] = query
                captured["tables"] = tables
                return {
                    "columns": [],
                    "dtypes": [],
                    "rows": [],
                    "total_rows": 0,
                    "truncated": False,
                    "execution_time_ms": 0.0,
                    "used_tables": [],
                }

            monkeypatch.setattr(svc_module, "trigger_sql_query", fake_trigger)

            svc = CatalogService(SQLAlchemyCatalogRepository(db))
            for form in (
                "SELECT * FROM Demo.market.fx_rates",
                'SELECT * FROM "Demo"."market"."fx_rates"',
                'SELECT * FROM "Demo.market.fx_rates"',
                "SELECT * FROM 'Demo'.'market'.\"fx_rates\"",
            ):
                svc.execute_sql_query(form)
                assert captured["query"] == 'SELECT * FROM "Demo.market.fx_rates"', form
                assert "Demo.market.fx_rates" in captured["tables"], form

    def test_table_out_qualified_name_is_three_part(self):
        _, _, _, foo_a_id = self._seed_two_foo_tables()
        with get_db_context() as db:
            svc = CatalogService(SQLAlchemyCatalogRepository(db))
            out = svc.get_table(foo_a_id, user_id=1)
            assert out.qualified_name == "cat.ns_a.foo"  # catalog.schema.table
            assert out.full_table_name == "ns_a.foo"  # unchanged 2-part

    def test_execute_sql_cloud_table_returns_clear_error(self):
        """Object-storage-backed tables aren't queryable in the SQL editor; the error should
        name the table and explain the limitation instead of a raw 'relation not found'."""
        _cleanup_catalog()
        with get_db_context() as db:
            gcat = CatalogNamespace(name="global-catalog", level=0, owner_id=1)
            db.add(gcat)
            db.commit()
            db.refresh(gcat)
            main = CatalogNamespace(name="main", level=1, parent_id=gcat.id, owner_id=1)
            db.add(main)
            db.commit()
            db.refresh(main)
            db.add(
                CatalogTable(
                    name="local",
                    namespace_id=main.id,
                    owner_id=1,
                    file_path="s3://bucket/global-catalog/main/local",
                    storage_format="delta",
                )
            )
            db.commit()

            svc = CatalogService(SQLAlchemyCatalogRepository(db))
            for form in (
                'SELECT * FROM "global-catalog.main.local"',
                'SELECT * FROM "global-catalog"."main"."local"',
            ):
                res = svc.execute_sql_query(form)
                assert res.error is not None, form
                assert "cloud/object storage" in res.error, form
                assert "global-catalog.main.local" in res.error, form

    def test_virtual_tables_not_flagged_as_cloud_limited(self):
        """Virtual tables materialize through their flow (with the flow's credentials), so they
        must resolve normally and never be reported as cloud-limited — even with a cloud path."""
        _cleanup_catalog()
        with get_db_context() as db:
            cat = CatalogNamespace(name="c", level=0, owner_id=1)
            db.add(cat)
            db.commit()
            db.refresh(cat)
            # Virtual table with a cloud-ish path: resolves via its flow, must NOT be flagged.
            db.add(
                CatalogTable(
                    name="v",
                    namespace_id=cat.id,
                    owner_id=1,
                    file_path="s3://bucket/v",
                    storage_format="delta",
                    table_type="virtual",
                )
            )
            # Physical cloud table: the one that IS cloud-limited.
            db.add(
                CatalogTable(
                    name="p",
                    namespace_id=cat.id,
                    owner_id=1,
                    file_path="s3://bucket/p",
                    storage_format="delta",
                )
            )
            db.commit()

            svc = CatalogService(SQLAlchemyCatalogRepository(db))
            found = svc._virtual_tables._object_storage_tables(None, frozenset())
            aliases = {name: display for name, (_, display) in found.items()}
            leaf_names = {a.split(".")[-1] for a in aliases}
            assert "v" not in leaf_names, aliases  # virtual never flagged
            assert "p" in leaf_names, aliases  # physical cloud table flagged
            # And the virtual table is registered as queryable so it can resolve via the flow.
            _, virtual_map = svc.resolve_all_queryable_tables()
            assert "c.v" in virtual_map

    def test_cloud_only_aliases_drop_ambiguous_bare_name(self):
        """Two object-storage tables sharing a bare name across namespaces each keep their
        qualified aliases with the correct display; the colliding bare name is dropped rather
        than last-write-wins to one table's display. A uniquely-named cloud table keeps its bare."""
        _cleanup_catalog()
        with get_db_context() as db:
            cat = CatalogNamespace(name="cat", level=0, owner_id=1)
            db.add(cat)
            db.commit()
            db.refresh(cat)
            ns_a = CatalogNamespace(name="ns_a", level=1, parent_id=cat.id, owner_id=1)
            ns_b = CatalogNamespace(name="ns_b", level=1, parent_id=cat.id, owner_id=1)
            db.add_all([ns_a, ns_b])
            db.commit()
            db.refresh(ns_a)
            db.refresh(ns_b)
            db.add_all(
                [
                    CatalogTable(
                        name="shared", namespace_id=ns_a.id, owner_id=1,
                        file_path="s3://bucket/a/shared", storage_format="delta",
                    ),
                    CatalogTable(
                        name="shared", namespace_id=ns_b.id, owner_id=1,
                        file_path="s3://bucket/b/shared", storage_format="delta",
                    ),
                    CatalogTable(
                        name="solo", namespace_id=ns_a.id, owner_id=1,
                        file_path="s3://bucket/a/solo", storage_format="delta",
                    ),
                ]
            )
            db.commit()

            svc = CatalogService(SQLAlchemyCatalogRepository(db))
            found = svc._virtual_tables._object_storage_tables(None, frozenset())
            aliases = {name: display for name, (_, display) in found.items()}

            # Qualified forms carry each table's own display, never the other's.
            assert aliases["ns_a.shared"] == "cat.ns_a.shared"
            assert aliases["ns_b.shared"] == "cat.ns_b.shared"
            assert aliases["cat.ns_a.shared"] == "cat.ns_a.shared"
            assert aliases["cat.ns_b.shared"] == "cat.ns_b.shared"
            # Colliding bare name dropped (would misattribute under a hardcoded bare_unique).
            assert "shared" not in aliases
            # Unique bare name still kept.
            assert aliases["solo"] == "cat.ns_a.solo"

    def test_execute_sql_missing_virtual_producer_flow_returns_clear_error(self):
        """A virtual table whose producer flow file is gone should give a clear reason,
        not a swallowed warning + a downstream 'relation not found'."""
        _cleanup_catalog()
        with get_db_context() as db:
            cat = CatalogNamespace(name="c", level=0, owner_id=1)
            db.add(cat)
            db.commit()
            db.refresh(cat)
            reg = FlowRegistration(
                name="producer", flow_path="/nonexistent/does_not_exist.yaml", owner_id=1, namespace_id=cat.id
            )
            db.add(reg)
            db.commit()
            db.refresh(reg)
            db.add(
                CatalogTable(
                    name="broken_virtual",
                    namespace_id=cat.id,
                    owner_id=1,
                    table_type="virtual",
                    producer_registration_id=reg.id,
                )
            )
            db.commit()

            svc = CatalogService(SQLAlchemyCatalogRepository(db))
            res = svc.execute_sql_query("SELECT * FROM broken_virtual")
            assert res.error is not None
            assert "broken_virtual" in res.error
            assert "could not be resolved" in res.error
            assert "source flow is missing" in res.error

    def test_execute_sql_unknown_table_names_full_reference(self, monkeypatch):
        """polars reports only the first segment of an a.b.c reference; the SQL editor should
        name the full table the user wrote instead of blaming the (existing) catalog."""
        import flowfile_core.catalog.service as svc_module

        _cleanup_catalog()
        with get_db_context() as db:
            self._seed_demo_market_delta(db)  # a queryable table so we reach the worker call

            def fake_trigger(query, tables, max_rows, virtual_refs=None, *, worker_url):
                return {
                    "columns": [],
                    "dtypes": [],
                    "rows": [],
                    "total_rows": 0,
                    "truncated": False,
                    "execution_time_ms": 0.0,
                    "used_tables": [],
                    "error": "relation 'global-catalog' was not found",
                }

            monkeypatch.setattr(svc_module, "trigger_sql_query", fake_trigger)
            svc = CatalogService(SQLAlchemyCatalogRepository(db))
            res = svc.execute_sql_query('SELECT * FROM "global-catalog".main.locals')
            assert res.error is not None
            assert "global-catalog.main.locals" in res.error
            assert "was not found in the catalog" in res.error

    def test_schedule_out_includes_namespace_fields(self):
        _, schema_a_id, _, foo_a_id = self._seed_two_foo_tables()
        with get_db_context() as db:
            flow_reg = FlowRegistration(
                name="sched_flow", namespace_id=schema_a_id, owner_id=1, flow_path="/tmp/unused.yaml"
            )
            db.add(flow_reg)
            db.commit()
            db.refresh(flow_reg)

            schedule = FlowSchedule(
                registration_id=flow_reg.id,
                owner_id=1,
                schedule_type="table_trigger",
                trigger_table_id=foo_a_id,
                enabled=True,
            )
            db.add(schedule)
            db.commit()
            db.refresh(schedule)

            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            out = svc._schedule_to_out(schedule)
            assert out.trigger_namespace_id == schema_a_id
            assert out.trigger_namespace_name == "ns_a"
            assert out.trigger_full_table_name == "ns_a.foo"


class TestRewriteQualifiedReferences:
    """Pure-function tests for the N-part SQL identifier rewriter."""

    NAMES = {"Demo.market.fx_rates", "market.fx_rates", "fx_rates"}

    def _rw(self, query: str) -> str:
        from flowfile_core.catalog.text_utils import rewrite_qualified_references

        return rewrite_qualified_references(query, self.NAMES)

    @pytest.mark.parametrize(
        "form",
        [
            "SELECT * FROM Demo.market.fx_rates",
            'SELECT * FROM "Demo"."market"."fx_rates"',
            'SELECT * FROM "Demo.market.fx_rates"',
            "SELECT * FROM 'Demo'.'market'.\"fx_rates\"",
            'SELECT * FROM "Demo" . "market" . "fx_rates"',
        ],
    )
    def test_three_part_forms_collapse_to_flat_identifier(self, form):
        assert self._rw(form) == 'SELECT * FROM "Demo.market.fx_rates"'

    def test_two_part_and_bare_unchanged_behaviour(self):
        assert self._rw("SELECT * FROM market.fx_rates") == 'SELECT * FROM "market.fx_rates"'
        assert self._rw('SELECT * FROM "market"."fx_rates"') == 'SELECT * FROM "market.fx_rates"'
        assert self._rw("SELECT * FROM fx_rates") == "SELECT * FROM fx_rates"  # bare: no dot, untouched

    def test_column_qualifier_on_three_part_table(self):
        assert (
            self._rw("SELECT Demo.market.fx_rates.col FROM Demo.market.fx_rates")
            == 'SELECT "Demo.market.fx_rates".col FROM "Demo.market.fx_rates"'
        )

    def test_string_literals_are_not_clobbered(self):
        # A whole-string literal containing a dot (or a registered name) must never be rewritten:
        # the joining '.' is matched outside quotes.
        assert (
            self._rw("SELECT * FROM market.fx_rates WHERE label = 'market.fx_rates'")
            == "SELECT * FROM \"market.fx_rates\" WHERE label = 'market.fx_rates'"
        )
        assert self._rw("SELECT * FROM fx_rates WHERE c = 'US'") == "SELECT * FROM fx_rates WHERE c = 'US'"

    @pytest.mark.parametrize(
        "form",
        ['SELECT * FROM main.default."city-sales-unique"', "SELECT * FROM main.default.city-sales-unique"],
    )
    def test_a_name_that_continues_another_after_a_hyphen_is_collapsed_whole(self, form):
        from flowfile_core.catalog.text_utils import rewrite_qualified_references

        names = {
            f"{prefix}{table}"
            for table in ("city-sales", "city-sales-unique")
            for prefix in ("main.default.", "default.", "")
        }
        assert rewrite_qualified_references(form, names) == 'SELECT * FROM "main.default.city-sales-unique"'


class TestFriendlyRelationError:
    """Pure-function tests for clarifying polars 'relation not found' errors."""

    def _f(self, err: str, q: str) -> str:
        from flowfile_core.catalog.text_utils import friendly_relation_error

        return friendly_relation_error(err, q)

    def test_multipart_reference_names_full_table(self):
        out = self._f("relation 'global-catalog' was not found", 'SELECT * FROM "global-catalog".main.locals')
        assert "global-catalog.main.locals" in out
        assert "was not found in the catalog" in out

    def test_single_part_unknown_left_as_is(self):
        err = "relation 'nonexistent' was not found"
        assert self._f(err, "SELECT * FROM nonexistent") == err  # already clear

    def test_unrelated_error_passthrough(self):
        assert self._f("some parse error", "SELECT 1") == "some parse error"

    def test_whitespace_around_dots_is_dropped(self):
        out = self._f("relation 'cat' was not found", "SELECT * FROM cat  .\t'main' .  tbl")
        assert "Table 'cat.main.tbl' was not found" in out

    def test_long_whitespace_run_stays_fast(self):
        import time

        query = "SELECT * FROM cat." + " " * 50_000 + "x"
        start = time.perf_counter()
        out = self._f("relation 'cat' was not found", query)
        assert time.perf_counter() - start < 1
        assert "Table 'cat.x' was not found" in out


class TestCronSchedules:
    """Cron schedule create/read/update via the catalog API."""

    @staticmethod
    def _register_flow() -> int:
        with get_db_context() as db:
            flow = FlowRegistration(name="cron_flow", flow_path="/tmp/cron_flow.flowfile", owner_id=1)
            db.add(flow)
            db.commit()
            db.refresh(flow)
            return flow.id

    def test_create_cron_schedule(self):
        flow_id = self._register_flow()
        resp = client.post(
            "/catalog/schedules",
            json={
                "registration_id": flow_id,
                "schedule_type": "cron",
                "cron_expression": "0 9 * * 1-5",
                "cron_timezone": "Europe/Amsterdam",
                "name": "Weekday morning",
            },
        )
        assert resp.status_code == 201, resp.text
        data = resp.json()
        assert data["schedule_type"] == "cron"
        assert data["cron_expression"] == "0 9 * * 1-5"
        assert data["cron_timezone"] == "Europe/Amsterdam"

        got = client.get(f"/catalog/schedules/{data['id']}")
        assert got.status_code == 200
        assert got.json()["cron_expression"] == "0 9 * * 1-5"

    def test_create_cron_invalid_expression_rejected(self):
        flow_id = self._register_flow()
        resp = client.post(
            "/catalog/schedules",
            json={
                "registration_id": flow_id,
                "schedule_type": "cron",
                "cron_expression": "not a cron",
                "cron_timezone": "UTC",
            },
        )
        assert resp.status_code == 422, resp.text

    def test_update_cron_expression(self):
        flow_id = self._register_flow()
        created = client.post(
            "/catalog/schedules",
            json={
                "registration_id": flow_id,
                "schedule_type": "cron",
                "cron_expression": "0 9 * * *",
                "cron_timezone": "UTC",
            },
        ).json()
        resp = client.put(
            f"/catalog/schedules/{created['id']}",
            json={"cron_expression": "0 18 * * *"},
        )
        assert resp.status_code == 200, resp.text
        assert resp.json()["cron_expression"] == "0 18 * * *"

    def test_update_cron_on_non_cron_schedule_rejected(self):
        # Cron fields must not be stored on a non-cron schedule (they'd be silently ignored).
        flow_id = self._register_flow()
        with get_db_context() as db:
            sched = FlowSchedule(
                registration_id=flow_id,
                owner_id=1,
                schedule_type="interval",
                interval_seconds=3600,
                enabled=True,
            )
            db.add(sched)
            db.commit()
            db.refresh(sched)
            sched_id = sched.id
        resp = client.put(
            f"/catalog/schedules/{sched_id}",
            json={"cron_expression": "0 9 * * *"},
        )
        assert resp.status_code == 422, resp.text

    def test_validate_cron_endpoint(self):
        # Same croniter rules as create, but returns a flag (200) instead of 422
        # so the builder can gate its submit button on the backend's verdict.
        ok = client.post(
            "/catalog/schedules/validate-cron",
            json={"cron_expression": "0 9 * * 1-5", "cron_timezone": "Europe/Amsterdam"},
        )
        assert ok.status_code == 200, ok.text
        assert ok.json() == {"valid": True, "error": None}

        bad_expr = client.post(
            "/catalog/schedules/validate-cron",
            json={"cron_expression": "not a cron", "cron_timezone": "UTC"},
        )
        assert bad_expr.status_code == 200, bad_expr.text
        assert bad_expr.json()["valid"] is False
        assert bad_expr.json()["error"]  # carries the backend's reason

        bad_tz = client.post(
            "/catalog/schedules/validate-cron",
            json={"cron_expression": "0 9 * * *", "cron_timezone": "Not/AZone"},
        )
        assert bad_tz.status_code == 200, bad_tz.text
        assert bad_tz.json()["valid"] is False


def test_deleting_a_schedule_keeps_its_runs_without_it():
    flow_id = TestCronSchedules._register_flow()
    created = client.post(
        "/catalog/schedules", json={"registration_id": flow_id, "schedule_type": "interval", "interval_seconds": 3600}
    )
    assert created.status_code == 201, created.text
    sched_id = created.json()["id"]
    with get_db_context() as db:
        run = FlowRun(
            registration_id=flow_id,
            flow_name="cron_flow",
            user_id=1,
            started_at=datetime(2026, 1, 1),
            ended_at=datetime(2026, 1, 1),
            success=True,
            notification_processed_at=datetime(2026, 1, 1),
            run_type="scheduled",
            schedule_id=sched_id,
        )
        db.add(run)
        db.commit()
        run_id = run.id

    assert client.delete(f"/catalog/schedules/{sched_id}").status_code == 204

    with get_db_context() as db:
        assert db.get(FlowSchedule, sched_id) is None
        kept = db.get(FlowRun, run_id)
        assert kept is not None and kept.schedule_id is None


class TestScheduleBackend:
    """A schedule names the backend its runs go to; Run now and the push trigger pass it as ``--backend``."""

    @staticmethod
    def _spawns(monkeypatch) -> list[dict]:
        calls: list[dict] = []
        monkeypatch.setattr(
            "flowfile_core.catalog.services.runs.spawn_flow_subprocess",
            lambda *a, **kw: calls.append(kw) or None,
        )
        return calls

    def test_create_get_clear_and_keep(self):
        flow_id = TestCronSchedules._register_flow()
        created = client.post(
            "/catalog/schedules",
            json={
                "registration_id": flow_id,
                "schedule_type": "interval",
                "interval_seconds": 3600,
                "backend": " worker:team ",
            },
        )
        assert created.status_code == 201, created.text
        sched_id = created.json()["id"]
        assert created.json()["backend"] == "worker:team"
        assert client.get(f"/catalog/schedules/{sched_id}").json()["backend"] == "worker:team"

        kept = client.put(f"/catalog/schedules/{sched_id}", json={"enabled": False})
        assert kept.status_code == 200, kept.text
        assert kept.json()["backend"] == "worker:team"

        cleared = client.put(f"/catalog/schedules/{sched_id}", json={"backend": ""})
        assert cleared.status_code == 200, cleared.text
        assert cleared.json()["backend"] is None
        with get_db_context() as db:
            assert db.get(FlowSchedule, sched_id).backend is None

    def test_create_without_a_backend_stores_null(self):
        flow_id = TestCronSchedules._register_flow()
        created = client.post(
            "/catalog/schedules",
            json={"registration_id": flow_id, "schedule_type": "interval", "interval_seconds": 3600},
        ).json()
        assert created["backend"] is None

    def test_run_now_passes_the_backend(self, monkeypatch):
        calls = self._spawns(monkeypatch)
        flow_id = TestCronSchedules._register_flow()
        named = client.post(
            "/catalog/schedules",
            json={
                "registration_id": flow_id,
                "schedule_type": "interval",
                "interval_seconds": 3600,
                "backend": "worker:team",
            },
        ).json()
        assert client.post(f"/catalog/schedules/{named['id']}/run-now").status_code == 200
        assert calls[-1]["backend"] == "worker:team"

        other_flow = TestCronSchedules._register_flow()
        plain = client.post(
            "/catalog/schedules",
            json={"registration_id": other_flow, "schedule_type": "interval", "interval_seconds": 3600},
        ).json()
        assert client.post(f"/catalog/schedules/{plain['id']}/run-now").status_code == 200
        assert calls[-1]["backend"] is None

    @pytest.mark.parametrize("backend", ["worker:team", None])
    def test_push_trigger_passes_the_backend_and_none_without_one(self, monkeypatch, backend):
        calls = self._spawns(monkeypatch)
        _schema_id, _flow_id, table_id, schedule_id, parquet_path = TestPushTableTrigger._setup_table_and_schedule()
        with get_db_context() as db:
            db.get(FlowSchedule, schedule_id).backend = backend
            db.commit()

        with get_db_context() as db:
            CatalogService(SQLAlchemyCatalogRepository(db)).overwrite_table_data(table_id, parquet_path)

        assert [kw["backend"] for kw in calls] == [backend]

    @pytest.mark.parametrize("backend", ["-x", " --port=1", "w" * 256])
    def test_a_backend_that_reads_as_an_option_or_is_too_long_is_refused(self, backend):
        flow_id = TestCronSchedules._register_flow()
        body = {"registration_id": flow_id, "schedule_type": "interval", "interval_seconds": 3600}
        refused = client.post("/catalog/schedules", json={**body, "backend": backend})
        assert refused.status_code == 422, refused.text
        assert "cannot start with '-'" in refused.json()["detail"][0]["msg"]
        assert client.get("/catalog/schedules", params={"registration_id": flow_id}).json() == []

        sched_id = client.post("/catalog/schedules", json={**body, "backend": "worker:team"}).json()["id"]
        refused = client.put(f"/catalog/schedules/{sched_id}", json={"backend": backend})
        assert refused.status_code == 422, refused.text
        with get_db_context() as db:
            assert db.get(FlowSchedule, sched_id).backend == "worker:team"


# Catalog table storage-deletion tests


class TestCatalogTableStorageDeletion:
    """delete_table only removes Flowfile-managed storage; external files are kept."""

    def _make_namespace(self) -> int:
        cat = client.post("/catalog/namespaces", json={"name": "TC"}).json()
        schema = client.post("/catalog/namespaces", json={"name": "TS", "parent_id": cat["id"]}).json()
        return schema["id"]

    def _insert_table(self, namespace_id: int, file_path: str, storage_format: str) -> int:
        with get_db_context() as db:
            owner_id = db.query(User).first().id
            table = CatalogTable(
                name=f"t_{file_path.split('/')[-1]}",
                namespace_id=namespace_id,
                owner_id=owner_id,
                file_path=file_path,
                storage_format=storage_format,
            )
            db.add(table)
            db.commit()
            return table.id

    def test_delete_managed_table_removes_storage(self):
        from shared.storage_config import storage

        ns_id = self._make_namespace()
        managed_dir = storage.catalog_tables_directory / "test_managed_tbl"
        managed_dir.mkdir(parents=True, exist_ok=True)
        (managed_dir / "data.parquet").write_bytes(b"x")
        table_id = self._insert_table(ns_id, str(managed_dir), "delta")

        resp = client.delete(f"/catalog/tables/{table_id}", params={"delete_file": True})
        assert resp.status_code == 204
        assert not managed_dir.exists()

    def test_delete_external_table_preserves_storage(self, tmp_path):
        ns_id = self._make_namespace()
        external = tmp_path / "my_own_data.parquet"
        external.write_bytes(b"x")
        table_id = self._insert_table(ns_id, str(external), "parquet")

        resp = client.delete(f"/catalog/tables/{table_id}", params={"delete_file": True})
        assert resp.status_code == 204
        assert external.exists()  # external/user-owned file must never be deleted

    def test_delete_managed_table_keeps_storage_without_flag(self):
        from shared.storage_config import storage

        ns_id = self._make_namespace()
        managed_dir = storage.catalog_tables_directory / "test_keep_tbl"
        managed_dir.mkdir(parents=True, exist_ok=True)
        (managed_dir / "data.parquet").write_bytes(b"x")
        table_id = self._insert_table(ns_id, str(managed_dir), "delta")

        resp = client.delete(f"/catalog/tables/{table_id}")  # delete_file defaults False
        assert resp.status_code == 204
        assert managed_dir.exists()
        # cleanup
        import shutil

        shutil.rmtree(managed_dir, ignore_errors=True)


class TestSaveFlowToCatalog:
    """``/save_flow_to_catalog`` Save-As semantics: a new name copies (leaves the
    original intact), and a name freed by a deleted file can be reclaimed."""

    def _make_namespace(self) -> int:
        cat = client.post("/catalog/namespaces", json={"name": "SaveCat"}).json()
        schema = client.post("/catalog/namespaces", json={"name": "SaveSchema", "parent_id": cat["id"]}).json()
        return schema["id"]

    def _user_id(self) -> int:
        with get_db_context() as db:
            return db.query(User).first().id

    def _new_inmemory_flow(self, name: str) -> int:
        """Create a quick-create scratch flow in the in-memory handler."""
        return flow_file_handler.add_flow(name=name, user_id=self._user_id())

    def _path_of(self, flow_id: int) -> Path:
        return Path(flow_file_handler.get_flow(flow_id).flow_settings.path)

    @staticmethod
    def _cleanup(flow_ids: tuple[int, ...], paths: tuple[Path, ...]) -> None:
        for p in paths:
            p.unlink(missing_ok=True)
        for fid in flow_ids:
            try:
                flow_file_handler.delete_flow(fid)
            except Exception:
                pass

    def test_unnamed_flow_has_friendly_untitled_name(self):
        """A quick-created flow (no name) reads clearly as unnamed and keeps the display
        name out of the on-disk filename (filesystem-safe, unique per flow id)."""
        from flowfile_core.flowfile.handler import create_flow_name, create_unnamed_flow_filename

        assert create_flow_name().startswith("Untitled flow ")
        assert ".yaml" not in create_flow_name()
        fname = create_unnamed_flow_filename(1234)
        assert fname.endswith(".yaml") and "1234" in fname
        assert " " not in fname and ":" not in fname

        fid = flow_file_handler.add_flow(user_id=self._user_id())
        path = Path(flow_file_handler.get_flow(fid).flow_settings.path)
        try:
            name = flow_file_handler.get_flow(fid).flow_settings.name
            assert name.startswith("Untitled flow "), name
            assert str(path).startswith(str(storage.unnamed_flows_directory)), path
            # File name is filesystem-safe and decoupled from the display name.
            assert path.name != name
            assert " " not in path.name and ":" not in path.name
            assert path.name.endswith(".yaml")
        finally:
            self._cleanup((fid,), (path,))

    def test_save_as_new_name_keeps_original(self):
        ns_id = self._make_namespace()
        fid = self._new_inmemory_flow("sa_alpha")
        scratch = self._path_of(fid)
        assert str(scratch).startswith(str(storage.unnamed_flows_directory))

        # First catalog save (scratch -> managed): throwaway scratch file is cleaned up.
        r1 = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": fid, "flow_name": "sa_alpha", "namespace_id": ns_id},
        )
        assert r1.status_code == 200, r1.text
        fid2 = r1.json()
        alpha_path = self._path_of(fid2)
        assert alpha_path.exists()
        assert not scratch.exists(), "scratch temp flow should be cleaned up on first catalog save"

        # Save-As under a NEW name: the original managed flow must survive (copy, not move).
        r2 = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": fid2, "flow_name": "sa_beta", "namespace_id": ns_id},
        )
        assert r2.status_code == 200, r2.text
        fid3 = r2.json()
        beta_path = self._path_of(fid3)

        assert alpha_path.exists(), "Save-As under a new name must not delete the original file"
        assert beta_path.exists()

        flows = client.get("/catalog/flows", params={"namespace_id": ns_id}).json()
        by_name = {f["name"]: f for f in flows}
        assert {"sa_alpha", "sa_beta"} <= set(by_name)
        # Save-As is a copy: the new name is a brand-new registration row pointing
        # at its own file — never a repoint of the original's row onto the new path.
        assert by_name["sa_alpha"]["id"] != by_name["sa_beta"]["id"], (
            "Save-As must create a new catalog registration, not reuse the original's id"
        )
        assert by_name["sa_alpha"]["flow_path"] == str(alpha_path)
        assert by_name["sa_beta"]["flow_path"] == str(beta_path)

        self._cleanup((fid2, fid3), (alpha_path, beta_path))

    def test_save_as_over_ghost_reclaims_name(self):
        ns_id = self._make_namespace()
        ghost_path = str(storage.flows_directory / "999999999_ghost.yaml")
        assert not Path(ghost_path).exists()
        client.post(
            "/catalog/flows",
            json={"name": "ghost", "flow_path": ghost_path, "namespace_id": ns_id},
        )

        fid = self._new_inmemory_flow("sa_scratch_ghost")
        resp = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": fid, "flow_name": "ghost", "namespace_id": ns_id},
        )
        assert resp.status_code == 200, resp.text  # ghost reclaimed instead of a dead-end 409
        new_fid = resp.json()
        new_path = self._path_of(new_fid)
        assert new_path.exists()

        flows = client.get("/catalog/flows", params={"namespace_id": ns_id}).json()
        ghosts = [f for f in flows if f["name"] == "ghost"]
        assert len(ghosts) == 1, "the dead ghost row should be replaced, not duplicated"
        # The id may be reused (SQLite recycles rowids); what matters is the
        # surviving row points at the new, existing file — not the dead path.
        assert ghosts[0]["flow_path"] == str(new_path)
        assert ghosts[0]["flow_path"] != ghost_path
        assert ghosts[0]["file_exists"] is True

        self._cleanup((new_fid,), (new_path,))

    def test_name_collision_with_live_file_still_409(self):
        ns_id = self._make_namespace()
        fid_a = self._new_inmemory_flow("sa_dup_a")
        ra = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": fid_a, "flow_name": "sa_dup", "namespace_id": ns_id},
        )
        assert ra.status_code == 200, ra.text
        fid_a2 = ra.json()
        dup_path = self._path_of(fid_a2)
        assert dup_path.exists()

        # A different flow cannot silently take a name whose file is alive.
        fid_b = self._new_inmemory_flow("sa_dup_b")
        rb = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": fid_b, "flow_name": "sa_dup", "namespace_id": ns_id},
        )
        assert rb.status_code == 409

        self._cleanup((fid_a2, fid_b), (dup_path,))


# ==================== Flow interface endpoint (run_flow support) ====================


class TestFlowInterfaceEndpoint:
    def _register(self, path: Path, name: str) -> int:
        import uuid as _uuid

        with get_db_context() as db:
            reg = FlowRegistration(flow_uuid=str(_uuid.uuid4()), name=name, flow_path=str(path), owner_id=1)
            db.add(reg)
            db.commit()
            db.refresh(reg)
            return reg.id

    def _build_subflow_file(self, path: Path) -> None:
        from flowfile_core.flowfile.handler import FlowfileHandler
        from flowfile_core.schemas import input_schema, schemas
        from flowfile_core.schemas.schemas import FlowParameter

        handler = FlowfileHandler()
        handler.register_flow(
            schemas.FlowSettings(
                flow_id=901, name="iface_flow", path=".", execution_mode="Development", execution_location="local"
            )
        )
        graph = handler.get_flow(901)
        graph.flow_settings.parameters = [FlowParameter(name="limit", default_value="5", type="integer")]
        graph.add_node_promise(input_schema.NodePromise(flow_id=901, node_id=1, node_type="flow_input"))
        graph.add_flow_input(input_schema.NodeFlowInput(flow_id=901, node_id=1, input_name="customers"))
        graph.add_node_promise(input_schema.NodePromise(flow_id=901, node_id=2, node_type="flow_output"))
        graph.add_flow_output(
            input_schema.NodeFlowOutput(flow_id=901, node_id=2, output_name="result", depending_on_id=1)
        )
        from flowfile_core.flowfile.flow_graph import add_connection

        add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))
        graph.save_flow(str(path))

    def test_get_flow_interface(self, tmp_path):
        _cleanup_catalog()
        flow_path = tmp_path / "iface_flow.yaml"
        self._build_subflow_file(flow_path)
        reg_id = self._register(flow_path, "iface_flow")

        response = client.get(f"/catalog/flows/{reg_id}/interface")
        assert response.status_code == 200
        body = response.json()
        assert body["registration_id"] == reg_id
        assert body["file_exists"] is True
        assert [p["name"] for p in body["inputs"]] == ["customers"]
        assert [p["name"] for p in body["outputs"]] == ["result"]
        assert body["parameters"][0]["name"] == "limit"
        assert body["parameters"][0]["type"] == "integer"

    def test_get_flow_interface_unknown_registration(self):
        response = client.get("/catalog/flows/99999999/interface")
        assert response.status_code == 404

    def test_get_flow_interface_missing_file_degrades(self, tmp_path):
        _cleanup_catalog()
        reg_id = self._register(tmp_path / "gone.yaml", "gone_flow")
        response = client.get(f"/catalog/flows/{reg_id}/interface")
        assert response.status_code == 200
        body = response.json()
        assert body["file_exists"] is False
        assert body["inputs"] == [] and body["outputs"] == []

    def test_desktop_reads_its_own_flow_outside_the_flow_folders(self, tmp_path):
        _cleanup_catalog()
        flow_path = tmp_path / "iface_flow.yaml"
        self._build_subflow_file(flow_path)
        reg_id = self._register(flow_path, "iface_flow")
        body = client.get(f"/catalog/flows/{reg_id}/interface").json()
        assert [p["name"] for p in body["inputs"]] == ["customers"]

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_server_refuses_a_file_outside_the_flow_folders(self, tmp_path, monkeypatch, mode):
        """A registration stores any path; the interface read must not parse a server file it points at."""
        _cleanup_catalog()
        secret = tmp_path / "server_config.yaml"
        secret.write_text("token: canary-7f3a\n", encoding="utf-8")
        reg_id = self._register(secret, "outside_flow")
        as_server(monkeypatch, mode)
        response = client.get(f"/catalog/flows/{reg_id}/interface")
        assert response.status_code == 422, response.text
        assert response.json()["detail"] == "the flow's file is outside the server's flow folders"
        assert "canary-7f3a" not in response.text

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_server_reads_a_flow_inside_the_flow_folders(self, monkeypatch, mode):
        _cleanup_catalog()
        storage.flows_directory.mkdir(parents=True, exist_ok=True)
        flow_path = storage.flows_directory / f"iface_inside_{os.getpid()}.yaml"
        self._build_subflow_file(flow_path)
        try:
            reg_id = self._register(flow_path, "iface_inside")
            as_server(monkeypatch, mode)
            body = client.get(f"/catalog/flows/{reg_id}/interface").json()
            assert body["file_exists"] is True
            assert [p["name"] for p in body["inputs"]] == ["customers"]
        finally:
            flow_path.unlink(missing_ok=True)


# Flow code tests


class TestFlowCode:
    """``GET /catalog/flows/{id}/code``: a registered flow as text, read from its file, never opened."""

    @staticmethod
    def _make_namespace() -> int:
        cat = client.post("/catalog/namespaces", json={"name": "CodeCat"}).json()
        return client.post("/catalog/namespaces", json={"name": "CodeSchema", "parent_id": cat["id"]}).json()["id"]

    @staticmethod
    def _save_flow(flow_path: Path) -> int:
        """Write a manual-input flow to ``flow_path`` through the editor and close it; returns its flow id."""
        from flowfile_core.schemas import input_schema

        flow_id = flow_file_handler.add_flow(name="code_src", flow_path=str(flow_path), user_id=1)
        flow = flow_file_handler.get_flow(flow_id)
        flow.add_manual_input(
            input_schema.NodeManualInput(
                flow_id=flow_id,
                node_id=1,
                raw_data_format=input_schema.RawData.from_pylist([{"a": 1, "b": "x"}, {"a": 2, "b": "y"}]),
            )
        )
        flow.save_flow(str(flow_path))
        flow_file_handler.delete_flow(flow_id)
        return flow_id

    def _register(self, flow_path: Path) -> int:
        ns_id = self._make_namespace()
        created = client.post(
            "/catalog/flows", json={"name": "code_src", "flow_path": str(flow_path), "namespace_id": ns_id}
        )
        assert created.status_code == 201, created.text
        return created.json()["id"]

    def _saved_registration(self, tmp_path: Path) -> int:
        flow_path = tmp_path / "code_src.yaml"
        self._save_flow(flow_path)
        return self._register(flow_path)

    def test_flowframe_code_by_default(self, tmp_path):
        reg_id = self._saved_registration(tmp_path)
        resp = client.get(f"/catalog/flows/{reg_id}/code")
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["format"] == "flowframe"
        assert body["file_exists"] is True and body["error"] is None
        assert "import flowfile as ff" in body["content"]
        assert "from_raw_data" in body["content"]

    def test_polars_format(self, tmp_path):
        reg_id = self._saved_registration(tmp_path)
        body = client.get(f"/catalog/flows/{reg_id}/code", params={"format": "polars"}).json()
        assert body["format"] == "polars"
        assert "import polars as pl" in body["content"]

    def test_yaml_format_is_the_file(self, tmp_path):
        flow_path = tmp_path / "code_src.yaml"
        self._save_flow(flow_path)
        reg_id = self._register(flow_path)
        body = client.get(f"/catalog/flows/{reg_id}/code", params={"format": "yaml"}).json()
        assert body["content"] == flow_path.read_text(encoding="utf-8")

    def test_notebook_format_is_the_cells_as_a_percent_script(self, tmp_path):
        reg_id = self._saved_registration(tmp_path)
        body = client.get(f"/catalog/flows/{reg_id}/code", params={"format": "notebook"}).json()
        content = body["content"]
        assert content.startswith("# %%\nimport flowfile as ff")
        assert content.count("# %%") >= 2 and "from_raw_data" in content
        assert content.endswith("\n") and "\n\n\n# %%" not in content

    def test_unknown_format_is_rejected(self, tmp_path):
        reg_id = self._saved_registration(tmp_path)
        assert client.get(f"/catalog/flows/{reg_id}/code", params={"format": "rust"}).status_code == 422

    def test_missing_file_is_a_soft_result(self, tmp_path):
        reg_id = self._register(tmp_path / "gone.yaml")
        body = client.get(f"/catalog/flows/{reg_id}/code").json()
        assert body == {
            "registration_id": reg_id,
            "format": "flowframe",
            "content": None,
            "file_exists": False,
            "error": None,
        }

    def test_unknown_registration_is_404(self):
        assert client.get("/catalog/flows/987654321/code").status_code == 404

    def test_leaves_the_open_editor_flow_and_its_logger_alone(self, tmp_path):
        """The file carries the editor's flow id; the read must not share or tear down that flow's logger."""
        from flowfile_core.configs.flow_logger import FlowLogger, get_flow_log_file
        from flowfile_core.flowfile.manage import ephemeral_graph

        flow_path = tmp_path / "code_src.yaml"
        self._save_flow(flow_path)
        reg_id = self._register(flow_path)
        open_id = flow_file_handler.import_flow(flow_path, user_id=1)
        try:
            assert FlowLogger.get_instance(open_id) is not None
            seen: list[int] = []
            original = ephemeral_graph.free_flow_id

            def spy() -> int:
                seen.append(original())
                return seen[-1]

            ephemeral_graph.free_flow_id = spy
            try:
                body = client.get(f"/catalog/flows/{reg_id}/code").json()
            finally:
                ephemeral_graph.free_flow_id = original
            assert "import flowfile as ff" in body["content"]
            assert seen and seen[0] != open_id
            assert flow_file_handler.get_flow(open_id) is not None
            assert FlowLogger.get_instance(open_id) is not None
            assert FlowLogger.get_instance(seen[0]) is None
            assert not get_flow_log_file(seen[0]).exists()
        finally:
            flow_file_handler.delete_flow(open_id)

    @pytest.mark.parametrize("mode", ["docker", "server"])
    @pytest.mark.parametrize("fmt", ["yaml", "notebook", "flowframe", "polars"])
    def test_server_refuses_a_registered_path_outside_the_flow_folders(self, tmp_path, monkeypatch, fmt, mode):
        """A registration stores any path, so the read must not echo a server file it points at."""
        secret = tmp_path / "server_config.json"
        secret.write_text('{"token": "canary-7f3a"}', encoding="utf-8")
        reg_id = self._register(secret)
        as_server(monkeypatch, mode)
        resp = client.get(f"/catalog/flows/{reg_id}/code", params={"format": fmt})
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["content"] is None
        assert body["error"] == "the flow's file is outside the server's flow folders"
        assert "canary-7f3a" not in resp.text

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_server_refuses_a_symlink_out_of_the_flow_folders(self, tmp_path, monkeypatch, mode):
        secret = tmp_path / "server_config.yaml"
        secret.write_text("token: canary-7f3a\n", encoding="utf-8")
        link = storage.flows_directory / f"code_link_{os.getpid()}.yaml"
        link.symlink_to(secret)
        try:
            reg_id = self._register(link)
            as_server(monkeypatch, mode)
            resp = client.get(f"/catalog/flows/{reg_id}/code", params={"format": "yaml"})
            assert resp.json()["content"] is None
            assert "canary-7f3a" not in resp.text
        finally:
            link.unlink()

    @pytest.mark.parametrize("mode", ["docker", "server"])
    def test_server_reads_a_flow_in_the_flows_folder(self, monkeypatch, mode):
        flow_path = storage.flows_directory / f"code_src_{os.getpid()}.yaml"
        self._save_flow(flow_path)
        try:
            reg_id = self._register(flow_path)
            as_server(monkeypatch, mode)
            for fmt in ("yaml", "flowframe"):
                body = client.get(f"/catalog/flows/{reg_id}/code", params={"format": fmt}).json()
                assert body["error"] is None and body["content"], (fmt, body)
            yaml_body = client.get(f"/catalog/flows/{reg_id}/code", params={"format": "yaml"}).json()
            assert yaml_body["content"] == flow_path.read_text(encoding="utf-8")
        finally:
            flow_path.unlink(missing_ok=True)
