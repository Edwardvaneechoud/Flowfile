"""On a shared server the frame's catalog lookups read as the person they are made for: another person's private
catalog, schema, table and flow are answered like ones that do not exist, a table shared with them is listed with the
schema and catalog above it, and an administrator reads everything."""

from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context
from flowfile_frame import _metadata
from tests.semantic.world import build_world, drop_world, reset_process_state


def _names(rows) -> set[str]:
    return {row.name for row in rows}


def test_the_frames_catalog_lookups_keep_another_persons_catalog_from_a_person(
    users, resource_factory, group_factory, grant_factory
):
    alice, bob, admin = users["alice"].id, users["bob"].id, users["admin"].id
    reset_process_state()
    world = build_world(owner_id=alice)
    try:
        flow_id = resource_factory(
            db_models.FlowRegistration,
            name="alice nightly load",
            flow_path="/tmp/alice_nightly_load.yaml",
            namespace_id=world.crm_id,
            owner_id=alice,
        )
        crm = f"{world.catalog}.crm"

        assert world.catalog in _names(_metadata.local_namespaces(None, user_id=alice))
        assert world.catalog in _names(_metadata.local_namespaces(None, user_id=admin))
        assert _names(_metadata.local_tables(world.crm_id, user_id=alice)) == {"customers"}

        assert world.catalog not in _names(_metadata.local_namespaces(None, user_id=bob))
        assert _metadata.local_namespaces(world.catalog_id, user_id=bob) == []
        assert _metadata.local_namespace(world.catalog_id, user_id=bob) is None
        assert _metadata.local_namespace(world.crm_id, user_id=bob) is None
        assert _metadata.local_namespace_by_name(world.catalog, None, user_id=bob) is None
        assert _metadata.local_namespace_by_name("crm", world.catalog_id, user_id=bob) is None
        assert _metadata.local_namespace_full_name(world.crm_id, user_id=bob) is None
        assert _metadata.local_namespace_id_by_full_name(crm, user_id=bob) is None
        assert _metadata.local_tables(world.crm_id, user_id=bob) == []
        assert _metadata.local_tables(world.sales_id, user_id=bob) == []
        assert _metadata.local_flow_registrations(world.crm_id, user_id=bob) == []
        assert _metadata.local_flow_registrations(registration_id=flow_id, user_id=bob) == []
        assert _metadata.local_flow_registrations(name="alice nightly load", user_id=bob) == []

        # an id that names no user reads nothing of it either
        assert _metadata.local_namespace(world.catalog_id, user_id=10**9) is None
        assert _metadata.local_tables(world.crm_id, user_id=10**9) == []

        team = group_factory("frame-lookup-team", admin, {alice: "owner", bob: "member"})
        grant_factory("catalog_table", world.customers_id, team, granted_by=alice)

        assert _names(_metadata.local_tables(world.crm_id, user_id=bob)) == {"customers"}
        assert _metadata.local_namespace_id_by_full_name(crm, user_id=bob) == world.crm_id
        assert _metadata.local_namespace_full_name(world.crm_id, user_id=bob) == crm
        assert _metadata.local_namespace_by_name(world.catalog, None, user_id=bob).id == world.catalog_id
        assert _names(_metadata.local_namespaces(world.catalog_id, user_id=bob)) == {"crm"}
        assert _metadata.local_tables(world.sales_id, user_id=bob) == []
        assert _metadata.local_namespace(world.sales_id, user_id=bob) is None
        assert _metadata.local_flow_registrations(world.crm_id, user_id=bob) == []

        grant_factory("flow", flow_id, team, granted_by=alice)

        assert [r.name for r in _metadata.local_flow_registrations(world.crm_id, user_id=bob)] == ["alice nightly load"]
    finally:
        drop_world(world)


def test_a_folder_on_a_server_is_one_only_where_the_person_may_read(users, tmp_path):
    from flowfile_core.fileExplorer import workspace

    bob = users["bob"].id
    own = workspace.workspace_of(bob) / "data"
    own.mkdir(parents=True, exist_ok=True)

    assert _metadata.local_is_directory(str(own), user_id=bob) is True
    assert _metadata.local_is_directory("/etc", user_id=bob) is False
    assert _metadata.local_is_directory(str(workspace.workspace_of(users["alice"].id)), user_id=bob) is False


def test_a_persons_kernels_and_flow_interfaces_are_not_anothers(users, resource_factory):
    from flowfile_core.flowfile.subflow import resolve_subflow_path
    from flowfile_core.schemas.input_schema import SubflowReference
    from shared.storage_config import storage

    alice, bob = users["alice"].id, users["bob"].id
    kernel_id = "alice-lookup-kernel"
    storage.flows_directory.mkdir(parents=True, exist_ok=True)
    flow_file = storage.flows_directory / "alice_private_flow.yaml"
    flow_file.write_text("FLOWCANARY: true\n")
    with get_db_context() as db:
        db.add(db_models.Kernel(id=kernel_id, name="alice's kernel", user_id=alice))
        db.commit()
    try:
        flow_id = resource_factory(
            db_models.FlowRegistration, name="alice private", flow_path=str(flow_file), owner_id=alice
        )
        missing_id = flow_id + 10**6

        assert kernel_id in [k.id for k in _metadata.local_kernels(user_id=alice)]
        assert kernel_id not in [k.id for k in _metadata.local_kernels(user_id=bob)]

        assert resolve_subflow_path(SubflowReference(registration_id=flow_id), alice).path == flow_file.resolve()
        theirs = _metadata.local_flow_interface(flow_id, None, None, None, user_id=bob)
        missing = _metadata.local_flow_interface(missing_id, None, None, None, user_id=bob)
        assert isinstance(theirs, dict) and isinstance(missing, dict)
        assert theirs["error"].replace(str(flow_id), "<id>") == missing["error"].replace(str(missing_id), "<id>")
        assert "alice_private_flow" not in theirs["error"] and "FLOWCANARY" not in theirs["error"]
    finally:
        with get_db_context() as db:
            db.query(db_models.Kernel).filter(db_models.Kernel.id == kernel_id).delete()
            db.commit()
        flow_file.unlink(missing_ok=True)
