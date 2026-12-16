"""On a shared server the frame's catalog lookups read as the person they are made for: another person's private
catalog, schema, table and flow are answered like ones that do not exist, a table shared with them is listed with the
schema and catalog above it, and an administrator reads everything."""

from flowfile_core.database import models as db_models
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
