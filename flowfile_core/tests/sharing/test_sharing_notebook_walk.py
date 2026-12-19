"""On a shared server a person's notebook cells reach nothing of another person's: a cell that names their table,
schema, registered flow, database connection or cloud storage connection builds or fails exactly as one naming
something that does not exist, and nothing of theirs (a column, a host, a key, a flow file's path or text) is in what
the clean run answers."""

import json

import pytest
from pydantic import SecretStr

from flowfile_core.ai.local_model import code_build
from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context
from flowfile_core.flowfile.database_connection_manager.db_connections import (
    store_cloud_connection,
    store_database_connection,
)
from flowfile_core.schemas import input_schema
from flowfile_core.schemas.cloud_storage_schemas import FullCloudStorageConnection
from tests.semantic.world import build_world, drop_world, reset_process_state

CANARIES = (
    "card_number", "segment", "mailval", "CARDVAL", "walk-canary-host", "FLOWCANARY", "alice_nightly",
    "walk-canary-key", "walk-canary-endpoint",
)  # fmt: skip
ROWS = "rows = ff.from_raw_data({'columns': [{'name': 'a', 'data_type': 'Integer'}], 'data': [[1]]})\n"


def _run(code: str, user_id: int):
    return code_build.interpret_script(f"import flowfile as ff\n{code}", user_id=user_id, flow_id=0, ceiling=0)


def _answer(result) -> str:
    return json.dumps(result.model_dump(), default=str, sort_keys=True)


def _said(result, theirs: str, missing: str) -> tuple:
    """What a person reads of a failed or refused cell, with the name they typed made one word."""
    words = [result.error, *result.refusals, *result.warnings]
    return (result.kind, [w.replace(missing, "<name>").replace(theirs, "<name>") for w in words if w])


@pytest.fixture
def alices(users, resource_factory, tmp_path):
    alice = users["alice"].id
    reset_process_state()
    world = build_world(owner_id=alice)
    flow_file = tmp_path / "alice_nightly_load.yaml"
    flow_file.write_text("FLOWCANARY: true\n")
    flow_id = resource_factory(
        db_models.FlowRegistration,
        name="alice nightly load",
        flow_path=str(flow_file),
        namespace_id=world.crm_id,
        owner_id=alice,
    )
    connection = input_schema.FullDatabaseConnection(
        connection_name="alice_warehouse", database_type="postgresql", host="walk-canary-host", port=1,
        database="nowhere", username="nobody", password="unused", ssl_enabled=False,
    )  # fmt: skip
    cloud = FullCloudStorageConnection(
        connection_name="alice_lake", storage_type="s3", auth_method="access_key", aws_access_key_id="walk-canary-key",
        aws_secret_access_key=SecretStr("walk-canary-secret"), aws_region="us-east-1",
        endpoint_url="http://walk-canary-endpoint:9000",
    )  # fmt: skip
    with get_db_context() as db:
        store_database_connection(db, connection, user_id=alice)
        store_cloud_connection(db, cloud, user_id=alice)
    try:
        yield world, flow_id
    finally:
        drop_world(world)


def _cells(world, flow_id: int) -> dict[str, tuple[str, str, str, str]]:
    """Each case as (a cell naming alice's, the same cell naming nothing, alice's name, the missing name)."""
    crm, gone = f"{world.catalog}.crm", f"{world.catalog}.nothere"
    return {
        "catalog table": (
            f"t = ff.read_catalog_table('customers', namespace_full_name='{crm}')",
            f"t = ff.read_catalog_table('nothere', namespace_full_name='{crm}')",
            "customers",
            "nothere",
        ),
        "catalog sql": (
            "t = ff.read_catalog_sql('SELECT * FROM customers')",
            "t = ff.read_catalog_sql('SELECT * FROM nothere')",
            "customers",
            "nothere",
        ),
        "catalog write": (
            f"{ROWS}ff.write_catalog_table(rows, 'copy', namespace_full_name='{crm}')",
            f"{ROWS}ff.write_catalog_table(rows, 'copy', namespace_full_name='{gone}')",
            crm,
            gone,
        ),
        "database": (
            "t = ff.read_database('alice_warehouse', table_name='orders')",
            "t = ff.read_database('nobody_has_this', table_name='orders')",
            "alice_warehouse",
            "nobody_has_this",
        ),
        "cloud read": (
            "t = ff.read_from_cloud_storage('s3://walk-canary-bucket/a.parquet', connection_name='alice_lake')",
            "t = ff.read_from_cloud_storage('s3://walk-canary-bucket/a.parquet', connection_name='nobody_has_this')",
            "alice_lake",
            "nobody_has_this",
        ),
        "flow by id": (
            f"ref = ff.flow_ref(registration_id={flow_id})\nrun = ff.RunFlow(ref)",
            "ref = ff.flow_ref(registration_id=987654321)\nrun = ff.RunFlow(ref)",
            str(flow_id),
            "987654321",
        ),
        "flow by name": (
            f"ref = ff.flow_ref(name='alice nightly load', namespace='{crm}')\nrun = ff.RunFlow(ref)",
            f"ref = ff.flow_ref(name='nothere', namespace='{crm}')\nrun = ff.RunFlow(ref)",
            "alice nightly load",
            "nothere",
        ),
    }


@pytest.mark.parametrize(
    "case",
    ["catalog table", "catalog sql", "catalog write", "database", "cloud read", "flow by id", "flow by name"],
)
def test_a_cell_naming_another_persons_reads_like_one_naming_nothing(users, alices, case):
    world, flow_id = alices
    theirs_code, missing_code, theirs_name, missing_name = _cells(world, flow_id)[case]

    theirs, missing = _run(theirs_code, users["bob"].id), _run(missing_code, users["bob"].id)

    assert _said(theirs, theirs_name, missing_name) == _said(missing, theirs_name, missing_name)
    answered = _answer(theirs)
    assert [canary for canary in CANARIES if canary in answered] == []
