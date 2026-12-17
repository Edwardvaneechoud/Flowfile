"""On a shared server a kernel's metadata lookup (``POST /notebook/session/lookup``) answers nothing, so the
install-wide answers behind it, such as every installed custom node's source, never reach a person there. Kernel
sessions run only in the desktop app (``notebook.gate``); this pins the refusal without Docker."""

import uuid

import pytest
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.auth.jwt import create_kernel_token
from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context
from flowfile_core.notebook import gate


@pytest.fixture
def bobs_kernel(users):
    """A started kernel row of bob's, and the headers it signs its calls to core with."""
    kernel_id = f"kernel-lookup-{uuid.uuid4().hex[:8]}"
    with get_db_context() as db:
        db.add(db_models.Kernel(id=kernel_id, name="k", user_id=users["bob"].id, token_id="t1"))
        db.commit()
    token = create_kernel_token(users["bob"].id, kernel_id, "t1")
    yield {"X-Internal-Token": token, "X-Kernel-Id": kernel_id}
    with get_db_context() as db:
        db.query(db_models.Kernel).filter(db_models.Kernel.id == kernel_id).delete()
        db.commit()


@pytest.mark.parametrize("kind", ["custom_node_sources", "custom_node_hashes", "catalog_table"])
def test_a_kernels_lookup_is_refused_on_a_shared_server(bobs_kernel, kind):
    response = TestClient(main.app).post(
        "/notebook/session/lookup", headers=bobs_kernel, json={"flow_id": 1, "kind": kind, "args": {}}
    )

    assert response.status_code == 403, response.text
    assert response.json() == {"detail": gate.DISABLED_DETAIL}
