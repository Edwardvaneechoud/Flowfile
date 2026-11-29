"""Fixtures for Delta Sharing: Delta tables in the local catalog, a share, a consumer and its profile."""

from __future__ import annotations

from functools import partial

import pytest
from fastapi.testclient import TestClient

from flowfile_core import main
from tests.delta_sharing.helpers import Catalog, clear_delta_sharing, make_share
from tests.flowfile_core_test_utils import local_user_token


@pytest.fixture(scope="module")
def designer() -> TestClient:
    """The designer's client, signed in as the desktop's local user."""
    client = TestClient(main.app)
    client.headers["Authorization"] = f"Bearer {local_user_token()}"
    return client


@pytest.fixture(scope="module")
def anonymous() -> TestClient:
    return TestClient(main.app)


@pytest.fixture
def catalog():
    cat = Catalog()
    yield cat
    cat.cleanup()


@pytest.fixture
def cleanup_sharing():
    yield
    clear_delta_sharing("ds-test-%")


@pytest.fixture
def share_tables(designer, cleanup_sharing):
    """``share_tables(*table_ids, name=...)``: a share of those tables, a consumer granted it and its profile."""
    return partial(make_share, designer, endpoint="http://testserver")
