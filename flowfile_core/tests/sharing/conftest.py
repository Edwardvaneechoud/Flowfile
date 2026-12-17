"""Fixtures for multi-user (docker-mode) sharing tests.

In-process, no Docker: every sharing gate reads FLOWFILE_MODE from os.environ per
call, so monkeypatch.setenv flips the mode for just these tests. Module-level
TestClients elsewhere in the suite mint electron tokens at import time — never
flip the mode process-wide.
"""

from types import SimpleNamespace

import pytest
from cryptography.fernet import Fernet
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.ai import record
from flowfile_core.auth.password import pwd_context
from flowfile_core.configs.settings import FEATURE_FLAG_AI
from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context

TEST_PASSWORD = "sharing-test-password-123"
USERNAMES = {
    "admin": "share_admin",
    "alice": "share_alice",
    "bob": "share_bob",
    "carol": "share_carol",
}


@pytest.fixture(autouse=True)
def multi_user_mode(monkeypatch, tmp_path):
    """Docker mode + the env docker mode requires (JWT secret, valid Fernet master key)."""
    monkeypatch.setenv("FLOWFILE_MODE", "docker")
    monkeypatch.setenv("JWT_SECRET_KEY", "sharing-test-secret-key")
    monkeypatch.setenv("FLOWFILE_MASTER_KEY", Fernet.generate_key().decode())
    # Docker mode resolves user-data paths under /data/user (a mounted volume in
    # real deployments); point them at a writable temp dir so on-disk writes
    # (e.g. notebook content files) succeed and stay isolated per test.
    from shared.storage_config import storage

    monkeypatch.setenv("FLOWFILE_USER_DATA_DIR", str(tmp_path))
    monkeypatch.setattr(storage, "_user_data_dir", tmp_path)


@pytest.fixture
def ai_enabled():
    """The AI routes on for the test (``FEATURE_FLAG_AI``), set back after."""
    original = FEATURE_FLAG_AI.value
    FEATURE_FLAG_AI.set(True)
    yield
    FEATURE_FLAG_AI.set(original)


@pytest.fixture(scope="session")
def shared_password_hash() -> str:
    """One real bcrypt hash of TEST_PASSWORD at the minimum cost, shared by every test user.

    The default cost (12) spent ~0.2 s per hash and per login, ~1.3 s of setup for each of the
    suite's tests; logins still run a genuine bcrypt verify against this hash.
    """
    return pwd_context.handler("bcrypt").using(rounds=4).hash(TEST_PASSWORD)


@pytest.fixture
def users(shared_password_hash):
    """One admin + three regular users; teardown removes them and ALL sharing rows."""
    created_ids = []
    out = {}
    with get_db_context() as db:
        for key, username in USERNAMES.items():
            existing = db.query(db_models.User).filter(db_models.User.username == username).first()
            if existing:
                db.delete(existing)
                db.commit()
            user = db_models.User(
                username=username,
                email=f"{username}@flowfile.app",
                full_name=username,
                hashed_password=shared_password_hash,
                disabled=False,
                is_admin=(key == "admin"),
                must_change_password=False,
            )
            db.add(user)
            db.commit()
            db.refresh(user)
            created_ids.append(user.id)
            out[key] = SimpleNamespace(id=user.id, username=username, is_admin=(key == "admin"))
    yield out
    with get_db_context() as db:
        # SQLite reuses user ids, so an AI record left behind would be the next test's user's
        for uid in created_ids:
            record.delete_for_user(db, uid)
        db.query(db_models.ResourceGrant).delete()
        db.query(db_models.UserGroupMembership).delete()
        db.query(db_models.UserGroup).delete()
        for model in (
            db_models.DatabaseConnection,
            db_models.CloudStorageConnection,
            db_models.KafkaConnection,
            db_models.GoogleAnalyticsConnection,
            db_models.Secret,
            db_models.FlowFavorite,
            db_models.FlowFollow,
            db_models.TableFavorite,
        ):
            db.query(model).filter(model.user_id.in_(created_ids)).delete(synchronize_session=False)
        for uid in created_ids:
            user = db.get(db_models.User, uid)
            if user is not None:
                db.delete(user)
        db.commit()


@pytest.fixture
def group_factory():
    """Create a group with members via ORM: group_factory(name, created_by, {user_id: role})."""

    def _create(name: str, created_by: int, members: dict[int, str]) -> int:
        with get_db_context() as db:
            group = db_models.UserGroup(name=name, created_by=created_by)
            db.add(group)
            db.commit()
            db.refresh(group)
            for user_id, role in members.items():
                db.add(db_models.UserGroupMembership(group_id=group.id, user_id=user_id, role=role))
            db.commit()
            return group.id

    return _create


@pytest.fixture
def grant_factory():
    def _grant(resource_type: str, resource_id: int, group_id: int, permission: str = "use", granted_by: int = 1):
        with get_db_context() as db:
            db.add(
                db_models.ResourceGrant(
                    resource_type=resource_type,
                    resource_id=resource_id,
                    group_id=group_id,
                    permission=permission,
                    granted_by=granted_by,
                )
            )
            db.commit()

    return _grant


@pytest.fixture
def resource_factory():
    """Create arbitrary ORM rows and delete them (reverse order) on teardown."""
    created: list[tuple[type, int]] = []

    def _create(model, **kwargs) -> int:
        with get_db_context() as db:
            row = model(**kwargs)
            db.add(row)
            db.commit()
            db.refresh(row)
            created.append((model, row.id))
            return row.id

    yield _create
    with get_db_context() as db:
        for model, row_id in reversed(created):
            obj = db.get(model, row_id)
            if obj is not None:
                db.delete(obj)
        db.commit()


@pytest.fixture
def client_for(users):
    """Authenticated TestClient for a user key from the `users` fixture ('admin', 'alice', ...)."""
    clients = []

    def _client(key: str) -> TestClient:
        client = TestClient(main.app)
        response = client.post("/auth/token", data={"username": USERNAMES[key], "password": TEST_PASSWORD})
        assert response.status_code == 200, response.text
        client.headers["Authorization"] = f"Bearer {response.json()['access_token']}"
        clients.append(client)
        return client

    yield _client
    for client in clients:
        client.close()
