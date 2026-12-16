"""Shared set-up for the assistant's tests: the AI routes on, the notebook's runner installed, the agent's stores
cleared after each test, a client signed in as user 1 and throwaway users. The fake providers are in
``tests.ai.fake_providers``."""

import uuid

import pytest

from flowfile_core.ai import diff as diff_module
from flowfile_core.ai import record, sessions
from flowfile_core.configs.settings import FEATURE_FLAG_AI
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import User
from flowfile_core.notebook.runner import install_notebook_runner


@pytest.fixture(autouse=True)
def _assistant_setup():
    install_notebook_runner()
    original = FEATURE_FLAG_AI.value
    FEATURE_FLAG_AI.set(True)
    try:
        yield
    finally:
        FEATURE_FLAG_AI.set(original)
        sessions.clear_for_tests()
        diff_module.clear_for_tests()


@pytest.fixture
def client(admin_client):
    """The core conftest's ``admin_client``: user 1, ``local_user``."""
    return admin_client


@pytest.fixture
def new_user():
    """Makes users for the test; each, with what the assistant keeps for it, goes after the test."""
    made: list[int] = []

    def make(db) -> int:
        name = f"assistant_{uuid.uuid4().hex[:10]}"
        user = User(username=name, email=f"{name}@example.com", hashed_password="x", must_change_password=False)
        db.add(user)
        db.flush()
        made.append(user.id)
        return user.id

    yield make
    with get_db_context() as db:
        for user_id in made:
            record.delete_for_user(db, user_id)
            db.query(User).filter_by(id=user_id).delete()
        db.commit()
