import inspect
import logging
import os
import platform
import signal
import subprocess
import sys
import tempfile
import time
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

# Patch bcrypt for passlib 1.7.4 / bcrypt 5.0.0+ compatibility
import bcrypt
_original_hashpw = bcrypt.hashpw
def _patched_hashpw(password, salt):
    if isinstance(password, bytes) and len(password) > 72:
        password = password[:72]
    return _original_hashpw(password, salt)
bcrypt.hashpw = _patched_hashpw

import pytest
import requests

os.environ['TESTING'] = 'True'
# TestClient lifespans open constantly in the suite; never let the kernel
# warm-up thread touch Docker (container reclaim / image GC) from tests.
os.environ.setdefault('FLOWFILE_KERNEL_WARMUP', '0')

# Keep jwt_secret / master_key / internal_token out of the developer's real
# ~/.config/flowfile store. Stable across sessions and outside storage.temp_directory,
# which the 24h sweep in shared.storage_config.cleanup_directories would eat.
# Skipped when a worker is already running: it resolved its own store at its
# import, and a split store breaks every worker-offloaded $ffsec$ decrypt.
from tests.secure_storage_isolation import (  # noqa: E402
    resolve_test_secure_storage_path,
    worker_is_listening,
)

DEFAULT_WORKER_PORT = 63579


def _free_port() -> int:
    import socket

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def _claim_worker_port() -> str | None:
    """Move the session off a taken default worker port; returns a note for the report header.

    Reuse needs FLOWFILE_TEST_REUSE_WORKER=1; an explicit FLOWFILE_WORKER_PORT is used as is.
    """
    if os.environ.get("FLOWFILE_WORKER_PORT") or os.environ.get("FLOWFILE_TEST_REUSE_WORKER") == "1":
        return None
    if not worker_is_listening(port=DEFAULT_WORKER_PORT):
        return None
    port = _free_port()
    os.environ["FLOWFILE_WORKER_PORT"] = str(port)
    return (
        f"port {DEFAULT_WORKER_PORT} is taken, this session's worker uses {port} "
        "(set FLOWFILE_TEST_REUSE_WORKER=1 to reuse the running one)"
    )


_worker_port_note = _claim_worker_port()

_explicit_secure_store = bool(os.environ.get('FLOWFILE_SECURE_STORAGE_PATH'))
_test_secure_store = resolve_test_secure_storage_path(worker_is_listening(), os.environ)
if _test_secure_store is not None:
    os.environ['FLOWFILE_SECURE_STORAGE_PATH'] = _test_secure_store

# Pin before core imports / worker spawn so every process derives the same shared paths.
if 'FLOWFILE_SHARED_DIR' not in os.environ:
    os.environ['FLOWFILE_SHARED_DIR'] = str(Path(tempfile.mkdtemp(prefix='flowfile_test_shared_')).resolve())

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..'))
import socket

from test_utils.environ_thread_guard import (  # noqa: F401
    allow_off_thread_environ_writes,
    fail_on_off_main_thread_environ_writes,
    hold_gitpython_env,
)
from test_utils.mssql import fixtures as mssql_fixtures
from test_utils.mysql import fixtures as mysql_fixtures
from test_utils.postgres import fixtures as pg_fixtures
from tests.core_log_sink import CoreLogSink, session_claims_core_port
from tests.flowfile_core_test_utils import is_docker_available
from tests.kernel_fixtures import managed_kernel

if os.environ.get("FLOWFILE_MODE") == "electron":
    from flowfile_core.auth.jwt import get_internal_token

    # Cache it on the main thread before collection; a test module entering a TestClient at import would write it off it.
    get_internal_token()

try:
    import connectorx  # noqa: F401  # its import sets os.environ; do it here, not on a db-read thread
except ImportError:
    pass

if sys.platform == "win32":
    hold_gitpython_env()

_NOT_ISOLATED_MSG = (
    'Secure store NOT isolated: a flowfile_worker is already running, so tests use the real '
    '~/.config/flowfile store (core and that worker must share a master key, or every '
    'worker-offloaded $ffsec$ decrypt fails). Stop the worker, or export '
    'FLOWFILE_SECURE_STORAGE_PATH for both, to keep test secrets out of it.'
)


def _secure_store_is_isolated() -> bool:
    return _test_secure_store is not None or _explicit_secure_store


def pytest_report_header(config):
    """Surface which secure store and worker port the suite is using — both are silent otherwise."""
    lines = [f"worker: {_worker_port_note}"] if _worker_port_note else []
    if not _secure_store_is_isolated():
        return [*lines, f'secure store: {_NOT_ISOLATED_MSG}']
    return [*lines, f"secure store: isolated at {os.environ.get('FLOWFILE_SECURE_STORAGE_PATH')}"]


def pytest_configure(config):
    # The header is suppressed under -q; a config-time warning still shows.
    if not _secure_store_is_isolated():
        config.issue_config_time_warning(pytest.PytestConfigWarning(_NOT_ISOLATED_MSG), stacklevel=2)


_core_port_claimed_by_tests = False


# trylast: pytest's own -m/-k deselection runs after a plain conftest hook, so
# without this the claim still sees items the session will never run.
@pytest.hookimpl(trylast=True)
def pytest_collection_modifyitems(config, items):
    global _core_port_claimed_by_tests
    _core_port_claimed_by_tests = session_claims_core_port(items)


def is_port_in_use(port, host='localhost'):
    """Check if a port is in use on the specified host."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        try:
            s.connect((host, port))
            return True
        except ConnectionRefusedError:
            return False


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)

logger = logging.getLogger("flowfile_fixture")

# Configuration constants
WORKER_HOST = os.environ.get(
    "FLOWFILE_WORKER_HOST", "0.0.0.0" if platform.system() != "Windows" else "127.0.0.1"
)
WORKER_PORT = int(os.environ.get("FLOWFILE_WORKER_PORT", DEFAULT_WORKER_PORT))
WORKER_URL = f"http://{WORKER_HOST}:{WORKER_PORT}/docs"
STARTUP_TIMEOUT = int(os.environ.get("FLOWFILE_STARTUP_TIMEOUT", 30))  # seconds
STARTUP_CHECK_INTERVAL = 2  # seconds
SHUTDOWN_TIMEOUT = int(os.environ.get("FLOWFILE_SHUTDOWN_TIMEOUT", 15))  # seconds


@pytest.fixture(autouse=True)
def exchange_store_file_in_tmp(tmp_path, monkeypatch):
    """A store saved on the developer's machine never reaches a test: each test starts with no saved exchange store."""
    from flowfile_core.configs import exchange_config

    monkeypatch.setattr(exchange_config, "_settings_file", lambda: tmp_path / "exchange_store.yaml")


@pytest.fixture(scope="session", autouse=True)
def setup_test_db():
    """Setup the test database and clean up after tests"""
    from flowfile_core.database.connection import engine, get_database_url
    from flowfile_core.database.init_db import init_db
    from flowfile_core.database.models import Base

    init_db()

    yield

    if os.environ.get("TESTING") == "True" and "sqlite" in get_database_url():
        logger.info(f"Trying to cleanup: {get_database_url()}")
        try:
            from sqlalchemy import text

            Base.metadata.drop_all(bind=engine)
            # drop_all leaves alembic_version; without dropping it a failed unlink (WinError 32) strands a stamped but table-less DB.
            with engine.begin() as conn:
                conn.execute(text("DROP TABLE IF EXISTS alembic_version"))
            engine.dispose()

            db_path = get_database_url().replace("sqlite:///", "")
            if db_path != ":memory:" and os.path.exists(db_path):
                os.remove(db_path)
                for suffix in ("-wal", "-shm"):
                    if os.path.exists(db_path + suffix):
                        os.remove(db_path + suffix)
                logger.info("Removed test database file")
        except Exception as e:
            logger.error(f"Error during cleanup: {e}")


@pytest.fixture(scope="session", autouse=True)
def flows_tmp_folder():
    """The git-ignored folder tests save flows in; it exists whichever test of the session runs first."""
    (Path(__file__).parent / "support_files" / "flows" / "tmp").mkdir(parents=True, exist_ok=True)


@pytest.fixture(autouse=True)
def reset_auth_user_cache():
    """Fixtures recreate users with new ids; don't let cached auth rows leak across tests."""
    from flowfile_core.auth.jwt import invalidate_user_cache

    invalidate_user_cache()
    yield
    invalidate_user_cache()


@pytest.fixture(autouse=True)
def restore_seeded_catalog_namespaces():
    """Restore the seeded 'General' catalog if a previous module wiped it.

    Several catalog test modules clean up with an unconditional
    ``db.query(CatalogNamespace).delete()``, which also removes the session-scoped
    seed that ``init_db()`` created. Auto-registration silently no-ops without it
    (``CatalogService.auto_register_flow`` returns None when 'General' is missing),
    so any later module that creates flows fails in ways that depend on collection
    order. Both seed helpers are idempotent get-or-creates; the guard query keeps
    the steady-state cost at one SELECT per test.
    """
    from flowfile_core.database.connection import get_db_context
    from flowfile_core.database.init_db import (
        create_default_catalog_namespace,
        create_default_local_user,
    )
    from flowfile_core.database.models import CatalogNamespace

    with get_db_context() as db:
        seed_missing = (
            db.query(CatalogNamespace).filter_by(name="General", parent_id=None).first() is None
        )
        if seed_missing:
            create_default_local_user(db)
            create_default_catalog_namespace(db)
    yield


def is_worker_running() -> bool:
    """Check if the flowfile worker service is already running."""
    try:
        response = requests.get(WORKER_URL, timeout=5)
        return response.ok
    except requests.exceptions.RequestException:
        return False


def start_worker() -> tuple[subprocess.Popen, bool]:
    """
    Start the flowfile worker process.

    Returns:
        Tuple containing the process object and a success flag
    """
    logger.info("Starting flowfile_worker process on port %s...", WORKER_PORT)
    # The worker runs on this host and reads the suite's local files, so it declares the file scheme.
    env = {**os.environ, "FLOWFILE_WORKER_LOCAL_FILES": "1"}

    if platform.system() == "Windows":
        # Use shell=True on Windows
        proc = subprocess.Popen(
            f"poetry run flowfile_worker --port {WORKER_PORT}",
            shell=True,
            stdout=sys.stdout,
            stderr=sys.stderr,
            universal_newlines=True,
            env=env,
            # On Windows, CREATE_NEW_PROCESS_GROUP flag allows sending Ctrl+C to child process
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if hasattr(subprocess, 'CREATE_NEW_PROCESS_GROUP') else 0
        )
    else:
        # Use shell=False on Unix-like systems and provide the full args list
        # This is safer and allows for proper process group handling
        proc = subprocess.Popen(
            ["poetry", "run", "flowfile_worker", "--port", str(WORKER_PORT)],
            shell=False,
            stdout=sys.stdout,
            stderr=sys.stderr,
            universal_newlines=True,
            env=env,
            # On Unix, start in a new process group for clean signal handling
            preexec_fn=os.setsid if hasattr(os, 'setsid') else None
        )

    retcode = proc.poll()
    if retcode is not None:
        logger.error(f"Process failed to start with return code {retcode}")
        return proc, False

    start_time = time.time()
    max_retries = STARTUP_TIMEOUT // STARTUP_CHECK_INTERVAL

    for i in range(max_retries):
        if proc.poll() is not None:
            logger.error(f"Process terminated unexpectedly with code {proc.poll()}")
            return proc, False

        try:
            response = requests.get(WORKER_URL, timeout=5)
            if response.ok:
                elapsed = time.time() - start_time
                logger.info(f"flowfile_worker started successfully in {elapsed:.2f} seconds")
                return proc, True
        except requests.exceptions.RequestException:
            pass

        elapsed = time.time() - start_time
        logger.info(f"Waiting for flowfile_worker to start... ({elapsed:.1f}s / {STARTUP_TIMEOUT}s)")
        time.sleep(STARTUP_CHECK_INTERVAL)

    logger.error(f"flowfile_worker failed to start within {STARTUP_TIMEOUT} seconds")
    return proc, False


def stop_worker(proc: subprocess.Popen) -> None:
    """
    Stop the flowfile worker process gracefully.

    Args:
        proc: The process object to terminate
    """
    logger.info("Stopping flowfile_worker process...")

    if proc is None or proc.poll() is not None:
        logger.info("Process is already terminated")
        return

    try:
        if platform.system() == "Windows":
            # On Windows, send Ctrl+C
            proc.send_signal(signal.CTRL_C_EVENT if hasattr(signal, 'CTRL_C_EVENT') else signal.SIGTERM)
        else:
            # On Unix, terminate the entire process group
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM) if hasattr(os, 'killpg') else proc.terminate()

        try:
            proc.wait(timeout=SHUTDOWN_TIMEOUT)
            logger.info("Process terminated gracefully")
        except subprocess.TimeoutExpired:
            logger.warning(f"Process did not terminate within {SHUTDOWN_TIMEOUT} seconds, forcing termination")
            if platform.system() != "Windows":
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL) if hasattr(os, 'killpg') else proc.kill()
            else:
                proc.kill()
            proc.wait(timeout=5)
            logger.info("Process forcefully terminated")
    except (ProcessLookupError, OSError) as e:
        logger.warning(f"Error while terminating process: {e}")


@contextmanager
def managed_worker() -> Generator[None, None, None]:
    """
    Context manager for flowfile worker process management.
    Ensures proper cleanup even when tests fail.

    A worker on ``WORKER_PORT`` is reused only with FLOWFILE_TEST_REUSE_WORKER=1 or an explicit FLOWFILE_WORKER_PORT.

    A failure here aborts the session instead of skipping. This runs inside a
    session-scoped autouse fixture, so a ``pytest.skip`` would skip every test in
    the suite and still exit 0 — which is how a broken worker probe turned a whole
    Windows CI run green while running nothing. ``SKIP_WORKER_TESTS=1`` remains the
    explicit way to run without a worker.
    """
    proc = None
    try:
        if is_worker_running():
            logger.info("flowfile_worker is already running on port %s, using existing instance", WORKER_PORT)
            yield
        else:
            proc, success = start_worker()
            if not success:
                error_msg = (
                    f"Failed to start flowfile_worker at {WORKER_HOST}:{WORKER_PORT}. "
                    "Set SKIP_WORKER_TESTS=1 to run the suite without one."
                )
                logger.error(error_msg)
                if proc and proc.poll() is None:
                    stop_worker(proc)
                pytest.exit(error_msg, returncode=1)
            yield
    finally:
        if proc is not None and proc.poll() is None:
            stop_worker(proc)


@pytest.fixture(scope="session", autouse=True)
def embedded_worker_jobs_in_process():
    """The test process is a library host: the worker embedded in it runs its jobs here.

    The registry's ``local`` factory sets this when it makes the embedded worker; the backends tests make under
    other ids, subclasses of ``EmbeddedWorkerBackend`` with factories of their own, rely on this instead.
    """
    from flowfile_worker import spawner

    spawner.in_process = True
    yield
    spawner.in_process = False


@pytest.fixture(scope="session", autouse=True)
def core_log_sink():
    """Serve ``/raw_logs`` on the core port so worker log shipping stays fast.

    Worker children POST every node log line to core; here core is in-process
    behind TestClient, so nothing listens and each POST eats the handler's 2s
    connect timeout on Windows (~7 lines x 2s per worker-backed test). The sink
    keeps the real delivery path running at loopback speed.

    Never starts when the port is already bound (a real core wins), when the
    session collected a test that binds the port itself, or when
    FLOWFILE_TEST_LOG_SINK=0.
    """
    disabled = os.environ.get("FLOWFILE_TEST_LOG_SINK", "1").lower() in ("0", "false", "no", "off")
    if disabled or os.environ.get("SKIP_WORKER_TESTS") == "1" or _core_port_claimed_by_tests:
        yield None
        return

    sink = CoreLogSink()
    if not sink.start():
        logger.info("Core port %s already in use, not starting the log sink", sink.port)
        yield None
        return

    logger.info("Serving worker log shipping at http://%s:%s/raw_logs", sink.host, sink.port)
    try:
        yield sink
    finally:
        sink.stop()


@pytest.fixture(scope="session", autouse=True)
def flowfile_worker(request, core_log_sink):
    """
    Pytest fixture that ensures flowfile_worker is running for the test session.
    Uses the managed_worker context manager for proper resource management.

    Can be skipped by setting SKIP_WORKER_TESTS=1 environment variable.
    """
    if os.environ.get("SKIP_WORKER_TESTS") == "1":
        yield
        return
    with managed_worker():
        yield


@pytest.fixture(scope="session", autouse=True)
def postgres_db():
    """
    Pytest fixture that ensures PostgreSQL container is running for the test session.
    Automatically starts and stops a PostgreSQL container with sample data.
    """
    if is_port_in_use(5433) or pg_fixtures.can_connect_to_db():
        print("PostgreSQL is already running on port 5433, skipping container creation")
        yield
        return

    elif not is_docker_available():
        print("Docker is not available, skipping PostgreSQL container creation")
        yield
        return

    with pg_fixtures.managed_postgres() as db_info:
        if not db_info:
            pytest.fail("PostgreSQL container could not be started")
        yield db_info


@pytest.fixture(scope="session", autouse=True)
def mysql_db():
    """
    Pytest fixture that ensures MySQL container is running for the test session.
    Automatically starts and stops a MySQL container with sample data.
    """
    if is_port_in_use(3307) or mysql_fixtures.can_connect_to_db():
        print("MySQL is already running on port 3307, skipping container creation")
        yield
        return

    elif not is_docker_available():
        print("Docker is not available, skipping MySQL container creation")
        yield
        return

    with mysql_fixtures.managed_mysql() as db_info:
        if not db_info:
            print("MySQL container could not be started, MySQL tests will be skipped")
            yield
            return
        yield db_info


@pytest.fixture(scope="session", autouse=True)
def mssql_db():
    """
    Pytest fixture that ensures SQL Server container is running for the test session.
    Automatically starts and stops a SQL Server container with sample data.
    """
    if is_port_in_use(1434) or mssql_fixtures.can_connect_to_db():
        print("SQL Server is already running on port 1434, skipping container creation")
        yield
        return

    elif not is_docker_available():
        print("Docker is not available, skipping SQL Server container creation")
        yield
        return

    with mssql_fixtures.managed_mssql() as db_info:
        if not db_info:
            print("SQL Server container could not be started, SQL Server tests will be skipped")
            yield
            return
        yield db_info


@pytest.fixture(scope="session")
def kernel_manager():
    """
    Pytest fixture that builds the flowfile-kernel Docker image, creates a
    KernelManager, starts a test kernel, and tears everything down afterwards.

    Yields a (KernelManager, kernel_id) tuple.

    Note: This fixture does NOT start the Core API. For tests that need
    global artifacts (publish_global, get_global, etc.), use the
    `kernel_manager_with_core` fixture instead.
    """
    # In CI, we want to fail loudly to see what's wrong
    in_ci = os.environ.get("CI") == "true" or os.environ.get("TEST_MODE") == "1"

    if not is_docker_available():
        if in_ci:
            pytest.fail("Docker is not available in CI - this is unexpected")
        pytest.skip("Docker is not available, skipping kernel tests")

    try:
        with managed_kernel() as ctx:
            yield ctx
    except Exception as exc:
        if in_ci:
            # In CI, fail loudly so we can see the actual error
            pytest.fail(f"Kernel container could not be started in CI: {exc}")
        pytest.skip(f"Kernel container could not be started: {exc}")


@pytest.fixture(scope="session")
def kernel_manager_with_core():
    """
    Pytest fixture for tests that need kernel + Core API integration.

    This fixture:
    - Starts the Core API server (for global artifacts endpoints)
    - Sets up authentication tokens for kernel ↔ Core communication
    - Builds and starts a kernel container
    - Tears everything down afterwards

    Use this fixture for tests that call:
    - flowfile_ctx.publish_global()
    - flowfile_ctx.get_global()
    - flowfile_ctx.list_global_artifacts()
    - flowfile_ctx.delete_global_artifact()

    Yields a (KernelManager, kernel_id) tuple.
    """
    # In CI, we want to fail loudly to see what's wrong
    in_ci = os.environ.get("CI") == "true" or os.environ.get("TEST_MODE") == "1"

    if not is_docker_available():
        if in_ci:
            pytest.fail("Docker is not available in CI - this is unexpected")
        pytest.skip("Docker is not available, skipping kernel tests")

    try:
        with managed_kernel(start_core=True) as ctx:
            yield ctx
    except Exception as exc:
        if in_ci:
            # In CI, fail loudly so we can see the actual error
            pytest.fail(f"Kernel + Core could not be started in CI: {exc}")
        pytest.skip(f"Kernel + Core could not be started: {exc}")


@pytest.fixture(params=["local", "remote"])
def execution_location(request):
    """Parametrize a test across local and remote execution modes.

    Tests receive this fixture as a parameter, and pytest runs them once per
    param. The `remote` variant is skipped automatically when no worker is
    running, so this is safe for contributors without a worker.

    A live worker is necessary but not sufficient: the worker fixture is
    independent of the offload flag, so with ``FLOWFILE_OFFLOAD_TO_WORKER=0`` a
    worker is still listening while ``get_prio_execution_location`` silently
    downgrades "remote" to "local". Both params would then exercise the same
    path and report twice the passes while proving nothing about remote.
    """
    if request.param == "remote" and not _remote_execution_active():
        pytest.skip("Remote execution not active")
    return request.param


def _remote_execution_active() -> bool:
    from flowfile_core.schemas.schemas import is_valid_execution_location_in_current_global_settings

    return is_worker_running() and is_valid_execution_location_in_current_global_settings("remote")


@pytest.fixture
def running_worker():
    """Skips the test unless the session's flowfile_worker answers."""
    if not is_worker_running():
        pytest.skip("flowfile_worker is not running")


@pytest.fixture
def remote_worker():
    """Skips unless remote execution reaches a running worker (see the ``execution_location`` fixture)."""
    if not _remote_execution_active():
        pytest.skip("Remote execution not active")


def closed_url() -> str:
    """An ``http://`` URL on a loopback port nothing listens on."""
    return f"http://127.0.0.1:{_free_port()}"


@pytest.fixture
def closed_port_url() -> str:
    return closed_url()


def _set_protocol(monkeypatch, on: bool) -> None:
    from flowfile_core.configs import settings

    monkeypatch.setattr(settings.FLOWFILE_COMPUTE_PROTOCOL, "value", on)


@pytest.fixture
def protocol_on(monkeypatch):
    """The compute protocol flag on for the test, back to what it was when the test ends."""
    _set_protocol(monkeypatch, True)


@pytest.fixture
def protocol_off(monkeypatch):
    """The compute protocol flag off for the test, so the worker backend reaches the worker over its task routes."""
    _set_protocol(monkeypatch, False)


def protocol_states(off_id: str = "flag-off", on_id: str = "flag-on"):
    """A fixture that sets the compute protocol flag off, then on, and answers the state; the ids name the cases.

    ``protocol`` is the one with the default ids. A module whose cases go by other ids, or whose tests name the
    fixture otherwise, assigns its own: ``protocol = protocol_states("flag_off", "flag_on")``.
    """

    @pytest.fixture(params=[False, True], ids=[off_id, on_id])
    def fixture(request, monkeypatch) -> bool:
        _set_protocol(monkeypatch, request.param)
        return request.param

    return fixture


protocol = protocol_states()


@dataclass
class Call:
    """One call a ``spy`` saw: its arguments, then what it answered or raised."""

    args: tuple
    kwargs: dict
    result: object = None
    error: BaseException | None = None


def spy(monkeypatch, owner, name: str) -> list[Call]:
    """Wrap ``owner.<name>`` so every call is recorded before the real one runs; answers the record list.

    On an instance that inherits the attribute the wrapper goes into its ``__dict__`` and the undo removes it again:
    ``monkeypatch.setattr`` would restore the bound method onto the instance, where it shadows every later patch of
    the class (the registry's shared backends outlive a test).
    """
    calls: list[Call] = []
    real = getattr(owner, name)

    def recording(*args, **kwargs):
        call = Call(args, kwargs)
        calls.append(call)
        try:
            call.result = real(*args, **kwargs)
        except BaseException as error:
            call.error = error
            raise
        return call.result

    if inspect.isclass(owner) or inspect.ismodule(owner) or name in vars(owner):
        monkeypatch.setattr(owner, name, recording)
    else:
        monkeypatch.setitem(vars(owner), name, recording)
    return calls


@pytest.fixture
def cleanup_global_artifacts():
    """Clean up global artifacts before and after each test.

    Use this fixture explicitly in tests that need artifact cleanup.
    """
    from flowfile_core.database.connection import get_db_context
    from flowfile_core.database.models import GlobalArtifact

    def _cleanup():
        try:
            with get_db_context() as db:
                db.query(GlobalArtifact).delete()
                db.commit()
        except Exception:
            pass  # Table may not exist yet

    _cleanup()
    yield
    _cleanup()


def _client_as(user_id: int, username: str, is_admin: bool):
    """A TestClient on core's app logged in as that user, through dependency overrides undone after."""
    from fastapi.testclient import TestClient

    from flowfile_core import main
    from flowfile_core.auth.jwt import get_current_active_user, get_current_user
    from flowfile_core.auth.models import User

    user = User(username=username, id=user_id, disabled=False, is_admin=is_admin, must_change_password=False)
    main.app.dependency_overrides[get_current_active_user] = lambda: user
    main.app.dependency_overrides[get_current_user] = lambda: user
    try:
        yield TestClient(main.app)
    finally:
        main.app.dependency_overrides.pop(get_current_active_user, None)
        main.app.dependency_overrides.pop(get_current_user, None)


@pytest.fixture
def admin_client():
    """A TestClient on core's app as the administrator ``local_user`` (id 1)."""
    yield from _client_as(1, "local_user", is_admin=True)


@pytest.fixture
def non_admin_client():
    """A TestClient on core's app as ``not_admin`` (id 2), who is no administrator."""
    yield from _client_as(2, "not_admin", is_admin=False)


@pytest.fixture
def live_core():
    """Core's app on a real loopback port: the TestClient buffers whole bodies, so it cannot read an open stream."""
    import threading

    import uvicorn

    from flowfile_core import change_feed, main

    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    sock.listen()  # a request made before uvicorn serves waits in the backlog
    server = uvicorn.Server(uvicorn.Config(main.app, lifespan="off", log_level="warning"))
    thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{sock.getsockname()[1]}"
    change_feed.close_all()
    server.should_exit = True
    thread.join(timeout=10)


@pytest.fixture
def registration():
    """A namespace and a flow registered in it, ``(namespace_id, registration_id)``; their rows go after the test."""
    import uuid

    from flowfile_core.database.connection import get_db_context
    from flowfile_core.database.models import CatalogNamespace, FlowRegistration, GlobalArtifact
    from tests.flowfile.conftest import create_test_flow_registration, create_test_namespace

    namespace_id = create_test_namespace()
    registration_id = create_test_flow_registration(namespace_id, name=f"flow_{uuid.uuid4().hex[:8]}")
    yield namespace_id, registration_id
    with get_db_context() as db:
        db.query(GlobalArtifact).filter_by(source_registration_id=registration_id).delete()
        db.query(FlowRegistration).filter_by(id=registration_id).delete()
        schema = db.get(CatalogNamespace, namespace_id)
        catalog_id = schema.parent_id
        db.delete(schema)
        db.query(CatalogNamespace).filter_by(id=catalog_id).delete()
        db.commit()


def _default_backend_state() -> tuple:
    """What decides which backend a ``remote`` flow runs on, as one comparable value."""
    from flowfile_core.configs import settings
    from flowfile_core.flowfile.execution import context, registry

    current = context._current.get()
    return (
        registry.default_backend_id(),
        os.environ.get(registry.BACKEND_ENV_VAR),
        bool(settings.OFFLOAD_TO_WORKER),
        settings.OFFLOAD_TO_WORKER,
        None if current is None else current.backend_id,
        registry.default_override(),
    )


_default_backend_at_start: tuple | None = None


def pytest_sessionstart(session):
    global _default_backend_at_start
    _default_backend_at_start = _default_backend_state()


@pytest.hookimpl(trylast=True)
def pytest_runtest_teardown(item, nextitem):
    """A test leaves the default compute backend as it found it.

    The registry reads its default override, ``FLOWFILE_COMPUTE_BACKEND`` and the offload setting live, so a test
    that leaves an override set (an in-process headless run sets one), swaps the setting object, clears the flag,
    sets the variable or leaves an execution context behind and does not undo it would silently move every later
    ``remote`` flow onto the local backend. This runs after every fixture teardown, puts the state back, and fails
    the test that changed it, so the culprit is named where it happened.
    """
    if _default_backend_at_start is None:
        return
    state = _default_backend_state()
    rebound = state[3] is not _default_backend_at_start[3]
    if state[:3] == _default_backend_at_start[:3] and state[4:] == _default_backend_at_start[4:] and not rebound:
        return
    from flowfile_core.configs import settings
    from flowfile_core.flowfile.execution import context, registry

    backend_id, env_value, flag, flag_object, _, override = _default_backend_at_start
    registry.set_default_override(override)
    settings.OFFLOAD_TO_WORKER = flag_object
    flag_object.set(flag)
    if env_value is None:
        os.environ.pop(registry.BACKEND_ENV_VAR, None)
    else:
        os.environ[registry.BACKEND_ENV_VAR] = env_value
    context._current.set(None)
    what = "rebound the offload setting object" if rebound else "left the default compute backend changed"
    pytest.fail(
        f"{item.nodeid} {what}: {state[:3] + state[4:]} "
        f"instead of {_default_backend_at_start[:3] + _default_backend_at_start[4:]}; restored.",
        pytrace=False,
    )
