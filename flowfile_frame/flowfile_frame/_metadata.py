"""The frame's catalog metadata reads, and how a notebook kernel session answers them through core.

Every public function here reads catalog metadata: namespaces, tables, flow registrations, the user's saved
kernels, connections without their secrets; the last three read the host's filesystem (a flow file's
interface, whether a path is a folder, the installed custom node files), which a kernel mounts nothing of.
Outside a kernel session it opens the catalog database or the file, as the frame always did. Inside one,
``flowfile_core.notebook.lookup.metadata_lookup`` is set for the op (:func:`installed`) and the function asks
core instead (:class:`SessionLookup`), so the kernel opens no database connection and no secret, not even a
ciphertext, reaches it. Core answers a kind by calling the ``local_*`` twin of the same function, so both
paths compute the same thing.

Where sharing is on, a ``local_*`` twin reads the catalog as its ``user_id`` may (:func:`_access`): a schema, table or
flow that is not theirs is answered like one that does not exist. A desktop, a script and an administrator read all.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

from pydantic import BaseModel

from flowfile_core.notebook.lookup import metadata_lookup
from flowfile_core.schemas.catalog_schema import CatalogTableOut
from flowfile_core.schemas.cloud_storage_schemas import FullCloudStorageConnectionInterface
from flowfile_core.schemas.input_schema import FullDatabaseConnection, FullDatabaseConnectionInterface
from flowfile_frame._identity import current_user_id

if TYPE_CHECKING:
    from flowfile_core.flowfile.subflow import SubflowInterface

_NEVER_ANSWERED: frozenset[str] = frozenset({"password"})


class Namespace(NamedTuple):
    """A catalog namespace row: a catalog (``parent_id`` ``None``) or a schema."""

    id: int
    name: str
    parent_id: int | None

    @classmethod
    def from_row(cls, row: Any) -> Namespace:
        return cls(row.id, row.name, row.parent_id)


class Registration(NamedTuple):
    """A flow registration row; ``usable`` is whether the user may use the flow (``sharing``)."""

    id: int
    flow_uuid: str | None
    flow_path: str
    name: str
    namespace_id: int | None
    usable: bool


class SavedKernel(NamedTuple):
    """A saved kernel definition, as ``ff.kernels`` lists it."""

    id: str
    name: str
    flavour: str
    packages: list[str]


class SessionLookup:
    """The ``metadata_lookup`` a notebook kernel session installs for one op: every lookup goes to core.

    Answers are memoised for the op by kind and arguments (a cell that places the same table twice asks
    once; the next op asks again, as the catalog may have changed).
    """

    def __init__(self, flow_id: int, transport: Callable[[dict[str, Any]], dict[str, Any]]) -> None:
        self.flow_id = flow_id
        self.transport = transport
        self.answers: dict[tuple[str, str], Any] = {}

    def _key(self, kind: str, args: dict[str, Any]) -> tuple[str, str]:
        return (kind, json.dumps(args, sort_keys=True, default=str))

    def __call__(self, kind: str, args: dict[str, Any]) -> Any:
        key = self._key(kind, args)
        if key not in self.answers:
            self.answers[key] = self.transport({"flow_id": self.flow_id, "kind": kind, "args": args})["result"]
        return self.answers[key]

    def invalidate(self, kind: str, args: dict[str, Any]) -> None:
        self.answers.pop(self._key(kind, args), None)


@contextlib.contextmanager
def installed(flow_id: int, transport: Callable[[dict[str, Any]], dict[str, Any]]) -> Iterator[SessionLookup]:
    """Answer every metadata lookup in this context through ``transport`` while the block runs."""
    hook = SessionLookup(flow_id, transport)
    token = metadata_lookup.set(hook)
    try:
        yield hook
    finally:
        metadata_lookup.reset(token)


def dumped(value: Any) -> Any:
    """``value`` as JSON: rows and models become dicts (never a password), lists item by item."""
    if isinstance(value, BaseModel):
        return value.model_dump(mode="json", exclude=set(_NEVER_ANSWERED))
    if isinstance(value, tuple) and hasattr(value, "_asdict"):
        return value._asdict()
    if isinstance(value, list):
        return [dumped(item) for item in value]
    return value


def _ask(kind: str, *, fresh: bool = False, **args: Any) -> tuple[bool, Any]:
    hook = metadata_lookup.get()
    if hook is None:
        return False, None
    if fresh and hasattr(hook, "invalidate"):
        hook.invalidate(kind, args)
    return True, hook(kind, args)


def _service(db, access=None):
    from flowfile_core.catalog import CatalogService, SQLAlchemyCatalogRepository

    return CatalogService(SQLAlchemyCatalogRepository(db), access=access)


class _Nobody:
    """Who an id that names no user reads the catalog as: no owner of anything, in no group."""

    id = -1
    is_admin = False


def _access(db, user_id: int):
    """``user_id``'s catalog access where something is kept from them, else ``None``: sharing is off, or they are an
    administrator."""
    from flowfile_core.auth import sharing

    if not sharing.sharing_enabled():
        return None
    from flowfile_core.catalog.access import AccessResolver
    from flowfile_core.database.models import User

    access = AccessResolver(db, db.get(User, user_id) or _Nobody())
    return access if access.restricted else None


def _nameable(db, access) -> set[int] | None:
    """The namespaces a person may name, as the catalog tree keeps them: the ones they see (their own, granted,
    public) and every one above a table or flow they may use. ``None`` when nothing is kept from them."""
    if access is None:
        return None
    from flowfile_core.database.models import CatalogNamespace, CatalogTable, FlowRegistration

    shown = set(access.visible_namespace_ids())
    for model, kind in ((CatalogTable, "catalog_table"), (FlowRegistration, "flow")):
        usable = access.accessible_ids(kind)
        shown.update(
            namespace_id
            for row_id, namespace_id in db.query(model.id, model.namespace_id)
            if namespace_id is not None and row_id in usable
        )
    parent_of = dict(db.query(CatalogNamespace.id, CatalogNamespace.parent_id))
    for namespace_id in list(shown):
        parent = parent_of.get(namespace_id)
        while parent is not None and parent not in shown:
            shown.add(parent)
            parent = parent_of.get(parent)
    return shown


def _may_name(db, user_id: int, namespace_id: int | None) -> bool:
    nameable = _nameable(db, _access(db, user_id))
    return nameable is None or namespace_id in nameable


def namespaces(parent_id: int | None) -> list[Namespace]:
    """The namespaces under ``parent_id``: the catalogs for ``None``, else a catalog's schemas."""
    asked, answer = _ask("namespaces", parent_id=parent_id)
    if asked:
        return [Namespace(**row) for row in answer]
    return local_namespaces(parent_id, user_id=current_user_id())


def local_namespaces(parent_id: int | None, *, user_id: int) -> list[Namespace]:
    from flowfile_core.database.connection import get_db_context

    with get_db_context() as db:
        nameable = _nameable(db, _access(db, user_id))
        rows = _service(db).list_namespaces(parent_id=parent_id)
        return [Namespace.from_row(row) for row in rows if nameable is None or row.id in nameable]


def namespace(namespace_id: int) -> Namespace | None:
    asked, answer = _ask("namespace", namespace_id=namespace_id)
    if asked:
        return None if answer is None else Namespace(**answer)
    return local_namespace(namespace_id, user_id=current_user_id())


def local_namespace(namespace_id: int, *, user_id: int) -> Namespace | None:
    from flowfile_core.database.connection import get_db_context

    with get_db_context() as db:
        row = _service(db).repo.get_namespace(namespace_id)
        if row is None or not _may_name(db, user_id, row.id):
            return None
        return Namespace.from_row(row)


def namespace_by_name(name: str, parent_id: int | None) -> Namespace | None:
    asked, answer = _ask("namespace_by_name", name=name, parent_id=parent_id)
    if asked:
        return None if answer is None else Namespace(**answer)
    return local_namespace_by_name(name, parent_id, user_id=current_user_id())


def local_namespace_by_name(name: str, parent_id: int | None, *, user_id: int) -> Namespace | None:
    from flowfile_core.database.connection import get_db_context

    with get_db_context() as db:
        row = _service(db).repo.get_namespace_by_name(name, parent_id=parent_id)
        if row is None or not _may_name(db, user_id, row.id):
            return None
        return Namespace.from_row(row)


def default_namespace_id() -> int | None:
    """The id of the seeded ``General/default`` schema, or ``None``."""
    asked, answer = _ask("default_namespace_id")
    if asked:
        return answer
    return local_default_namespace_id(user_id=current_user_id())


def local_default_namespace_id(*, user_id: int) -> int | None:
    from flowfile_core.database.connection import get_db_context

    with get_db_context() as db:
        found = _service(db).get_default_namespace_id()
        return found if found is not None and _may_name(db, user_id, found) else None


def namespace_full_name(namespace_id: int | None) -> str | None:
    """The ``"catalog.schema"`` name of ``namespace_id``, or ``None`` when unset or gone."""
    asked, answer = _ask("namespace_full_name", namespace_id=namespace_id)
    if asked:
        return answer
    return local_namespace_full_name(namespace_id, user_id=current_user_id())


def local_namespace_full_name(namespace_id: int | None, *, user_id: int) -> str | None:
    from flowfile_core.database.connection import get_db_context

    with get_db_context() as db:
        if namespace_id is not None and not _may_name(db, user_id, namespace_id):
            return None
        return _service(db).resolve_namespace_full_name(namespace_id)


def namespace_id_by_full_name(full_name: str) -> int | None:
    asked, answer = _ask("namespace_id_by_full_name", full_name=full_name)
    if asked:
        return answer
    return local_namespace_id_by_full_name(full_name, user_id=current_user_id())


def local_namespace_id_by_full_name(full_name: str, *, user_id: int) -> int | None:
    from flowfile_core.database.connection import get_db_context

    with get_db_context() as db:
        found = _service(db).resolve_namespace_id_by_full_name(full_name)
        return found if found is not None and _may_name(db, user_id, found) else None


def tables(namespace_id: int, *, fresh: bool = False) -> list[CatalogTableOut]:
    """The tables in a schema, as the catalog lists them for the user; a schema kept elsewhere's as its catalog has
    them now. A catalog page cell's runtime raises core's refusal as an HTTP status error; it is raised here as its
    sentence, as the catalog reader's lookup does."""
    try:
        asked, answer = _ask("tables", fresh=fresh, namespace_id=namespace_id)
    except Exception as exc:
        from flowfile_core.flowfile.flow_graph.catalog_resolution import _core_refusal

        sentence = _core_refusal(exc)
        if sentence is None:
            raise
        raise ValueError(sentence) from None
    if asked:
        return [CatalogTableOut.model_validate(row) for row in answer]
    return local_tables(namespace_id, user_id=current_user_id())


def local_tables(namespace_id: int, *, user_id: int) -> list[CatalogTableOut]:
    from flowfile_core.catalog.services.external_catalogs import schema_tables
    from flowfile_core.database.connection import get_db_context

    with get_db_context() as db:
        kept_elsewhere = schema_tables(db, namespace_id, user_id)
        if kept_elsewhere is not None:
            return kept_elsewhere
        return _service(db, _access(db, user_id)).list_tables(namespace_id=namespace_id, user_id=user_id)


def flow_registrations(
    namespace_id: int | None = None,
    name: str | None = None,
    flow_uuid: str | None = None,
    registration_id: int | None = None,
) -> list[Registration]:
    """Flow registrations: the one with ``flow_uuid`` or ``registration_id``, else those called ``name`` in
    ``namespace_id``, else every one in ``namespace_id``; each marked ``usable`` for the user."""
    asked, answer = _ask(
        "flow_registrations",
        namespace_id=namespace_id,
        name=name,
        flow_uuid=flow_uuid,
        registration_id=registration_id,
    )
    if asked:
        return [Registration(**row) for row in answer]
    return local_flow_registrations(namespace_id, name, flow_uuid, registration_id, user_id=current_user_id())


def local_flow_registrations(
    namespace_id: int | None = None,
    name: str | None = None,
    flow_uuid: str | None = None,
    registration_id: int | None = None,
    *,
    user_id: int,
) -> list[Registration]:
    from flowfile_core.auth import sharing
    from flowfile_core.database.connection import get_db_context

    with get_db_context() as db:
        repo = _service(db).repo
        only_usable = _access(db, user_id) is not None
        if flow_uuid is not None:
            rows = [repo.get_flow_by_uuid(flow_uuid)]
        elif registration_id is not None:
            rows = [repo.get_flow(registration_id)]
        elif name is not None:
            rows = repo.list_flows_by_name(name, namespace_id)
        else:
            rows = repo.list_flows(namespace_id=namespace_id)
        found = [
            Registration(
                row.id,
                row.flow_uuid,
                row.flow_path,
                row.name,
                row.namespace_id,
                sharing.user_id_can_use(db, user_id, "flow", row.id),
            )
            for row in rows
            if row is not None
        ]
        return [registration for registration in found if registration.usable or not only_usable]


def kernels() -> list[SavedKernel]:
    """The user's saved kernel definitions; no container state, so Docker need not run."""
    asked, answer = _ask("kernels")
    if asked:
        return [SavedKernel(**row) for row in answer]
    return local_kernels(user_id=current_user_id())


def local_kernels(*, user_id: int) -> list[SavedKernel]:
    from flowfile_core.database.connection import get_db_context
    from flowfile_core.kernel import persistence

    with get_db_context() as db:
        configs = persistence.get_kernels_for_user(db, user_id)
    return [SavedKernel(c.id, c.name, c.image_flavour.value, list(c.packages)) for c in configs]


def cloud_connections() -> list[FullCloudStorageConnectionInterface]:
    """The user's cloud storage connections, public fields only."""
    asked, answer = _ask("cloud_connections")
    if asked:
        return [FullCloudStorageConnectionInterface.model_validate(row) for row in answer]
    return local_cloud_connections(user_id=current_user_id())


def local_cloud_connections(*, user_id: int) -> list[FullCloudStorageConnectionInterface]:
    from flowfile_core.database.connection import get_db_context
    from flowfile_core.flowfile.database_connection_manager.db_connections import get_all_cloud_connections_interface

    with get_db_context() as db:
        return get_all_cloud_connections_interface(db, user_id)


def database_connection(name: str) -> FullDatabaseConnection | None:
    """The user's database connection ``name``; in a kernel session its ``password`` is empty (no secret
    reaches the kernel), in a script it is the stored ciphertext."""
    asked, answer = _ask("database_connection", name=name)
    if asked:
        return None if answer is None else FullDatabaseConnection.model_validate({**answer, "password": ""})
    return local_database_connection(name, user_id=current_user_id())


def local_database_connection(name: str, *, user_id: int) -> FullDatabaseConnection | None:
    from flowfile_core.database.connection import get_db_context
    from flowfile_core.flowfile.database_connection_manager.db_connections import get_database_connection_schema

    with get_db_context() as db:
        return get_database_connection_schema(db, name, user_id)


def database_connections() -> list[FullDatabaseConnectionInterface]:
    """The user's own database connections, without passwords."""
    asked, answer = _ask("database_connections")
    if asked:
        return [FullDatabaseConnectionInterface.model_validate(row) for row in answer]
    return local_database_connections(user_id=current_user_id())


def local_database_connections(*, user_id: int) -> list[FullDatabaseConnectionInterface]:
    from flowfile_core.database.connection import get_db_context
    from flowfile_core.database.models import DatabaseConnection

    with get_db_context() as db:
        rows = db.query(DatabaseConnection).filter(DatabaseConnection.user_id == user_id).all()
        return [
            FullDatabaseConnectionInterface(
                connection_name=row.connection_name,
                database_type=row.database_type,
                username=row.username,
                host=row.host,
                port=row.port,
                database=row.database,
                ssl_enabled=row.ssl_enabled,
                auth_method=row.auth_method,
                role=row.role,
                warehouse=row.warehouse,
            )
            for row in rows
        ]


def flow_interface(
    registration_id: int, flow_uuid: str | None, name: str | None, namespace: str | None
) -> SubflowInterface:
    """The inputs, outputs and parameters of the registered flow a reference names, read from its flow file after
    the access check; ``ValueError`` with the reason when the registration or the file is missing."""
    from flowfile_core.flowfile.subflow import SubflowInterface

    asked, answer = _ask(
        "flow_interface", registration_id=registration_id, flow_uuid=flow_uuid, name=name, namespace=namespace
    )
    if asked:
        if "error" in answer:
            raise ValueError(answer["error"])
        return SubflowInterface.model_validate(answer)
    result = local_flow_interface(registration_id, flow_uuid, name, namespace, user_id=current_user_id())
    if isinstance(result, dict):
        raise ValueError(result["error"])
    return result


def local_flow_interface(
    registration_id: int, flow_uuid: str | None, name: str | None, namespace: str | None, *, user_id: int
) -> SubflowInterface | dict[str, str]:
    from flowfile_core.flowfile.subflow import SubflowResolutionError, get_subflow_interface, resolve_subflow_path
    from flowfile_core.schemas.input_schema import SubflowReference

    ref = SubflowReference(registration_id=registration_id, flow_uuid=flow_uuid, name=name, namespace=namespace)
    try:
        return get_subflow_interface(resolve_subflow_path(ref, user_id).path)
    except SubflowResolutionError as exc:
        return {"error": str(exc)}


def is_directory(path: str) -> bool:
    """Whether ``path``, as a cell wrote it, is a folder on the user's machine."""
    asked, answer = _ask("is_directory", path=path)
    if asked:
        return bool(answer)
    return local_is_directory(path, user_id=current_user_id())


def local_is_directory(path: str, *, user_id: int) -> bool:
    """Whether ``path`` is a folder; on a server only for a place ``user_id`` may read, else it is not one."""
    from shared.storage_config import is_server_mode

    if is_server_mode():
        from flowfile_core.fileExplorer import workspace

        place = workspace.data_place(path, user_id)
        return place is not None and Path(place).is_dir()
    return Path(path).expanduser().is_dir()


class CustomNodeSource(NamedTuple):
    """An installed custom node file: its node key, source text and sha256 (``registry.LoadedNode``)."""

    node_key: str
    source: str
    source_hash: str


def custom_node_hashes() -> dict[str, str]:
    """The installed custom node files that load (broken ones left out): node key -> sha256 of the file."""
    asked, answer = _ask("custom_node_hashes")
    if asked:
        return dict(answer)
    return local_custom_node_hashes(user_id=current_user_id())


def local_custom_node_hashes(*, user_id: int) -> dict[str, str]:
    from flowfile_core.flowfile.user_defined.registry import registry

    return {entry.node_key: entry.source_hash for entry in registry.all(include_broken=False)}


def custom_node_sources(keys: list[str] | None = None) -> list[CustomNodeSource]:
    """The installed custom node files that load, as the registry holds them: those of ``keys``, else every one."""
    asked, answer = _ask("custom_node_sources", keys=keys)
    if asked:
        return [CustomNodeSource(**row) for row in answer]
    return local_custom_node_sources(keys, user_id=current_user_id())


def local_custom_node_sources(keys: list[str] | None = None, *, user_id: int) -> list[CustomNodeSource]:
    from flowfile_core.flowfile.user_defined.registry import registry

    wanted = None if keys is None else set(keys)
    return [
        CustomNodeSource(entry.node_key, entry.source_text, entry.source_hash)
        for entry in registry.all(include_broken=False)
        if wanted is None or entry.node_key in wanted
    ]
