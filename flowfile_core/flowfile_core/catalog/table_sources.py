"""The storage target of a catalog table for a run, whichever catalog keeps the table.

A table's ``source`` names the catalog that keeps its row: ``"local"`` is this install's own, any other a remote
catalog whose client registered itself here (``register_remote``). A remote target holds a short-lived credential, so
it is asked for when a node runs, never when it is wired.
"""

from __future__ import annotations

import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol

import polars as pl
from pydantic import BaseModel, ValidationError

from flowfile_core.catalog.exceptions import CdcCursorNotFoundError, TableNotFoundError, VisualizationNotFoundError
from flowfile_core.catalog.storage_backend import CatalogStorageTarget, resolve_for_table
from flowfile_core.catalog.text_utils import plain_reference, reads_other
from flowfile_core.configs.settings import is_server_mode
from shared import server_extension

if TYPE_CHECKING:
    from flowfile_core.database.models import CatalogTable
    from flowfile_core.schemas.catalog_schema import CatalogTableOut, NamespaceTree, VisualizationOut

LOCAL = "local"
_REMOTE_ID = re.compile(r"-\d+")
_ROW_ID = re.compile(r"-?\d+")


@dataclass(frozen=True)
class TextAnswer:
    """A remote catalog's answer that is no JSON (an export's YAML), handed on with its content type."""

    text: str
    media_type: str


@dataclass(frozen=True)
class RunStart:
    """What a run asks the remote catalog for once when it starts.

    ``tables`` are ``(catalog.schema, writes, backend id)`` per step; ``servers`` those the grant is sealed to, empty
    when the run's own worker opens it.
    """

    run_id: str
    user_id: int | None
    tables: tuple[tuple[str, bool, str], ...] = ()
    secrets: tuple[str, ...] = ()
    connections: tuple[tuple[str, str], ...] = ()
    exchange: bool = False
    servers: tuple[str, ...] = ()


class Refused(LookupError):
    """A remote catalog's refusal of the person, with its sentence: core's 403."""


class RemoteCatalog(Protocol):
    """What a remote catalog's client answers; every refusal is a ``LookupError`` with a sentence, ``Refused`` when it
    is the person's."""

    def table_named(self, user_id: int | None, qualified_name: str) -> dict:
        """The row of the table ``qualified_name`` as ``user_id`` may read it."""

    def table(self, user_id: int | None, table_id: int) -> CatalogTableOut:
        """The row of the table whose id in this install is ``table_id``, for a read outside a run."""

    def table_target(self, run_id: str | None, user_id: int | None, file_path: str) -> Any:
        """The run's target of the table stored at ``file_path``, its ``base`` the table's parent."""

    def schema_target(self, run_id: str | None, user_id: int | None, schema: str) -> Any:
        """The run's target of the schema ``schema`` (``catalog.schema``), where a new table of it goes."""

    def row_targets(self, user_id: int | None, tables: Sequence[CatalogTableOut], purpose: str, writes: bool) -> list:
        """The target of each of ``tables``, in order, for one operation outside a run that ``purpose`` names, asked
        now for a credential that does not last; with ``writes`` each may also write its table's storage."""

    def schema_table(self, run_id: str | None, user_id: int | None, schema: str, name: str) -> dict | None:
        """The row of the table ``name`` in ``schema``, ``None`` when it has none."""

    def register_table(self, run_id: str | None, user_id: int | None, schema: str, table: dict) -> None:
        """Record the newly written ``table`` in ``schema``."""

    def run_starts(self, start: RunStart) -> Any:
        """Ask for what the run ``start`` describes uses, keep it under the run's id, and answer it."""

    def run_grant(self, run_id: str | None) -> Any | None:
        """What the run ``run_id`` was given when it started; ``None`` for a run that asked nothing, or ended."""

    def run_ends(self, run_id: str) -> None:
        """Forget what the run ``run_id`` was given."""

    def tree(self, user_id: int | None) -> list[NamespaceTree]:
        """The catalogs ``user_id`` sees there with their schemas and tables; empty when it cannot be asked."""

    def request(self, user_id: int | None, method: str, path: str, params: dict | None, body) -> tuple[int, object]:
        """Send a metadata request to this catalog's same route as ``user_id``: its status and answer, a
        ``TextAnswer`` when that is no JSON. Never raises."""

    def connection(self, user_id: int | None) -> str | None:
        """Who ``user_id`` is at this catalog (its address and the account signed in), ``None`` without a connection:
        what is kept in memory for one sign-in is never answered to another."""

    def of_record(self) -> bool:
        """Whether this catalog is the one people's work on this install is kept in, in place of the install's own."""

    def save_flow(self, user_id: int | None, flow) -> str | None:
        """Keep ``flow`` for ``user_id`` when it came from this catalog: the catalog's sentence on where the flow is
        kept now, ``None`` for a flow that is not its."""

    def flow_uuid(self, flow) -> str | None:
        """The uuid this catalog keeps ``flow`` under, the same on every install that opens it; ``None`` for a flow
        that is not its."""


_source: str | None = None
_remote: RemoteCatalog | None = None


def register_remote(source: str, catalog: RemoteCatalog) -> None:
    """Make ``catalog`` this core's one remote catalog, the answer for every table whose ``source`` is ``source``."""
    global _source, _remote
    _source, _remote = source, catalog


def is_remote(source: str | None) -> bool:
    """Whether ``source`` names a catalog other than this install's own."""
    return bool(source) and source != LOCAL


def remote(source: str) -> RemoteCatalog:
    """The remote catalog registered for ``source``; a ``LookupError`` when this process has none."""
    if _remote is None or source != _source:
        raise LookupError(f"This Flowfile has no catalog named {source!r} to read or write tables of")
    return _remote


def remote_of(table_id: int) -> RemoteCatalog | None:
    """The remote catalog that keeps ``table_id`` (a remote row's id is negative), ``None`` for a local one."""
    return _remote if table_id < 0 else None


def run_starts(start: RunStart) -> Any:
    """Tell the remote catalog the run begins and answer its grant, kept until ``run_ends``."""
    if _remote is None:
        raise LookupError("This Flowfile has no remote catalog to ask for what this run uses")
    return _remote.run_starts(start)


def run_grant(run_id: str | None) -> Any | None:
    """What the remote catalog gave the run ``run_id`` when it started; ``None`` between runs."""
    return _remote.run_grant(run_id) if run_id and _remote is not None else None


def run_ends(run_id: str) -> None:
    """Tell the remote catalog the run ``run_id`` ended, so it keeps nothing it was given."""
    if _remote is not None:
        _remote.run_ends(run_id)


MIXED_ROWS = (
    "This names a row of this Flowfile's own catalog together with a row of another catalog. What is saved in one "
    "catalog stays there; save it anew in the other."
)


def relayed(user_id: int | None, method: str, path: str, params: dict | None, body) -> tuple[int, object] | None:
    """The remote catalog's answer to a request naming one of its rows (a negative id in the path, query or body),
    ``None`` for one that names none.

    A request on a row of this install (the first id in its path is positive) that also names a remote row is a 422
    here: sent on, the remote catalog would read this install's id as one of its own.
    """
    if _remote is None:
        return None
    segments = path.split("/")
    named = [*segments]
    for sent in (params, body):
        if isinstance(sent, Mapping):
            named += [value for key, value in sent.items() if key == "id" or key.endswith("_id")]
    if not any(_REMOTE_ID.fullmatch(str(value)) for value in named):
        return None
    addressed = next((segment for segment in segments if _ROW_ID.fullmatch(segment)), None)
    if addressed is not None and not addressed.startswith("-"):
        return 422, {"detail": MIXED_ROWS}
    return _remote.request(user_id, method, path, params, body)


def connection(user_id: int | None) -> str | None:
    """Who ``user_id`` is at the remote catalog (``RemoteCatalog.connection``); ``None`` without one, and for a
    remote catalog that has no such member."""
    told = getattr(_remote, "connection", None) if user_id is not None else None
    return told(user_id) if told is not None else None


def has_remote() -> bool:
    """Whether a remote catalog is registered in this process."""
    return _remote is not None


def remote_answer(user_id: int | None, path: str, params: dict | None = None) -> object | None:
    """The remote catalog's answer to the list route ``path`` for ``user_id``; ``None`` unless it answers 200, as a
    catalog the person has no session with is left out of the tree."""
    if user_id is None or _remote is None:
        return None
    status, answer = _remote.request(user_id, "GET", path, params, None)
    return answer if status == 200 else None


def merged_rows(user_id: int | None, path: str, local: list, row: type[BaseModel]) -> list:
    """This install's ``local`` rows of the list route ``path``, then the remote catalog's, each as ``row``."""
    try:
        return [*local, *(row.model_validate(item) for item in remote_answer(user_id, path) or ())]
    except (ValidationError, TypeError):
        return list(local)


def local_catalog_offered() -> bool:
    """Whether this install's own catalog is offered for saving work: not while a remote catalog is of record."""
    return _remote is None or not _remote.of_record()


def save_flow(user_id: int | None, flow) -> str | None:
    """Save ``flow`` to the remote catalog it came from: its sentence, ``None`` for a flow no remote catalog keeps."""
    return _remote.save_flow(user_id, flow) if _remote is not None else None


def has_its_record_here(executed_on: str | None) -> bool:
    """Whether a remote catalog's record of a run names this install, by the name it joined with, as where it ran."""
    joined = server_extension.joined()
    return executed_on is not None and joined is not None and executed_on == joined.name


def merged_tree(user_id: int, local: list[NamespaceTree]) -> list[NamespaceTree]:
    """The catalog tree ``user_id`` reads: this install's catalogs ``local`` first, then the remote catalogs'.

    This install's rows are ``offered`` by ``local_catalog_offered``, the rule the save routes read, so the tree never
    offers a catalog a save would refuse, nor hides one a save would take.
    """
    listed = _remote.tree(user_id) if _remote is not None else []
    offered = local_catalog_offered()
    if not listed and offered:
        return local
    return [_marked(node, place=own_place(), offered=offered) for node in local] + listed


def own_place() -> str:
    """Where this install's rows live, in words, once a remote catalog's are listed beside them."""
    return "On this server" if is_server_mode() else "On this computer"


def _marked(node: NamespaceTree, **fields) -> NamespaceTree:
    """``node`` and every namespace under it with ``fields`` set."""
    return node.model_copy(update={**fields, "children": [_marked(child, **fields) for child in node.children]})


def table_row(repo, table_id: int, user_id: int | None = None) -> CatalogTable | CatalogTableOut:
    """The row of ``table_id`` from the catalog that keeps it, for a read outside a run."""
    catalog = remote_of(table_id)
    if catalog is None:
        table = repo.get_table(table_id)
        if table is None:
            raise TableNotFoundError(table_id=table_id)
        return table
    try:
        return catalog.table(user_id, table_id)
    except LookupError as e:
        raise ValueError(str(e)) from e


def chart_row(viz_id: int, user_id: int | None) -> VisualizationOut | None:
    """The row of the chart ``viz_id`` from the remote catalog that keeps it, as ``user_id`` may read it there;
    ``None`` for a chart of this install. Its table is named by the id that table has here (negative).

    The remote catalog's refusal of the person is ``Refused``, a chart it does not show them not found.
    """
    from flowfile_core.schemas.catalog_schema import VisualizationOut

    catalog = remote_of(viz_id)
    if catalog is None:
        return None
    status, answer = catalog.request(user_id, "GET", f"/catalog/visualizations/{viz_id}", None, None)
    detail = answer.get("detail") if isinstance(answer, Mapping) else answer
    if status == 403:
        raise Refused(str(detail))
    if status == 404:
        raise VisualizationNotFoundError(viz_id=viz_id)
    if status >= 400:
        raise ValueError(f"The chart's catalog did not answer for it: {detail}")
    try:
        return VisualizationOut.model_validate(answer)
    except ValidationError as e:
        raise ValueError("The chart's catalog did not answer for it as a Flowfile catalog does") from e


def row_targets(
    tables: Sequence[CatalogTable | CatalogTableOut],
    user_id: int | None = None,
    purpose: str = "read",
    *,
    writes: bool = False,
) -> list[CatalogStorageTarget]:
    """The storage target of each of ``tables``, in order, for one operation outside a run; the remote rows are asked
    of their catalog in one call."""
    remote_rows = [table for table in tables if is_remote(getattr(table, "source", None))]
    found: dict[int, CatalogStorageTarget] = {}
    if remote_rows:
        try:
            answered = remote(remote_rows[0].source).row_targets(user_id, remote_rows, purpose, writes)
        except LookupError as e:
            if writes and isinstance(e, Refused):
                raise
            raise ValueError(str(e)) from e
        found = {id(table): target for table, target in zip(remote_rows, answered, strict=True)}
    return [found.get(id(table)) or resolve_for_table(table.file_path, table.namespace_id) for table in tables]


def _refresh_row(catalog: RemoteCatalog, table_id: int, user_id: int | None, facts: Mapping) -> None:
    status, answer = catalog.request(user_id, "POST", f"/catalog/tables/{table_id}/refresh", None, facts)
    if status >= 400:
        detail = answer.get("detail") if isinstance(answer, Mapping) else None
        raise ValueError(f"The table's storage was changed, but its catalog did not take the new facts: {detail}")


def record_write(catalog: RemoteCatalog, table_id: int, user_id: int | None, report: Mapping) -> None:
    """Give ``catalog`` the facts of its table ``table_id`` (a remote row's id, negative) after a write, from the
    write's own ``report``. They are the table's whole after it; one the report lacks goes as null, never as the row
    had it.

    A refusal is a ``ValueError``: the write is already done on storage.
    """
    facts = {"schema_columns": report.get("schema")}
    facts.update({name: report.get(name) for name in ("row_count", "column_count", "size_bytes")})
    _refresh_row(catalog, table_id, user_id, facts)


def write_row(table: CatalogTable | CatalogTableOut, user_id: int | None, **facts) -> bool:
    """Write what an operation on ``table``'s storage found back to its remote row; ``False`` for a local row.

    A refusal is a ``ValueError``: the operation is already done on storage.
    """
    if not is_remote(getattr(table, "source", None)):
        return False
    body = {
        "schema_columns": [{"name": column.name, "dtype": column.dtype} for column in table.schema_columns],
        "row_count": table.row_count,
        "column_count": table.column_count,
        "size_bytes": table.size_bytes,
        **{name: value for name, value in facts.items() if value is not None},
    }
    _refresh_row(remote(table.source), table.id, user_id, body)
    return True


def flow_uuid(flow) -> str | None:
    """The uuid a remote catalog keeps ``flow`` under, ``None`` for a flow no remote catalog keeps."""
    return (_remote.flow_uuid(flow) or None) if _remote is not None else None


def _cursor_answer(table_id: int, user_id: int | None, method: str, route: str, body=None):
    """The remote catalog's answer to the change-tracking route ``route`` of ``table_id``."""
    status, answer = remote_of(table_id).request(user_id, method, f"/catalog/tables/{table_id}/cdc{route}", None, body)
    detail = answer.get("detail") if isinstance(answer, Mapping) else answer
    if status == 403:
        raise Refused(str(detail))
    if status == 404 and route:
        raise CdcCursorNotFoundError(table_id, (body or {}).get("consumer_key", ""))
    if status >= 400:
        raise ValueError(f"The table's catalog did not answer for its change cursors: {detail}")
    return answer


def cursors(table_id: int, user_id: int | None) -> list[dict] | None:
    """The change cursors the remote catalog keeps for ``table_id``, ``None`` for a local table: a cursor belongs to
    the catalog that owns the table, whichever install runs its reader."""
    if remote_of(table_id) is None:
        return None
    return list(_cursor_answer(table_id, user_id, "GET", "").get("cursors") or ())


def cursor_position(table_id: int, user_id: int | None, consumer_key: str, table_path: str) -> int | None:
    """The version ``consumer_key`` read remote ``table_id`` up to; ``None`` before its first read or for another
    path, as ``catalog_cdc.read_cursor`` reads it."""
    found = (c for c in cursors(table_id, user_id) or () if c["consumer_key"] == consumer_key)
    cursor = next(found, None)
    if cursor is None or cursor.get("table_path") not in (None, table_path):
        return None
    return cursor["last_version"]


def advance_cursor(table_id: int, user_id: int | None, consumer_key: str, version: int, **descriptive) -> None:
    """Record ``version`` as read by ``consumer_key`` in the remote catalog that keeps ``table_id``."""
    _cursor_answer(
        table_id, user_id, "POST", "/cursors", {"consumer_key": consumer_key, "last_version": version, **descriptive}
    )


def reset_cursor(table_id: int, user_id: int | None, consumer_key: str, version: int) -> dict:
    """Move the cursor ``consumer_key`` of the remote table ``table_id`` to ``version``: its row as answered."""
    return _cursor_answer(table_id, user_id, "POST", "/cursors/reset", {"consumer_key": consumer_key, "to": version})


def remote_sql_tables(query: str, user_id: int | None, own: set[str]) -> dict[str, CatalogTableOut]:
    """The remote tables by SQL name for a ``query`` reading a name not in ``own``, this install's names, which win."""
    if user_id is None or _remote is None or not reads_other(query, own):
        return {}
    return {name: table for name, table in _sql_names(_remote.tree(user_id)).items() if name not in own}


def _sql_names(listed: list[NamespaceTree]) -> dict[str, CatalogTableOut]:
    """Each SQL name of the tables in ``listed``, named as a local table is, with its row."""
    full: dict[str, CatalogTableOut] = {}
    short: dict[str, dict[int, CatalogTableOut]] = {}
    for root in listed:
        for holder in (root, *root.children):
            for table in holder.tables:
                parts = [root.name, table.name] if holder is root else [root.name, holder.name, table.name]
                full[".".join(parts)] = table
                for name in (".".join(parts[1:]), table.name):
                    short.setdefault(name, {})[table.id] = table
    names = {name: next(iter(found.values())) for name, found in short.items() if len(found) == 1}
    names.update(full)
    return names


LISTED_SECONDS = 10
_listed: dict[int, tuple[float, str | None, list[NamespaceTree]]] = {}


def listed_tree(user_id: int | None) -> list[NamespaceTree]:
    """The remote catalogs of ``user_id``, kept ``LISTED_SECONDS`` for their connection to the remote as it is now:
    one notebook cell, and one question to the assistant, ask for them several times in a row. A tree read under
    another sign-in is never answered, and none is kept when the remote tells no connection. What a person may do is
    never decided from it: the remote is asked for the table, its facts and its keys each time."""
    if user_id is None or _remote is None:
        return []
    who = connection(user_id)
    held = _listed.get(user_id)
    if held is None or held[1] != who or time.monotonic() - held[0] >= LISTED_SECONDS:
        held = (time.monotonic(), who, _remote.tree(user_id))
        if who is not None:
            _listed[user_id] = held
    return held[2]


def kernel_namespaces(user_id: int, parent_id: int | None) -> list[NamespaceTree]:
    """The remote catalogs for a kernel (``parent_id`` ``None``), or the schemas of the one with id ``parent_id``."""
    listed = listed_tree(user_id)
    if parent_id is None:
        return listed
    return [schema for root in listed if root.id == parent_id for schema in root.children]


def kernel_tables(user_id: int, namespace_id: int) -> list[CatalogTableOut]:
    """The tables of remote namespace ``namespace_id`` for a kernel, each a view: a kernel holds no credential."""
    holders = (holder for root in listed_tree(user_id) for holder in (root, *root.children))
    return [
        table.model_copy(update={"table_type": "virtual"})
        for holder in holders
        if holder.id == namespace_id
        for table in holder.tables
    ]


def kernel_table(user_id: int, reference: str, namespace_id: int | None = None) -> CatalogTableOut | None:
    """The remote table a notebook cell names by ``reference``, as ``kernel_tables`` lists it; ``None`` when none.

    ``namespace_id`` is where a bare name is looked for; a qualified name names its own schema, as a local one does
    (``TableService.resolve_table``), since a kernel sends its default schema with every name."""
    name = plain_reference(reference)
    if namespace_id is not None and "." not in name:
        return next((table for table in kernel_tables(user_id, namespace_id) if table.name == name), None)
    found = _sql_names(listed_tree(user_id)).get(name)
    return found.model_copy(update={"table_type": "virtual"}) if found is not None else None


def kernel_schema(user_id: int, namespace_id: int) -> str | None:
    """The ``catalog.schema`` of remote schema ``namespace_id`` for a kernel; ``None`` when ``user_id``'s remote
    catalogs list no schema of that id."""
    return next(
        (
            f"{root.name}.{schema.name}"
            for root in listed_tree(user_id)
            for schema in root.children
            if schema.id == namespace_id
        ),
        None,
    )


def kernel_default_schema(user_id: int) -> int | None:
    """The remote catalog's default schema for ``user_id``'s kernel, as this core names it (a negative id); ``None``
    when it answers none."""
    answer = remote_answer(user_id, "/catalog/default-namespace-id")
    return -answer if type(answer) is int and answer > 0 else None


def scan_delta(
    target: CatalogStorageTarget,
    path: str,
    user_id: int | None,
    columns: Mapping[str, pl.DataType] | None = None,
    **kwargs,
) -> pl.LazyFrame:
    """A lazy scan of the Delta table at ``path`` on ``target``, its plan holding no secret."""
    own_scan = getattr(target, "scan_delta", None)
    if own_scan is not None:
        return own_scan(path, user_id, columns or {}, **kwargs)
    return pl.scan_delta(path, **kwargs, **target.scan_kwargs(user_id))
