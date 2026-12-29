"""SQL execution against catalog tables and ``save_sql_query_as_flow``."""

from __future__ import annotations

import json
import logging
import time
from typing import TYPE_CHECKING

import polars as pl

from flowfile_core.catalog.constants import (
    DEFAULT_SQL_MAX_ROWS,
    SAVED_FLOW_NODE_X,
    SAVED_FLOW_NODE_Y_BASE,
    SAVED_FLOW_NODE_Y_STEP,
    SAVED_FLOW_SQL_NODE_X,
    SAVED_FLOW_SQL_NODE_Y,
)
from flowfile_core.catalog.exceptions import FlowNotFoundError, TableNotFoundError
from flowfile_core.catalog.repository import CatalogRepository
from flowfile_core.catalog.services.flows import FlowRegistrationService
from flowfile_core.catalog.text_utils import (
    friendly_relation_error,
    is_table_reference,
    rewrite_qualified_references,
)
from flowfile_core.flowfile.execution import registry
from flowfile_core.flowfile.execution.context import current_context
from flowfile_core.flowfile.execution.errors import ComputeError
from flowfile_core.flowfile.flow_data_engine.bounded import count_rows, head_rows
from flowfile_core.flowfile.flow_data_engine.subprocess_operations.subprocess_operations import (
    trigger_resolve_virtual_table,
)
from flowfile_core.schemas.catalog_schema import SqlQueryResult
from shared import storage_config
from shared._version import get_version
from shared.delta_utils import make_json_safe
from shared.dtype_utils import dtype_text
from shared.storage_config import storage

if TYPE_CHECKING:
    from flowfile_core.catalog.services.virtual_tables import VirtualTableService

logger = logging.getLogger(__name__)

SAMPLE_ROWS = 10_000
"""The most rows a backend hands back in one bounded read (the worker's ``SAMPLE_ROWS_CAP``)."""


class SqlService:
    """Owns ad-hoc SQL execution and ``save_sql_query_as_flow``."""

    def __init__(self, repo: CatalogRepository, flows: FlowRegistrationService) -> None:
        self.repo = repo
        self._flows = flows
        self._virtual_tables: VirtualTableService | None = None
        self._facade = None  # set by CatalogService.__init__ via bind_facade()

    def bind(self, *, virtual_tables: VirtualTableService) -> None:
        """Late-bind VirtualTableService to break the SqlService↔VirtualTableService cycle."""
        self._virtual_tables = virtual_tables

    def bind_facade(self, facade) -> None:
        """Late-bind the facade so test monkeypatches on
        ``CatalogService.resolve_virtual_flow_table`` flow through this service."""
        self._facade = facade

    def _require_virtual_tables(self) -> VirtualTableService:
        if self._virtual_tables is None:
            raise RuntimeError("SqlService.bind(virtual_tables=...) was not called")
        return self._virtual_tables

    def _resolve_virtual_flow_table_via_facade(self, table_id: int, *, user_id: int | None, run_location: str):
        """Route resolution through the facade if present so tests that
        patch ``CatalogService.resolve_virtual_flow_table`` (or set it
        on the instance) see the spy fire."""
        if self._facade is not None:
            return self._facade.resolve_virtual_flow_table(table_id, user_id=user_id, run_location=run_location)
        return self._require_virtual_tables().resolve_virtual_flow_table(
            table_id, user_id=user_id, run_location=run_location
        )

    def execute_sql_query(
        self,
        query: str,
        max_rows: int = DEFAULT_SQL_MAX_ROWS,
        user_id: int | None = None,
        accessible_table_ids: set[int] | None = None,
    ) -> SqlQueryResult:
        """Execute a SQL query against catalog tables (physical + virtual) via the worker.

        ``accessible_table_ids`` (multi-user mode) restricts the registered tables
        to those the user may read. A query that names tables on object storage, this catalog's or a
        remote catalog's, is read as a plan on the default backend instead (``_read_plan``).
        """
        from flowfile_core.flowfile.sources.external_sources.sql_source.sql_source import (
            UnsafeSQLError,
            validate_sql_query,
        )

        try:
            validate_sql_query(query)
        except UnsafeSQLError as e:
            return SqlQueryResult(error=str(e))

        virtual_tables = self._require_virtual_tables()
        delta_map, virtual_map = virtual_tables.resolve_all_queryable_tables(accessible_table_ids)
        queryable = {*delta_map, *virtual_map}

        started = time.perf_counter()
        try:
            planned = virtual_tables.object_storage_plan(query, user_id, queryable, accessible_table_ids)
            if planned is not None:
                return self._read_plan(*planned, max_rows, started)
        except (ValueError, ComputeError, pl.exceptions.PolarsError) as e:
            return SqlQueryResult(error=friendly_relation_error(str(e), query))

        if not delta_map and not virtual_map:
            return SqlQueryResult(error="No catalog tables available")

        query = rewrite_qualified_references(query, queryable)
        referenced_virtuals = {vname for vname in virtual_map if is_table_reference(vname, query)}

        virtual_refs: dict[str, str] = {}
        ipc_path_by_id: dict[int, str] = {}
        for vname in referenced_virtuals:
            vid = virtual_map[vname]
            if vid not in ipc_path_by_id:
                # The query needs this virtual: fail with a clear reason, not the worker's "relation not found".
                try:
                    ipc_path = self._materialise_virtual_for_sql(vid, user_id)
                except Exception as e:
                    missing_source = isinstance(e, FileNotFoundError | FlowNotFoundError | TableNotFoundError)
                    logger.warning(
                        "Could not resolve virtual table %r for SQL: %s", vname, e, exc_info=not missing_source
                    )
                    reason = "its source flow is missing" if missing_source else "its source flow failed to run"
                    return SqlQueryResult(
                        error=f"Virtual table '{vname}' could not be resolved — {reason}. "
                        f"See the server logs for details."
                    )
                ipc_path_by_id[vid] = ipc_path
            virtual_refs[vname] = ipc_path_by_id[vid]

        # Looked up on the module so tests' monkeypatches of ``trigger_sql_query`` apply.
        from flowfile_core.catalog import service as _service_module

        try:
            result = _service_module.trigger_sql_query(
                query, delta_map, max_rows, virtual_refs=virtual_refs or None, worker_url=registry.worker_url()
            )
        except RuntimeError as e:
            return SqlQueryResult(error=friendly_relation_error(str(e), query))
        if result.get("error"):
            result["error"] = friendly_relation_error(result["error"], query)
        return SqlQueryResult(**result)

    @staticmethod
    def _read_plan(plan: pl.LazyFrame, used_tables: list[str], max_rows: int, started: float) -> SqlQueryResult:
        """The rows of ``plan`` as the worker's SQL route answers them, read on the current context's backend: at
        most ``max_rows`` rows and never more than one bounded read gives (``SAMPLE_ROWS``), and the count of all of
        them only when the read came back full."""
        backend = current_context().backend
        limit = min(max_rows, SAMPLE_ROWS)
        frame = pl.from_arrow(head_rows(backend, plan, limit))
        total_rows = frame.height if frame.height < limit else count_rows(backend, plan)
        return SqlQueryResult(
            columns=frame.columns,
            dtypes=[dtype_text(dtype) for dtype in frame.dtypes],
            rows=[[make_json_safe(value) for value in row] for row in frame.rows()],
            total_rows=total_rows,
            truncated=total_rows > frame.height,
            execution_time_ms=(time.perf_counter() - started) * 1000,
            used_tables=used_tables,
        )

    def _materialise_virtual_for_sql(self, virtual_id: int, user_id: int | None) -> str:
        """Resolve a virtual table to an IPC path for the SQL worker call."""
        lazy_frame = self._resolve_virtual_flow_table_via_facade(virtual_id, user_id=user_id, run_location="remote")
        # Post-resolution read: resolution may have re-stamped source_table_versions.
        versions_hash = self._require_virtual_tables().fresh_versions_hash(virtual_id)
        result = trigger_resolve_virtual_table(
            virtual_id, lazy_frame.serialize(), versions_hash, worker_url=registry.worker_url()
        )
        return result["ipc_path"]

    def sql_query_flow_data(
        self,
        query: str,
        name: str,
        namespace_id: int | None = None,
        description: str | None = None,
        used_tables: list[str] | None = None,
        accessible_table_ids: set[int] | None = None,
        readers: list[dict] | None = None,
    ) -> dict:
        """The flow JSON ``save_sql_query_as_flow`` saves: catalog_reader nodes (one per used table) connected to a
        single sql_query node, built and not saved.

        ``accessible_table_ids`` (multi-user mode) restricts the embedded reader
        nodes to tables the caller may read; references to other tables are
        dropped so the flow can't read data the user has no access to.

        ``readers`` are the reader nodes' settings, given in place of ``used_tables`` for tables this catalog
        does not keep, which no name finds here: a remote catalog's, by their qualified names.
        """
        from flowfile_core.flowfile.utils import create_unique_id

        if readers is None:
            readers = [self._reader_of(name, namespace_id, accessible_table_ids) for name in used_tables or []]
        flow_id = create_unique_id()

        nodes = []
        reader_node_ids = []

        for i, reader in enumerate(readers):
            if reader is None:
                continue
            node_id = i + 1
            reader_node_ids.append(node_id)
            nodes.append(
                {
                    "id": node_id,
                    "type": "catalog_reader",
                    "is_start_node": True,
                    "x_position": SAVED_FLOW_NODE_X,
                    "y_position": SAVED_FLOW_NODE_Y_BASE + i * SAVED_FLOW_NODE_Y_STEP,
                    "input_ids": [],
                    "outputs": [len(readers) + 1],
                    "setting_input": reader,
                }
            )

        sql_node_id = len(readers) + 1
        nodes.append(
            {
                "id": sql_node_id,
                "type": "sql_query",
                "is_start_node": len(reader_node_ids) == 0,
                "x_position": SAVED_FLOW_SQL_NODE_X,
                "y_position": SAVED_FLOW_SQL_NODE_Y,
                "input_ids": reader_node_ids,
                "outputs": [],
                "setting_input": {
                    "sql_query_input": {"sql_code": query},
                },
            }
        )

        flow_data = {
            "flowfile_version": get_version(),
            "flowfile_id": flow_id,
            "flowfile_name": name,
            "flowfile_settings": {
                "flow_id": flow_id,
                "name": name,
                "description": description or "",
                "execution_mode": "Performance",
            },
            "nodes": nodes,
        }
        return flow_data

    def _reader_of(self, table_name: str, namespace_id: int | None, accessible: set[int] | None) -> dict | None:
        """The reader settings of this catalog's table ``table_name``; ``None`` for none, or one not ``accessible``."""
        table = self.repo.get_table_by_name(table_name, namespace_id)
        if table is None or (accessible is not None and table.id not in accessible):
            return None
        return {"catalog_table_id": table.id, "catalog_table_name": table.name}

    def save_sql_query_as_flow(
        self,
        query: str,
        name: str,
        owner_id: int,
        namespace_id: int | None = None,
        description: str | None = None,
        used_tables: list[str] | None = None,
        accessible_table_ids: set[int] | None = None,
    ) -> int:
        """Create a registered flow from a SQL query: :meth:`sql_query_flow_data` saved and registered.
        Returns the registration ID."""
        flow_data = self.sql_query_flow_data(query, name, namespace_id, description, used_tables, accessible_table_ids)
        flow_id = flow_data["flowfile_id"]

        # A server keeps the saved flow where it may run it; a desktop keeps the folder it always used.
        on_server = storage_config.is_server_mode()
        flows_dir = storage.flows_directory if on_server else storage.user_data_directory / "flows"
        flows_dir.mkdir(parents=True, exist_ok=True)
        flow_path = flows_dir / f"{name.replace(' ', '_')}_{flow_id}.json"
        flow_path.write_text(json.dumps(flow_data, indent=2), encoding="utf-8")

        flow = self._flows.register_flow(
            name=name,
            flow_path=str(flow_path),
            owner_id=owner_id,
            namespace_id=namespace_id,
            description=description,
        )
        return flow.id
