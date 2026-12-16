"""Catalog reader and writer nodes."""

import json

import polars as pl

from flowfile_core.catalog import CatalogService, table_sources
from flowfile_core.catalog.delta_utils import (
    is_delta_table,
    is_legacy_parquet,
)
from flowfile_core.catalog.repository import SQLAlchemyCatalogRepository
from flowfile_core.catalog.services.external_catalogs import outside_read_refusal
from flowfile_core.catalog.services.tables import plain_table_folder
from flowfile_core.catalog.storage_backend import CatalogStorageTarget, _is_cloud_uri, resolve_for_table
from flowfile_core.configs.settings import FLOWFILE_COMPUTE_PROTOCOL
from flowfile_core.database.connection import get_db_context
from flowfile_core.flowfile.catalog_cdc import (
    make_cdc_commit_callback,
    resolve_change_window,
    resolve_consumer_key,
    stored_version,
)
from flowfile_core.flowfile.execution.context import current_context
from flowfile_core.flowfile.execution.protocol import ComputeBackend
from flowfile_core.flowfile.flow_data_engine.bounded import _deferred
from flowfile_core.flowfile.flow_data_engine.flow_data_engine import (
    FlowDataEngine,
)
from flowfile_core.flowfile.flow_data_engine.flow_file_column.main import FlowfileColumn
from flowfile_core.flowfile.flow_data_engine.flow_file_column.utils import cast_str_to_polars_type
from flowfile_core.flowfile.flow_graph._base import GraphMixinBase
from flowfile_core.flowfile.flow_graph.catalog_resolution import (
    _CDF_COLUMN_DTYPES,
    CatalogTableInfo,
    _outside_table_columns,
    _outside_table_ref,
    _record_outside_table,
    _resolve_catalog_sql_tables,
    _resolve_catalog_table_info,
    _resolve_virtual_table,
)
from flowfile_core.flowfile.flow_graph.catalog_write import (
    _handle_physical_table_write,
    _handle_virtual_table_write,
    _scd2_row_filter,
    _scd2_system_column_dtypes,
    refuse_catalog_cell_write,
)
from flowfile_core.flowfile.flow_graph.history import with_history_capture
from flowfile_core.flowfile.flow_node.flow_node import (
    FlowNode,
)
from flowfile_core.flowfile.sources.external_sources.sql_source.sql_source import (
    validate_sql_query,
)
from flowfile_core.notebook.lookup import metadata_lookup
from flowfile_core.schemas import input_schema
from flowfile_core.schemas.history_schema import (
    HistoryActionType,
)
from shared.delta_utils import (
    get_delta_head_version,
    scan_delta_changes,
)
from shared.storage_config import is_server_mode

PICK_REMOTE_TABLE = "No table on the hub is picked for this reader; pick one."


def unnamed_remote_table(settings: input_schema.NodeCatalogReader) -> str | None:
    """Why a remote reader cannot be read: it names no table by its qualified name; ``None`` when it does."""
    return None if settings.catalog_full_table_name else PICK_REMOTE_TABLE


def _filtered_frame(lf: pl.LazyFrame, row_filter: pl.Expr | None, backend: ComputeBackend | None) -> FlowDataEngine:
    """``lf`` under ``row_filter``; with a ``backend``, its schema read there with the plan held deferred."""
    plan = lf if row_filter is None else lf.filter(row_filter)
    if backend is None:
        return FlowDataEngine(plan)
    with _deferred(backend, plan) as ref:
        return FlowDataEngine(plan, schema=ref.schema)


def _scan_catalog_snapshot(snapshot: dict[str, str]) -> pl.LazyFrame:
    """Scan a worker snapshot already authorized and translated by the kernel client."""
    if snapshot["format"] == "ipc":
        return pl.scan_ipc(snapshot["path"])
    if snapshot["format"] == "delta":
        return pl.scan_delta(snapshot["path"])
    raise ValueError(f"Unsupported catalog snapshot format: {snapshot['format']!r}")


class CatalogBuildersMixin(GraphMixinBase):
    @with_history_capture(HistoryActionType.UPDATE_SETTINGS)
    def add_catalog_reader(self, node_catalog_reader: input_schema.NodeCatalogReader):
        """Adds a node that reads a table from the catalog.

        Resolves the catalog table by ID (or name + namespace) and reads
        the materialized Parquet file.  When ``sql_query`` is set, executes
        the SQL against all catalog Delta tables instead.
        """

        if table_sources.is_remote(node_catalog_reader.source):
            is_virtual_optimized = self._add_remote_table_reader(node_catalog_reader)
        elif node_catalog_reader.sql_query:
            is_virtual_optimized = self._add_catalog_sql_reader(node_catalog_reader)
        else:
            info = _resolve_catalog_table_info(node_catalog_reader)
            if info.kept_elsewhere is not None:
                is_virtual_optimized = self._add_outside_table_reader(node_catalog_reader, info)
            else:
                is_virtual_optimized = self._add_catalog_table_reader(node_catalog_reader, info)
        node_catalog_reader.is_virtual_optimized = is_virtual_optimized

    def _add_catalog_sql_reader(self, node_catalog_reader: input_schema.NodeCatalogReader) -> bool | None:
        """Execute a SQL query against all catalog tables (physical + virtual).

        With ``FLOWFILE_COMPUTE_PROTOCOL`` on, a virtual table whose producer flow runs is resolved on the reader's
        backend (placement's, in a run); with it off, on the flow's location.

        Returns:
            Whether all referenced virtual tables are optimized, or None if no virtual tables.
        """

        sql_code = node_catalog_reader.sql_query
        resolved = _resolve_catalog_sql_tables(
            node_catalog_reader.node_id, node_catalog_reader.user_id, sql_query=sql_code
        )
        table_paths = resolved.table_paths
        virtual_tables = resolved.virtual_tables
        table_namespaces = resolved.table_namespaces
        materialized_tables = resolved.materialized_tables or {}

        # Memoized per storage: one SQL query can join tables from catalogs with different storage.
        targets_by_name: dict[str, CatalogStorageTarget] = {}
        _targets: dict[tuple[bool, int | None], CatalogStorageTarget] = {}
        for _name, _path in table_paths.items():
            _ns = table_namespaces.get(_name)
            _key = (_is_cloud_uri(_path), _ns)
            if _key not in _targets:
                _targets[_key] = resolve_for_table(_path, _ns)
            targets_by_name[_name] = _targets[_key]

        def _func() -> FlowDataEngine:
            if not table_paths and not virtual_tables and not materialized_tables:
                raise ValueError("No catalog tables available to query")
            ctx = pl.SQLContext()
            for name, path in table_paths.items():
                scan_kwargs = targets_by_name[name].scan_kwargs(node_catalog_reader.user_id)
                ctx.register(name, pl.scan_delta(path, **scan_kwargs))
            for name, snapshot in materialized_tables.items():
                ctx.register(name, _scan_catalog_snapshot(snapshot))
            run_location = current_context(self).backend_id if FLOWFILE_COMPUTE_PROTOCOL else self.execution_location
            for name, (_, _, tid, _) in virtual_tables.items():
                ctx.register(
                    name,
                    _resolve_virtual_table(
                        tid,
                        node_logger=self.flow_logger.get_node_logger(node_catalog_reader.node_id),
                        run_location=run_location,
                        user_id=node_catalog_reader.user_id,
                    ),
                )
            return FlowDataEngine(ctx.execute(sql_code))

        # todo: There are quite some round-trips happening here because the Flowgraph tries to predict the schema.
        is_virtual_optimized: bool | None = None
        if virtual_tables:
            is_virtual_optimized = all(is_opt for is_opt, _, _, _ in virtual_tables.values())

        self.add_node_step(
            node_id=node_catalog_reader.node_id,
            function=_func,
            input_columns=[],
            node_type="catalog_reader",
            setting_input=node_catalog_reader,
        )
        node = self.get_node(node_catalog_reader.node_id)
        self.add_node_to_starting_list(node)

        try:
            validate_sql_query(sql_code)
        except Exception as e:
            node.results.errors = str(e)

        return is_virtual_optimized

    def _scan_stored_table(
        self,
        target: CatalogStorageTarget,
        path: str,
        user_id: int | None,
        row_filter: pl.Expr | None,
        columns: dict[str, pl.DataType] | None = None,
        **scan_kwargs,
    ) -> FlowDataEngine:
        """The read every reader of a table on object storage ends in, whichever catalog keeps the table: a lazy scan
        of ``path`` on ``target`` under ``row_filter``, its schema read on the reader's backend with the protocol on."""
        lf = table_sources.scan_delta(target, path, user_id, columns, **scan_kwargs)
        backend = current_context(self).backend if FLOWFILE_COMPUTE_PROTOCOL else None
        return _filtered_frame(lf, row_filter, backend)

    def _add_remote_table_reader(self, node_catalog_reader: input_schema.NodeCatalogReader) -> None:
        """Read a table a remote catalog keeps, named by its qualified name, on the storage target that catalog
        answers for the run.

        The table is looked up in its catalog by name once here, and its columns are the node's predicted schema; a
        catalog that does not answer leaves its message on the node, and the table is looked up again when the run
        reads it. A reader that names no table yet fails with ``unnamed_remote_table`` when it runs. The target is asked
        for when the node runs (``RemoteCatalog.table_target``), since its credential is the run's and short-lived, so
        outside a run the node cannot read. A change read takes the table's row and a target from the catalog when it
        runs (``table_sources.row_targets``) and its cursor from that catalog, as ``_read_table_changes`` reads one.
        """
        source = node_catalog_reader.source
        user_id = node_catalog_reader.user_id
        qualified_name = node_catalog_reader.catalog_full_table_name
        node_logger = self.flow_logger.get_node_logger(node_catalog_reader.node_id)
        designed: dict | None = None
        unread: str | None = unnamed_remote_table(node_catalog_reader)
        if unread is None:
            try:
                designed = table_sources.remote(source).table_named(user_id, qualified_name)
            except LookupError as e:
                unread = str(e)
        row_filter = _scd2_row_filter(None, node_catalog_reader.scd2_view, None, node_logger=node_logger)

        def _func() -> FlowDataEngine:
            unnamed = unnamed_remote_table(node_catalog_reader)
            if unnamed is not None:
                raise ValueError(unnamed)
            catalog = table_sources.remote(source)
            if designed is None and catalog.run_grant(self.catalog_run_id) is None:
                # Outside a run the catalog's own sentence, before a lookup it may refuse for another reason.
                catalog.table_target(None, user_id, "")
            table = designed or catalog.table_named(user_id, qualified_name)
            if node_catalog_reader.cdc_mode != "off":
                row = table_sources.table_row(None, -table["id"], user_id)
                [target] = table_sources.row_targets([row], user_id, "changes")
                facts = (row.id, row.name, row.file_path, row.cdc_enabled, row.cdc_enabled_version)
                return self._read_table_changes(node_catalog_reader, *facts, target)
            columns = {
                column["name"]: cast_str_to_polars_type(column["dtype"]) for column in table.get("schema_columns") or ()
            }
            path = table["file_path"]
            target = catalog.table_target(self.catalog_run_id, user_id, path)
            return self._scan_stored_table(target, path, user_id, row_filter, columns)

        def _schema_callback() -> list[FlowfileColumn]:
            feed = _CDF_COLUMN_DTYPES if node_catalog_reader.cdc_mode != "off" else ()
            return [
                FlowfileColumn.from_input(column_name=column["name"], data_type=column["dtype"])
                for column in designed["schema_columns"]
            ] + [FlowfileColumn.from_input(column_name=name, data_type=dtype) for name, dtype in feed]

        self.add_node_step(
            node_id=node_catalog_reader.node_id,
            function=_func,
            input_columns=[],
            node_type="catalog_reader",
            setting_input=node_catalog_reader,
            schema_callback=_schema_callback if designed is not None else None,
        )
        node = self.get_node(node_catalog_reader.node_id)
        self.add_node_to_starting_list(node)
        if unread is not None:
            node.results.errors = unread
        return None

    def _read_table_changes(
        self,
        settings: input_schema.NodeCatalogReader,
        table_id: int,
        table_name: str,
        table_path: str | None,
        cdc_enabled: bool,
        floor: int | None,
        target: CatalogStorageTarget,
    ) -> FlowDataEngine:
        """Read a table's change feed for this run, whichever catalog keeps it: the window from the cursor that
        catalog keeps, read on ``target``.

        Head and the cursor are resolved here, at execution time: the designer keeps one
        FlowGraph across runs, so a window pinned while wiring would go stale after the first
        one. Strict by design — an untracked table is an actionable error, never a silent
        full read.
        """
        if not cdc_enabled:
            raise ValueError(
                f"Change tracking is not enabled on '{table_name}'. Enable change tracking on "
                f"'{table_name}' first, then re-run."
            )
        if not table_path:
            raise ValueError(f"Catalog table '{table_name}' has no storage to read changes from")

        storage_options = target.storage_options or None
        head = get_delta_head_version(table_path, storage_options=storage_options)
        cursor_consumer: tuple[str, str | None] | None = None
        last_version: int | None = None
        if settings.cdc_mode == "since_last_run":
            elsewhere = table_sources.remote_of(table_id) is not None
            cursor_consumer = resolve_consumer_key(self, settings, elsewhere=elsewhere)
            last_version = stored_version(table_id, cursor_consumer[0], table_path, settings.user_id)
        starting_version = resolve_change_window(
            settings.cdc_mode,
            settings.cdc_from_version,
            settings.cdc_from_timestamp,
            head=head,
            floor=floor,
            path=table_path,
            storage_options=storage_options,
            last_version=last_version,
            cdc_start=settings.cdc_start,
        )

        lf = scan_delta_changes(
            table_path,
            starting_version,
            head,
            **target.scan_kwargs(settings.user_id),
            include_preimage=settings.cdc_include_preimage,
        )
        if cursor_consumer is not None:
            consumer_key, label = cursor_consumer
            self.get_node(settings.node_id)._on_flow_complete = make_cdc_commit_callback(
                table_id,
                consumer_key,
                head,
                settings.node_id,
                self.flow_logger,
                owner_id=settings.user_id,
                label=label,
                table_path=table_path,
            )
        self.flow_logger.get_node_logger(settings.node_id).info(
            f"Reading changes from '{table_name}' (v{starting_version}..v{head})"
        )
        return FlowDataEngine(lf)

    def _add_outside_table_reader(
        self, node_catalog_reader: input_schema.NodeCatalogReader, info: CatalogTableInfo
    ) -> None:
        """Read a table a catalog kept elsewhere keeps, named as a table of Flowfile's own (``catalog.schema.table``).

        Wiring asks that catalog nothing. The predicted columns are its description of the table, asked for no storage
        key, and only for someone with Use on the schema; in a notebook kernel they come with the lookup's answer.
        Once described or read, the table has its lineage row, which a save's read links find by name. The
        run builds what a cloud storage reader of the same table builds: a plan holding the table's
        ``IcebergTableRef`` only, whose keys are asked for where it runs. Change reads and a pinned version are refused
        with a sentence when the node runs.
        """
        reference = info.kept_elsewhere
        user_id = node_catalog_reader.user_id
        refusal = outside_read_refusal(
            reference.split(".", 1)[0],
            changes=node_catalog_reader.cdc_mode != "off",
            version=node_catalog_reader.delta_version is not None,
        )

        def _func() -> FlowDataEngine:
            if refusal is not None:
                raise ValueError(refusal)
            engine = FlowDataEngine.from_iceberg_table(
                _outside_table_ref(reference, user_id), flow_id=self.flow_id, node_id=node_catalog_reader.node_id
            )
            _record_outside_table(reference)
            # The row may be new, so the saved flow is named as its reader now rather than at the next save.
            self._add_outside_read_link(reference)
            return engine

        def _schema_callback() -> list[FlowfileColumn]:
            if not info.authorized:
                return []
            if info.schema_json is not None:
                return [
                    FlowfileColumn.from_input(column_name=entry["name"], data_type=entry["dtype"])
                    for entry in json.loads(info.schema_json)
                ]
            return [
                FlowfileColumn.create_from_polars_dtype(name, dtype)
                for name, dtype in _outside_table_columns(reference, user_id).items()
            ]

        self.add_node_step(
            node_id=node_catalog_reader.node_id,
            function=_func,
            input_columns=[],
            node_type="catalog_reader",
            setting_input=node_catalog_reader,
            schema_callback=_schema_callback,
        )
        self.add_node_to_starting_list(self.get_node(node_catalog_reader.node_id))
        return None

    def _add_catalog_table_reader(
        self, node_catalog_reader: input_schema.NodeCatalogReader, info: CatalogTableInfo | None = None
    ) -> bool | None:
        """Read a single table from the catalog (physical or virtual).

        With ``FLOWFILE_COMPUTE_PROTOCOL`` on, a table on object storage takes its schema from the reader's backend
        (its plan held there deferred while the schema is read), so that backend resolves the plan's connection.
        Every other read here resolves its schema in core. A virtual table whose producer flow runs is resolved on
        the reader's backend with the flag on, on the flow's location with it off.

        Returns:
            Whether the virtual table is optimized, or None if not a virtual table.
        """

        if info is None:
            info = _resolve_catalog_table_info(node_catalog_reader)

        # Back-fill the id from a name-only reference; the form and read lineage key on catalog_table_id.
        if node_catalog_reader.catalog_table_id is None and info.table_id is not None:
            node_catalog_reader.catalog_table_id = info.table_id
            if node_catalog_reader.catalog_namespace_id is None:
                node_catalog_reader.catalog_namespace_id = info.namespace_id
            if node_catalog_reader.catalog_table_name is None:
                node_catalog_reader.catalog_table_name = info.table_name

        is_virtual_optimized: bool | None = info.is_optimized if info.table_type == "virtual" else None

        resolved_path = info.file_path
        delta_version = node_catalog_reader.delta_version
        _table_type = info.table_type
        _catalog_table_id = node_catalog_reader.catalog_table_id
        _authorized = info.authorized
        _user_id = node_catalog_reader.user_id

        # Resolve storage once at wiring time; local tables don't touch the DB.
        _reader_target = resolve_for_table(resolved_path, info.namespace_id or node_catalog_reader.catalog_namespace_id)

        _scd2_filter = _scd2_row_filter(
            info.scd2_config,
            node_catalog_reader.scd2_view,
            node_catalog_reader.scd2_as_of,
            node_logger=self.flow_logger.get_node_logger(node_catalog_reader.node_id),
        )

        _cdc_mode = node_catalog_reader.cdc_mode
        _table_schema_json = info.schema_json
        if _cdc_mode != "off":
            if _table_type == "virtual":
                raise ValueError("Change tracking is not available for virtual catalog tables")
            if resolved_path and not _is_cloud_uri(resolved_path) and is_legacy_parquet(resolved_path):
                raise ValueError("Change tracking is not available for legacy parquet catalog tables")

        def _apply_scd2_filter(lf: pl.LazyFrame, backend: ComputeBackend | None = None) -> FlowDataEngine:
            return _filtered_frame(lf, _scd2_filter, backend)

        def _resolve_table_row(db):
            repo = SQLAlchemyCatalogRepository(db)
            table = repo.get_table_fresh(_catalog_table_id) if _catalog_table_id else None
            if table is not None:
                return table
            reference = node_catalog_reader.catalog_full_table_name or node_catalog_reader.catalog_table_name
            if not reference:
                return None
            return CatalogService(repo).resolve_table(
                reference, default_namespace_id=node_catalog_reader.catalog_namespace_id
            )

        def _read_changes() -> FlowDataEngine:
            """Read the table's change feed for this run, the row resolved at execution time."""
            if metadata_lookup.get() is not None:
                if _cdc_mode == "since_last_run":
                    raise ValueError(
                        "Saved change cursors are not supported in notebook cells; "
                        "pass a commit version or timestamp as changes_since instead."
                    )
                current = _resolve_catalog_table_info(node_catalog_reader)
                if not current.authorized:
                    raise PermissionError("Not authorized to read this catalog table's changes")
                return self._read_table_changes(
                    node_catalog_reader,
                    current.table_id,
                    current.table_name,
                    current.file_path,
                    current.cdc_enabled,
                    current.cdc_enabled_version,
                    _reader_target,
                )
            with get_db_context() as db:
                table = _resolve_table_row(db)
                if table is None:
                    raise ValueError("Catalog table could not be resolved — no change feed to read")
                row = (table.id, table.name, table.file_path, table.cdc_enabled, table.cdc_enabled_version)
            return self._read_table_changes(node_catalog_reader, *row, _reader_target)

        def _stored_schema_columns() -> list[FlowfileColumn]:
            return [
                FlowfileColumn.from_input(column_name=entry["name"], data_type=entry["dtype"])
                for entry in json.loads(_table_schema_json or "[]")
            ]

        def _cdc_schema_callback() -> list[FlowfileColumn]:
            """Predicted schema of a change read: the table's own columns plus the three feed columns."""
            columns = _stored_schema_columns()
            columns.extend(
                FlowfileColumn.from_input(column_name=name, data_type=dtype) for name, dtype in _CDF_COLUMN_DTYPES
            )
            return columns

        def _virtual_schema_callback() -> list[FlowfileColumn]:
            """Predicted schema of a virtual table from its stored catalog metadata, without running its producer."""
            return _stored_schema_columns()

        has_stored_virtual_schema = False
        if _table_type == "virtual" and _authorized and _table_schema_json:
            try:
                parsed_schema = json.loads(_table_schema_json)
                has_stored_virtual_schema = isinstance(parsed_schema, list) and bool(parsed_schema)
            except (TypeError, ValueError):
                has_stored_virtual_schema = False

        def _func() -> FlowDataEngine:
            if not _authorized:
                raise PermissionError(
                    f"Not authorized to read the catalog table for node {node_catalog_reader.node_id}"
                )
            if _cdc_mode != "off":
                return _read_changes()
            if _table_type == "virtual":
                if info.materialized is not None:
                    return FlowDataEngine(_scan_catalog_snapshot(info.materialized))
                return FlowDataEngine(
                    _resolve_virtual_table(
                        _catalog_table_id,
                        node_logger=self.flow_logger.get_node_logger(node_catalog_reader.node_id),
                        run_location=(
                            current_context(self).backend_id if FLOWFILE_COMPUTE_PROTOCOL else self.execution_location
                        ),
                        user_id=_user_id,
                    )
                )

            if not resolved_path:
                raise ValueError("Catalog table could not be resolved — no file path found")
            scan_kwargs = {}
            if delta_version is not None:
                scan_kwargs["version"] = delta_version
            if _is_cloud_uri(resolved_path):
                # Cloud catalog table: scan directly (stays lazy ⇒ no collect in core).
                return self._scan_stored_table(_reader_target, resolved_path, _user_id, _scd2_filter, **scan_kwargs)
            if is_server_mode():
                plain_table_folder(resolved_path)
            if is_delta_table(resolved_path):
                return _apply_scd2_filter(pl.scan_delta(resolved_path, **scan_kwargs))
            return _apply_scd2_filter(pl.scan_parquet(resolved_path))

        self.add_node_step(
            node_id=node_catalog_reader.node_id,
            function=_func,
            input_columns=[],
            node_type="catalog_reader",
            setting_input=node_catalog_reader,
            schema_callback=(
                _cdc_schema_callback
                if _cdc_mode != "off"
                else _virtual_schema_callback
                if has_stored_virtual_schema
                else None
            ),
        )
        node = self.get_node(node_catalog_reader.node_id)
        self.add_node_to_starting_list(node)
        return is_virtual_optimized

    @with_history_capture(HistoryActionType.UPDATE_SETTINGS)
    def add_catalog_writer(self, node_catalog_writer: input_schema.NodeCatalogWriter):
        """Adds a node that writes its input to the catalog as a Delta table or virtual table."""

        def _func(df: FlowDataEngine) -> FlowDataEngine:
            refuse_catalog_cell_write()
            settings = node_catalog_writer.catalog_write_settings
            if not settings.table_name:
                raise ValueError("Catalog writer requires a table name")
            if settings.write_mode == "virtual":
                return _handle_virtual_table_write(self, node_catalog_writer, df)
            return _handle_physical_table_write(self, node_catalog_writer, df)

        def schema_callback():
            input_node: FlowNode = self.get_node(node_catalog_writer.node_id).node_inputs.main_inputs[0]
            schema = input_node.schema
            settings = node_catalog_writer.catalog_write_settings
            if settings.write_mode != "scd2":
                return schema
            # SCD2 adds four generated columns; a name already upstream is left out (the write rejects it anyway).
            upstream = {c.column_name for c in schema}
            generated = _scd2_system_column_dtypes(settings.scd2 or input_schema.Scd2Settings())
            return [
                *schema,
                *(
                    FlowfileColumn.create_from_polars_dtype(name, dtype)
                    for name, dtype in generated.items()
                    if name not in upstream
                ),
            ]

        input_node_id = node_catalog_writer.depending_on_id if hasattr(node_catalog_writer, "depending_on_id") else None
        self.add_node_step(
            node_id=node_catalog_writer.node_id,
            function=_func,
            input_columns=[],
            node_type="catalog_writer",
            setting_input=node_catalog_writer,
            schema_callback=schema_callback,
            input_node_ids=[input_node_id],
        )
