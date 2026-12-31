"""Typed reference objects for the Flowfile catalog hierarchy.

The catalog backend is a 2-level Unity-style hierarchy: ``catalog`` (level 0)
contains ``schema`` (level 1) namespaces, and tables live under schemas.
Identifying a namespace requires the database autoincrement ``id``, which is
not user-friendly: developers know catalog and schema names, not opaque IDs.

This module exposes :class:`CatalogReference`, :class:`SchemaReference`, and
:class:`TableReference` as validated, hashable handles. Constructing a
:class:`CatalogReference` or :class:`SchemaReference` resolves the name against
the backend (with optional auto-create) and stores the resolved ``id`` once;
:meth:`SchemaReference.get_table_ref` resolves a table name and returns a
:class:`TableReference` storing the snapshot metadata. Pass a schema reference
to :func:`flowfile_frame.read_catalog_table` (and friends) via ``schema=...``
instead of remembering namespace IDs.

Example
-------
>>> import flowfile_frame as ff
>>> catalog = ff.CatalogReference("sales", auto_create=True)
>>> schema = catalog.schema("raw", auto_create=True)
>>> schema.write_table(df, "orders", write_mode="overwrite")
>>> schema.read_table("orders")  # FlowFrame
"""

from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING, Literal, TypeAlias

import polars as pl

from flowfile_core.catalog import (
    CatalogService,
    NamespaceExistsError,
    SQLAlchemyCatalogRepository,
)
from flowfile_core.database.connection import get_db_context
from flowfile_frame import _metadata
from flowfile_frame._identity import current_user_id
from flowfile_frame._metadata import Namespace
from flowfile_frame.notebook import refuse

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

    from flowfile_core.flowfile.flow_graph import FlowGraph
    from flowfile_core.schemas.catalog_schema import CatalogTableOut
    from flowfile_frame.flow_frame import FlowFrame
    from flowfile_frame.run_flow import FlowRef

WriteMode: TypeAlias = Literal["overwrite", "error", "append", "upsert", "update", "delete", "scd2", "virtual"]


def _get_current_user_id() -> int:
    """User id used for ownership (matches catalog.py); see ``_identity.current_user_id``."""
    return current_user_id()


def _get_service(db: Session) -> CatalogService:
    return CatalogService(SQLAlchemyCatalogRepository(db))


def _reject_dot(name: str, kind: str) -> None:
    if "." in name:
        raise ValueError(f"{kind} name '{name}' cannot contain '.'")


class CatalogReference:
    """Validated handle to a level-0 catalog namespace.

    Constructing a ``CatalogReference`` performs a database lookup: the
    catalog must already exist, or ``auto_create=True`` must be passed. The
    resolved ``id`` is captured at construction time; later operations on the
    reference do not re-validate. If the underlying namespace is deleted
    after construction, subsequent calls (e.g. :meth:`list_schemas`) will
    raise :class:`flowfile_core.catalog.NamespaceNotFoundError`.

    Attributes
    ----------
    name:
        Catalog name as stored in the backend.
    id:
        Database-internal autoincrement id. Stable within a single deployment
        but not portable across environments. Pass via ``schema=`` keyword to
        functions like :func:`flowfile_frame.read_catalog_table` instead of
        using this directly.

    Parameters
    ----------
    name:
        Catalog name. Must not contain ``.`` (reserved for fully-qualified
        references).
    auto_create:
        When ``True``, create the catalog if it does not exist. When
        ``False`` (default), raise
        :class:`flowfile_core.catalog.NamespaceNotFoundError` if missing.
    description:
        Optional description, applied only when the catalog is created.

    Raises
    ------
    flowfile_core.catalog.NamespaceNotFoundError
        Catalog does not exist and ``auto_create`` is ``False``.
    """

    __slots__ = ("name", "id")

    name: str
    id: int

    def __init__(
        self,
        name: str,
        *,
        auto_create: bool = False,
        description: str | None = None,
    ) -> None:
        _reject_dot(name, "Catalog")
        ns = _resolve_catalog(name, auto_create=auto_create, description=description)
        object.__setattr__(self, "name", ns.name)
        object.__setattr__(self, "id", ns.id)

    @classmethod
    def _from_namespace(cls, ns: Namespace) -> CatalogReference:
        instance = object.__new__(cls)
        object.__setattr__(instance, "name", ns.name)
        object.__setattr__(instance, "id", ns.id)
        return instance

    def __setattr__(self, key: str, value: object) -> None:
        raise AttributeError(f"{type(self).__name__} is immutable")

    def __delattr__(self, key: str) -> None:
        raise AttributeError(f"{type(self).__name__} is immutable")

    def __repr__(self) -> str:
        return f"CatalogReference(name={self.name!r}, id={self.id})"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, CatalogReference):
            return NotImplemented
        return self.id == other.id and self.name == other.name

    def __hash__(self) -> int:
        return hash(("CatalogReference", self.id))

    def __getstate__(self) -> tuple[str, int]:
        return (self.name, self.id)

    def __setstate__(self, state: tuple[str, int]) -> None:
        object.__setattr__(self, "name", state[0])
        object.__setattr__(self, "id", state[1])

    def schema(
        self,
        name: str,
        *,
        auto_create: bool = False,
        description: str | None = None,
    ) -> SchemaReference:
        """Return a :class:`SchemaReference` for a child schema of this catalog.

        Parameters
        ----------
        name:
            Schema name. Must not contain ``.``.
        auto_create:
            When ``True``, create the schema if it does not exist.
        description:
            Optional description, applied only when the schema is created.
        """
        return SchemaReference(self, name, auto_create=auto_create, description=description)

    def get_schema(
        self,
        name: str,
        *,
        auto_create: bool = False,
        description: str | None = None,
    ) -> SchemaReference:
        """Alias of :meth:`schema`, named like ``flowfile_ctx.get_catalog(...).get_schema(...)``."""
        return self.schema(name, auto_create=auto_create, description=description)

    def list_schemas(self) -> list[SchemaReference]:
        """Return all schemas (level-1 namespaces) under this catalog."""
        return [SchemaReference._from_namespace(self, ns) for ns in _metadata.namespaces(self.id)]

    def list_tables(self) -> list[CatalogTableOut]:
        """Return tables across every schema in this catalog (flat list).

        Each row's ``namespace_id`` identifies which schema it belongs to.
        Use :meth:`SchemaReference.list_tables` for a single-schema view.
        """
        tables: list[CatalogTableOut] = []
        for schema in _metadata.namespaces(self.id):
            tables.extend(_metadata.tables(schema.id))
        return tables


class SchemaReference:
    """Validated handle to a level-1 schema namespace.

    Constructing a ``SchemaReference`` performs a database lookup against the
    parent catalog: the schema must already exist under that catalog, or
    ``auto_create=True`` must be passed. The resolved ``id`` is captured
    once; later operations do not re-validate.

    Attributes
    ----------
    catalog:
        The parent :class:`CatalogReference`.
    name:
        Schema name as stored in the backend.
    id:
        Database-internal autoincrement id. Equivalent to the legacy
        ``namespace_id`` parameter.

    Parameters
    ----------
    catalog:
        Parent catalog reference. The schema is created or looked up under
        this catalog's ``id``.
    name:
        Schema name. Must not contain ``.``.
    auto_create:
        When ``True``, create the schema if it does not exist.
    description:
        Optional description, applied only when the schema is created.

    Raises
    ------
    flowfile_core.catalog.NamespaceNotFoundError
        Schema does not exist under the catalog and ``auto_create`` is
        ``False``.
    """

    __slots__ = ("catalog", "name", "id")

    catalog: CatalogReference
    name: str
    id: int

    def __init__(
        self,
        catalog: CatalogReference,
        name: str,
        *,
        auto_create: bool = False,
        description: str | None = None,
    ) -> None:
        _reject_dot(name, "Schema")
        ns = _resolve_schema(catalog, name, auto_create=auto_create, description=description)
        object.__setattr__(self, "catalog", catalog)
        object.__setattr__(self, "name", ns.name)
        object.__setattr__(self, "id", ns.id)

    @classmethod
    def _from_namespace(cls, catalog: CatalogReference, ns: Namespace) -> SchemaReference:
        instance = object.__new__(cls)
        object.__setattr__(instance, "catalog", catalog)
        object.__setattr__(instance, "name", ns.name)
        object.__setattr__(instance, "id", ns.id)
        return instance

    def __setattr__(self, key: str, value: object) -> None:
        raise AttributeError(f"{type(self).__name__} is immutable")

    def __delattr__(self, key: str) -> None:
        raise AttributeError(f"{type(self).__name__} is immutable")

    def __repr__(self) -> str:
        return f"SchemaReference(catalog={self.catalog.name!r}, name={self.name!r}, id={self.id})"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, SchemaReference):
            return NotImplemented
        return self.id == other.id and self.catalog == other.catalog

    def __hash__(self) -> int:
        return hash(("SchemaReference", self.id))

    def __getstate__(self) -> tuple[CatalogReference, str, int]:
        return (self.catalog, self.name, self.id)

    def __setstate__(self, state: tuple[CatalogReference, str, int]) -> None:
        object.__setattr__(self, "catalog", state[0])
        object.__setattr__(self, "name", state[1])
        object.__setattr__(self, "id", state[2])

    def list_tables(self) -> list[CatalogTableOut]:
        """Return the tables in this schema.

        For a schema of a catalog kept elsewhere, the tables that catalog has now.
        """
        return _metadata.tables(self.id)

    def get_table_ref(self, name: str) -> TableReference:
        """Return a handle for the table ``name`` in this schema.

        A name that is not registered yet still returns a handle with ``id=None``,
        the same as ``flowfile_ctx``'s ``SchemaRef.get_table_ref``.
        :meth:`TableReference.write` creates it; :meth:`TableReference.exists`
        stays false on this handle until :meth:`TableReference.refresh`.
        """
        return self._get_table_ref(name)

    def _get_table_ref(self, name: str, *, fresh: bool = False) -> TableReference:
        _reject_dot(name, "Table")
        rows = _metadata.tables(self.id, fresh=True) if fresh else self.list_tables()
        for table in rows:
            if table.name == name:
                return TableReference._from_row(self, table)
        return TableReference(self, name)

    def get_flow(self, name: str) -> FlowRef:
        """Return the flow registered under ``name`` in this schema.

        Raises ``NativeNodeError`` when there is none or the name is registered twice, chained from
        :class:`flowfile_core.catalog.FlowNotFoundError` or :class:`flowfile_core.catalog.AmbiguousFlowError`.
        Equivalent to ``flowfile_frame.flow_ref(self, name)``.
        """
        from flowfile_frame.run_flow import flow_ref

        return flow_ref(self, name)

    def list_flows(self) -> list[FlowRef]:
        """Return the flows registered in this schema, by name."""
        from flowfile_frame.run_flow import _list_flow_refs

        return _list_flow_refs(self)

    def register_flow(
        self,
        flow_or_frame: FlowGraph | FlowFrame,
        *,
        name: str,
        overwrite: bool = False,
        description: str | None = None,
    ) -> FlowRef:
        """Save a flow and register it in this schema under ``name``.

        Equivalent to ``flowfile_frame.register_flow(flow_or_frame, name=name, schema=self)``;
        ``description`` sets the flow's description first, ``None`` leaves it alone.
        """
        from flowfile_frame.run_flow import register_flow

        return register_flow(flow_or_frame, name=name, schema=self, overwrite=overwrite, description=description)

    def read_table(
        self,
        name: str,
        *,
        delta_version: int | None = None,
        scd2_view: Literal["active", "all", "active_at"] | None = None,
        scd2_as_of: str | datetime | None = None,
        changes_since: int | str | datetime | None = None,
        changes_consumer: str | None = None,
        changes_start: Literal["now", "beginning"] = "now",
        include_change_preimage: bool = False,
        description: str | None = None,
        flow_graph: FlowGraph | None = None,
    ) -> FlowFrame:
        """Read a table from this schema as a :class:`FlowFrame`.

        Equivalent to
        ``flowfile_frame.read_catalog_table(name, schema=self, ...)``.
        """
        from flowfile_frame.catalog import read_catalog_table

        return read_catalog_table(
            name,
            schema=self,
            delta_version=delta_version,
            scd2_view=scd2_view,
            scd2_as_of=scd2_as_of,
            changes_since=changes_since,
            changes_consumer=changes_consumer,
            changes_start=changes_start,
            include_change_preimage=include_change_preimage,
            description=description,
            flow_graph=flow_graph,
        )

    def read_catalog_table(
        self,
        name: str,
        *,
        delta_version: int | None = None,
        scd2_view: Literal["active", "all", "active_at"] | None = None,
        scd2_as_of: str | datetime | None = None,
        changes_since: int | str | datetime | None = None,
        changes_consumer: str | None = None,
        changes_start: Literal["now", "beginning"] = "now",
        include_change_preimage: bool = False,
        description: str | None = None,
        flow_graph: FlowGraph | None = None,
    ) -> FlowFrame:
        """Read a table from this schema as a :class:`FlowFrame`; an alias of :meth:`read_table`.

        Named after ``flowfile_frame.read_catalog_table``, like ``flowfile_ctx``'s
        ``SchemaRef.read_catalog_table``.
        """
        return self.read_table(
            name,
            delta_version=delta_version,
            scd2_view=scd2_view,
            scd2_as_of=scd2_as_of,
            changes_since=changes_since,
            changes_consumer=changes_consumer,
            changes_start=changes_start,
            include_change_preimage=include_change_preimage,
            description=description,
            flow_graph=flow_graph,
        )

    def write_table(
        self,
        df: FlowFrame,
        name: str,
        *,
        write_mode: WriteMode = "overwrite",
        merge_keys: list[str] | None = None,
        partition_by: list[str] | None = None,
        scd2_compare_columns: list[str] | None = None,
        scd2_full_snapshot: bool = False,
        scd2_surrogate_key_column: str = "sk",
        scd2_valid_from_column: str = "valid_from",
        scd2_valid_to_column: str = "valid_to",
        scd2_is_current_column: str = "is_current",
        scd2_partition_on_current: bool = True,
        scd2_output_mode: Literal["input", "changed", "current"] = "input",
        track_changes: bool = False,
        description: str | None = None,
    ) -> FlowFrame:
        """Write a :class:`FlowFrame` to a table in this schema.

        Returns the written frame; an ``scd2`` write carries the four generated columns, selected
        by *scd2_output_mode* (see :meth:`FlowFrame.write_catalog_table`).
        """
        return df.write_catalog_table(
            table_name=name,
            schema=self,
            write_mode=write_mode,
            merge_keys=merge_keys,
            partition_by=partition_by,
            scd2_compare_columns=scd2_compare_columns,
            scd2_full_snapshot=scd2_full_snapshot,
            scd2_surrogate_key_column=scd2_surrogate_key_column,
            scd2_valid_from_column=scd2_valid_from_column,
            scd2_valid_to_column=scd2_valid_to_column,
            scd2_is_current_column=scd2_is_current_column,
            scd2_partition_on_current=scd2_partition_on_current,
            scd2_output_mode=scd2_output_mode,
            track_changes=track_changes,
            description=description,
        )


class TableReference:
    """Handle to a table name in a schema, whether or not that table exists yet.

    Mirrors ``flowfile_ctx.TableRef``. ``id`` is ``None`` until a table with this
    name is registered. The handle is immutable: :meth:`write` and :meth:`refresh`
    return a new one.
    """

    __slots__ = (
        "name",
        "schema",
        "id",
        "file_path",
        "row_count",
        "column_count",
        "size_bytes",
        "table_type",
    )

    name: str
    schema: SchemaReference
    id: int | None
    file_path: str | None
    row_count: int | None
    column_count: int | None
    size_bytes: int | None
    table_type: str

    def __init__(
        self,
        schema: SchemaReference,
        name: str,
        *,
        id: int | None = None,
        file_path: str | None = None,
        row_count: int | None = None,
        column_count: int | None = None,
        size_bytes: int | None = None,
        table_type: str = "physical",
    ) -> None:
        object.__setattr__(self, "schema", schema)
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "id", id)
        object.__setattr__(self, "file_path", file_path)
        object.__setattr__(self, "row_count", row_count)
        object.__setattr__(self, "column_count", column_count)
        object.__setattr__(self, "size_bytes", size_bytes)
        object.__setattr__(self, "table_type", table_type)

    @classmethod
    def _from_row(cls, schema: SchemaReference, row: CatalogTableOut) -> TableReference:
        instance = object.__new__(cls)
        object.__setattr__(instance, "schema", schema)
        object.__setattr__(instance, "name", row.name)
        object.__setattr__(instance, "id", row.id)
        object.__setattr__(instance, "file_path", row.file_path)
        object.__setattr__(instance, "row_count", row.row_count)
        object.__setattr__(instance, "column_count", row.column_count)
        object.__setattr__(instance, "size_bytes", row.size_bytes)
        object.__setattr__(instance, "table_type", row.table_type)
        return instance

    def __setattr__(self, key: str, value: object) -> None:
        raise AttributeError(f"{type(self).__name__} is immutable")

    def __delattr__(self, key: str) -> None:
        raise AttributeError(f"{type(self).__name__} is immutable")

    def __repr__(self) -> str:
        return (
            f"TableReference(schema={self.schema.catalog.name!r}.{self.schema.name!r}, "
            f"name={self.name!r}, id={self.id})"
        )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, TableReference):
            return NotImplemented
        return (
            self.schema == other.schema
            and self.name == other.name
            and self.id == other.id
            and self.file_path == other.file_path
            and self.row_count == other.row_count
            and self.column_count == other.column_count
            and self.size_bytes == other.size_bytes
            and self.table_type == other.table_type
        )

    def __hash__(self) -> int:
        return hash(
            (
                "TableReference",
                self.schema,
                self.name,
                self.id,
                self.file_path,
                self.row_count,
                self.column_count,
                self.size_bytes,
                self.table_type,
            )
        )

    def __getstate__(self) -> tuple[object, ...]:
        return (
            self.schema,
            self.name,
            self.id,
            self.file_path,
            self.row_count,
            self.column_count,
            self.size_bytes,
            self.table_type,
        )

    def __setstate__(self, state: tuple[object, ...]) -> None:
        schema, name, table_id, file_path, row_count, column_count, size_bytes, table_type = state
        object.__setattr__(self, "schema", schema)
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "id", table_id)
        object.__setattr__(self, "file_path", file_path)
        object.__setattr__(self, "row_count", row_count)
        object.__setattr__(self, "column_count", column_count)
        object.__setattr__(self, "size_bytes", size_bytes)
        object.__setattr__(self, "table_type", table_type)

    def exists(self) -> bool:
        """``True`` when this name is registered in the schema."""
        return self.id is not None

    def read(
        self,
        *,
        delta_version: int | None = None,
        scd2_view: Literal["active", "all", "active_at"] | None = None,
        scd2_as_of: str | datetime | None = None,
        changes_since: int | str | datetime | None = None,
        changes_consumer: str | None = None,
        changes_start: Literal["now", "beginning"] = "now",
        include_change_preimage: bool = False,
        description: str | None = None,
        flow_graph: FlowGraph | None = None,
    ) -> FlowFrame:
        """Read this table as a :class:`FlowFrame`.

        Same keywords as :meth:`SchemaReference.read_table`. A handle whose table
        is not registered yet fails the same way that method does.
        """
        return self.schema.read_table(
            self.name,
            delta_version=delta_version,
            scd2_view=scd2_view,
            scd2_as_of=scd2_as_of,
            changes_since=changes_since,
            changes_consumer=changes_consumer,
            changes_start=changes_start,
            include_change_preimage=include_change_preimage,
            description=description,
            flow_graph=flow_graph,
        )

    def write(
        self,
        df: FlowFrame | pl.DataFrame | pl.LazyFrame,
        *,
        write_mode: WriteMode = "overwrite",
        merge_keys: list[str] | None = None,
        partition_by: list[str] | None = None,
        scd2_compare_columns: list[str] | None = None,
        scd2_full_snapshot: bool = False,
        scd2_surrogate_key_column: str = "sk",
        scd2_valid_from_column: str = "valid_from",
        scd2_valid_to_column: str = "valid_to",
        scd2_is_current_column: str = "is_current",
        scd2_partition_on_current: bool = True,
        scd2_output_mode: Literal["input", "changed", "current"] = "input",
        track_changes: bool = False,
        description: str | None = None,
    ) -> TableReference:
        """Write ``df`` under this table name and return a fresh handle.

        Accepts a :class:`FlowFrame`, ``polars.DataFrame``, or ``polars.LazyFrame``,
        with the same keywords as :meth:`SchemaReference.write_table`. The handle
        you called ``write`` on is left unchanged. Outside notebook build mode, a
        deferred input frame executes its writer lineage without collecting output
        rows so the write completes before re-querying metadata; in notebook build
        mode the writer node stays deferred on the session graph.
        """
        from flowfile_frame.flow_frame import FlowFrame

        if isinstance(df, pl.DataFrame | pl.LazyFrame):
            frame = FlowFrame(df)
        elif isinstance(df, FlowFrame):
            frame = df
        else:
            raise TypeError(f"Expected a FlowFrame, polars.DataFrame, or polars.LazyFrame, got {type(df).__name__}")

        written = self.schema.write_table(
            frame,
            self.name,
            write_mode=write_mode,
            merge_keys=merge_keys,
            partition_by=partition_by,
            scd2_compare_columns=scd2_compare_columns,
            scd2_full_snapshot=scd2_full_snapshot,
            scd2_surrogate_key_column=scd2_surrogate_key_column,
            scd2_valid_from_column=scd2_valid_from_column,
            scd2_valid_to_column=scd2_valid_to_column,
            scd2_is_current_column=scd2_is_current_column,
            scd2_partition_on_current=scd2_partition_on_current,
            scd2_output_mode=scd2_output_mode,
            track_changes=track_changes,
            description=description,
        )
        if getattr(written, "_deferred", False):
            from flowfile_frame import notebook

            if notebook.current() is None:
                written._materialised_lazyframe()
        return self.schema._get_table_ref(self.name, fresh=True)

    def refresh(self) -> TableReference:
        """Return a new handle with the schema's current row for this name.

        Bypasses any per-operation session metadata cache so changes made
        earlier in the same operation are visible.
        """
        return self.schema._get_table_ref(self.name, fresh=True)


def get_catalog(name: str) -> CatalogReference:
    """Return the existing catalog ``name``, like ``CatalogReference(name)``.

    Named like ``flowfile_ctx.get_catalog`` so ``get_catalog(...).get_schema(...).get_flow(...)``
    reads the same in a script and in a kernel.

    Raises
    ------
    flowfile_core.catalog.NamespaceNotFoundError
        The catalog does not exist.
    """
    return CatalogReference(name)


def list_catalogs() -> list[CatalogReference]:
    """Return every catalog (level-0 namespace) in the backend."""
    return [CatalogReference._from_namespace(ns) for ns in _metadata.namespaces(None)]


def default_schema() -> SchemaReference:
    """Return the seeded ``General/default`` schema reference.

    Raises
    ------
    LookupError
        If the default schema has not been initialized.
    """
    default_id = _metadata.default_namespace_id()
    schema_ns = _metadata.namespace(default_id) if default_id is not None else None
    if schema_ns is None:
        raise LookupError(
            "Default schema 'General/default' is not initialized. "
            "Create it by running the catalog seeding routine, or pass an explicit "
            "CatalogReference / SchemaReference."
        )
    catalog_ns = _metadata.namespace(schema_ns.parent_id) if schema_ns.parent_id is not None else None
    if catalog_ns is None:
        raise LookupError("Default namespace has no parent catalog (data integrity issue).")
    return SchemaReference._from_namespace(CatalogReference._from_namespace(catalog_ns), schema_ns)


def _resolve_namespace_id(
    schema: SchemaReference | None,
    namespace_id: int | None,
) -> int | None:
    """Resolve a ``namespace_id`` from either ``schema=`` or the legacy kwarg.

    Pass either ``schema`` (a :class:`SchemaReference`) or ``namespace_id``
    (the raw integer), not both. Returns ``None`` when neither is given.
    """
    if schema is not None and namespace_id is not None:
        raise ValueError("Pass either schema= or namespace_id=, not both")
    if schema is not None:
        return schema.id
    return namespace_id


def _resolve_catalog(
    name: str,
    *,
    auto_create: bool,
    description: str | None,
) -> Namespace:
    from flowfile_core.catalog import NamespaceNotFoundError

    existing = _metadata.namespace_by_name(name, None)
    if existing is not None:
        return existing
    if not auto_create:
        raise NamespaceNotFoundError(name=name)
    refuse(f"Creating the catalog {name!r} (auto_create=True)", "writes to the catalog")
    with get_db_context() as db:
        service = _get_service(db)
        try:
            created = service.create_namespace(
                name=name,
                owner_id=_get_current_user_id(),
                parent_id=None,
                description=description,
            )
        except NamespaceExistsError:
            created = service.repo.get_namespace_by_name(name, parent_id=None)
            if created is None:
                raise
        return Namespace.from_row(created)


def _resolve_schema(
    catalog: CatalogReference,
    name: str,
    *,
    auto_create: bool,
    description: str | None,
) -> Namespace:
    from flowfile_core.catalog import NamespaceNotFoundError

    existing = _metadata.namespace_by_name(name, catalog.id)
    if existing is not None:
        return existing
    if not auto_create:
        raise NamespaceNotFoundError(name=f"{catalog.name}.{name}")
    refuse(f"Creating the schema {catalog.name}.{name} (auto_create=True)", "writes to the catalog")
    with get_db_context() as db:
        service = _get_service(db)
        try:
            created = service.create_namespace(
                name=name,
                owner_id=_get_current_user_id(),
                parent_id=catalog.id,
                description=description,
            )
        except NamespaceExistsError:
            created = service.repo.get_namespace_by_name(name, parent_id=catalog.id)
            if created is None:
                raise
        return Namespace.from_row(created)
