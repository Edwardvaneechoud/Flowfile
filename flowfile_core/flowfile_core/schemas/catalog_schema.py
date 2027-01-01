"""Pydantic schemas for the Catalog system.

Covers namespaces (Unity Catalog-style hierarchy), flow registrations,
run history, favorites and follows.
"""

import base64
import binascii
import math
import re
from datetime import UTC, datetime
from typing import Annotated, Any, Literal, TypedDict

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    StrictBool,
    StrictFloat,
    StrictInt,
    StrictStr,
    StringConstraints,
    ValidationInfo,
    computed_field,
    field_validator,
    model_validator,
)

from flowfile_core.flowfile.param_types import FlowParameter
from flowfile_core.schemas.flow_description import flow_summary
from flowfile_core.schemas.semantic_schema import SemanticModelSummary
from flowfile_core.schemas.sharing_schema import AccessInfo
from shared.delta_models import DeltaVersionCommit as DeltaVersionCommit  # noqa: F401
from shared.models import RunType

# ==================== Namespace Schemas ====================

ExternalSignIn = Literal["none", "token", "client_credentials"]

_HTTP = ("http://", "https://")


class ExternalCatalogConnection(BaseModel):
    """How to reach an Iceberg REST catalog. An unknown field is refused: no storage setting can be given."""

    model_config = ConfigDict(extra="forbid")

    uri: str
    warehouse: str | None = None
    sign_in: ExternalSignIn = "none"
    token: SecretStr | None = None
    client_id: str | None = None
    client_secret: SecretStr | None = None
    scope: str | None = None
    token_endpoint: str | None = None

    @field_validator(
        "uri", "warehouse", "client_id", "scope", "token_endpoint", "token", "client_secret", mode="before"
    )
    @classmethod
    def _blank_is_none(cls, value):
        if isinstance(value, str):
            value = value.strip()
            return value or None
        return value

    @field_validator("uri")
    @classmethod
    def _uri_is_http(cls, value: str | None) -> str:
        if not value or not value.startswith(_HTTP):
            raise ValueError("The address starts with http:// or https://.")
        return value

    @field_validator("token_endpoint")
    @classmethod
    def _endpoint_is_http(cls, value: str | None) -> str | None:
        if value is not None and not value.startswith(_HTTP):
            raise ValueError("The token endpoint starts with http:// or https://.")
        return value

    @model_validator(mode="after")
    def _fields_of_the_sign_in(self):
        if self.sign_in == "none" and any(
            (self.token, self.client_id, self.client_secret, self.scope, self.token_endpoint)
        ):
            raise ValueError("With no sign-in, leave the token, client id, secret, scope and token endpoint empty.")
        if self.sign_in == "token" and any((self.client_id, self.client_secret, self.scope, self.token_endpoint)):
            raise ValueError("A token sign-in takes only the token.")
        if self.sign_in == "client_credentials":
            if self.token is not None:
                raise ValueError("A client id and secret sign-in takes no token.")
            if not self.client_id:
                raise ValueError("A client id and secret sign-in needs the client id.")
            if ":" in self.client_id:
                raise ValueError("A client id cannot hold ':'.")
        return self

    def sign_in_secret(self) -> str | None:
        """The value the stored secret holds: the token or the client secret, ``None`` when none was given."""
        given = self.token if self.sign_in == "token" else self.client_secret
        return given.get_secret_value() if given is not None else None


class ExternalCatalogCreate(ExternalCatalogConnection):
    """A catalog kept elsewhere added under ``name``; a sign-in other than none needs its secret."""

    name: str
    description: str | None = None

    @model_validator(mode="after")
    def _secret_is_given(self):
        if self.sign_in == "token" and self.token is None:
            raise ValueError("Enter the token.")
        if self.sign_in == "client_credentials" and self.client_secret is None:
            raise ValueError("Enter the client secret.")
        return self


class ExternalCatalogUpdate(BaseModel):
    """A change to a catalog kept elsewhere; a field left out keeps its value, a secret left out the stored one."""

    model_config = ConfigDict(extra="forbid")

    description: str | None = None
    uri: str | None = None
    warehouse: str | None = None
    sign_in: ExternalSignIn | None = None
    token: SecretStr | None = None
    client_id: str | None = None
    client_secret: SecretStr | None = None
    scope: str | None = None
    token_endpoint: str | None = None


class ExternalCatalogTest(ExternalCatalogConnection):
    """A connection to try; with ``namespace_id`` and no secret, the stored secret of that catalog is used."""

    namespace_id: int | None = None


class ExternalCatalogOut(BaseModel):
    """How a catalog kept elsewhere is reached, as anyone who may see it is told: never its secret."""

    kind: str
    uri: str
    warehouse: str | None = None
    sign_in: ExternalSignIn
    client_id: str | None = None
    scope: str | None = None
    token_endpoint: str | None = None
    synced_at: datetime | None = None
    sync_error: str | None = None
    not_shown: int = 0

    model_config = {"from_attributes": True}


class ExternalCatalogTestResult(BaseModel):
    ok: bool
    message: str
    schemas: int | None = None


class ExternalCatalogSyncResult(BaseModel):
    """What a sync changed: schema names added, marked gone and back again, and the state it left."""

    added: list[str] = Field(default_factory=list)
    gone: list[str] = Field(default_factory=list)
    back: list[str] = Field(default_factory=list)
    not_shown: int = 0
    synced_at: datetime | None = None
    skipped: bool = False
    error: str | None = None


class ExternalTableOut(BaseModel):
    name: str
    reference: str


class ExternalTableList(BaseModel):
    tables: list[ExternalTableOut]
    listed_at: datetime
    cached: bool


class ExternalTableDetail(BaseModel):
    """A table of a catalog kept elsewhere as that catalog describes it: columns and metadata, no row count.

    ``last_commit_at``, ``last_operation`` and ``snapshot_count`` are the current snapshot's commit time and operation
    and how many snapshots the table keeps, so a person sees a write arrive; none, none and 0 before the first write.

    ``read_by_flows`` and ``written_by`` are Flowfile's lineage of it: the saved flows that read it, and the flow
    that last wrote it.
    """

    name: str
    reference: str
    table: str
    columns: list["ColumnSchema"]
    format_version: int
    location: str
    partitioned_by: list[str]
    updated_at: datetime | None = None
    last_commit_at: datetime | None = None
    last_operation: str | None = None
    snapshot_count: int = 0
    read_by_flows: list["FlowSummary"] = Field(default_factory=list)
    written_by: "FlowSummary | None" = None


class NamespaceCreate(BaseModel):
    name: str
    parent_id: int | None = None
    description: str | None = None
    # Per-catalog object storage (level-0 only).
    storage_uri: str | None = None
    storage_connection_name: str | None = None


class NamespaceUpdate(BaseModel):
    name: str | None = None
    description: str | None = None
    storage_uri: str | None = None
    storage_connection_name: str | None = None


class NamespaceOut(BaseModel):
    id: int
    name: str
    parent_id: int | None = None
    level: int
    description: str | None = None
    owner_id: int
    created_at: datetime
    updated_at: datetime
    # Per-catalog object storage (level-0 only; schemas inherit); None ⇒ local filesystem.
    storage_uri: str | None = None
    storage_connection_name: str | None = None
    # How the requesting user accesses this resource (multi-user mode); None when
    # unrestricted (admin / electron / internal) — the frontend shows no badge then.
    access: AccessInfo | None = None
    # Where the namespace lives; a hub's row carries the negative of the hub's id as ``id``.
    source: Literal["local", "hub"] = "local"
    kept_elsewhere: bool = False
    gone_since: datetime | None = None
    external: ExternalCatalogOut | None = None

    model_config = {"from_attributes": True}


class ScratchCleanupOut(BaseModel):
    """Result of a bulk cleanup of a scratch schema's flow registrations."""

    deleted: int
    kept: int


class NamespaceTree(NamespaceOut):
    """Recursive tree node – children are nested schemas of the same hierarchy.

    ``place`` says in words where the catalog lives (``On this computer`` or ``On this server`` for this machine's,
    the hub's name for a hub's), set once a hub's catalogs are listed beside this machine's. ``offered`` is false for
    this machine's catalogs while a remote catalog is of record (``table_sources.local_catalog_offered``), as on a
    server joined to a hub with keys of its own: the Catalog panel and the catalog reader's and writer's pickers leave
    them out, while the flow pickers still find them. ``unavailable_reason`` says why this Flowfile cannot use a hub
    catalog's tables (on the hub's own disk, or on storage it does not write).
    ``semantic_model`` counts the semantic-model facts at or under the namespace (``None`` when the ledger is
    unavailable, and on a hub's rows). ``semantic_model_readable`` is false where the caller has no semantic model to
    open: set only for a restricted caller, by ``catalog.semantic.service.visible_summaries``. ``can_manage`` is false
    where a restricted caller may not rename, delete or share the namespace or change its storage (they neither own it
    nor hold a manage grant on it, as on a public namespace, which everyone may write into); set by the tree's filter.
    ``can_write`` is false where a restricted caller may not create a schema, flow, table or other item in it (a
    ``use`` grant, or a namespace kept only as a granted item's breadcrumb): ``writable_namespace_ids``, set there too.
    """

    place: str | None = None
    semantic_model: SemanticModelSummary | None = None
    semantic_model_readable: bool = True
    can_manage: bool = True
    can_write: bool = True
    offered: bool = True
    unavailable_reason: str | None = None
    children: list["NamespaceTree"] = Field(default_factory=list)
    flows: list["FlowRegistrationOut"] = Field(default_factory=list)
    artifacts: list["GlobalArtifactOut"] = Field(default_factory=list)
    tables: list["CatalogTableOut"] = Field(default_factory=list)
    visualizations: list["VisualizationOut"] = Field(default_factory=list)
    notebooks: list["NotebookSummaryOut"] = Field(default_factory=list)


class SavePlace(BaseModel):
    """What one of this machine's schemas means for a flow saved into it, as the Save and Create dialogs show it.

    ``GET /catalog/save-places`` answers a sparse list of these: a schema with nothing to say is not in it.
    ``label`` is a few words shown beside the schema's name, ``note`` one sentence shown while the schema is picked,
    ``refusal`` one sentence saying a new flow saved there is not kept (the dialog disables Save), and ``preferred``
    marks where a new flow's Save starts.
    """

    namespace_id: int
    label: str | None = None
    note: str | None = None
    refusal: str | None = None
    preferred: bool = False


# ==================== Flow Registration Schemas ====================


class FlowRegistrationCreate(BaseModel):
    name: str
    description: str | None = None
    flow_path: str
    namespace_id: int | None = None


class FlowRegistrationUpdate(BaseModel):
    name: str | None = None
    description: str | None = None
    namespace_id: int | None = None


class FlowRegistrationOut(BaseModel):
    id: int
    name: str
    description: str | None = None
    flow_path: str
    namespace_id: int | None = None
    owner_id: int
    created_at: datetime
    updated_at: datetime
    is_favorite: bool = False
    is_following: bool = False
    run_count: int = 0
    last_run_at: datetime | None = None
    last_run_success: bool | None = None
    last_run_cancelled: bool = False
    file_exists: bool = True
    is_api_compatible: bool = False
    artifact_count: int = 0
    tables_produced: list["CatalogTableSummary"] = Field(default_factory=list)
    tables_read: list["CatalogTableSummary"] = Field(default_factory=list)
    access: AccessInfo | None = None
    # Where the flow lives; a hub's row has the hub's registration id negated, its uuid and newest version.
    source: Literal["local", "hub"] = "local"
    flow_uuid: str | None = None
    latest_version: int | None = None
    author_name: str | None = None
    # Only in the answer to an edit of the description: whether the flow's file took it too.
    description_in_file: bool | None = None

    model_config = {"from_attributes": True}

    @computed_field
    @property
    def summary(self) -> str | None:
        """The description's first paragraph as one plain line (``flow_summary``)."""
        return flow_summary(self.description)


class FlowInterfacePort(BaseModel):
    """One flow_input or flow_output port of a registered flow."""

    name: str
    node_id: int


class FlowInterfaceOut(BaseModel):
    """The callable surface of a registered flow, consumed by the run_flow node UI."""

    registration_id: int
    inputs: list[FlowInterfacePort] = Field(default_factory=list)
    outputs: list[FlowInterfacePort] = Field(default_factory=list)
    parameters: list[FlowParameter] = Field(default_factory=list)
    file_exists: bool = True


FlowCodeFormat = Literal["yaml", "notebook", "flowframe", "polars"]


class FlowCodeOut(BaseModel):
    """A registered flow as text, read from its file without opening it in the editor.

    ``format``: the flow file itself (``yaml``), the canvas notebook's cells as a ``# %%`` script
    (``notebook``), or the Code pane's FlowFrame / Polars export. ``content`` is ``None`` with
    ``file_exists=False`` when the file is gone, or with ``error`` set when the flow cannot be expressed.
    """

    registration_id: int
    format: FlowCodeFormat
    content: str | None = None
    file_exists: bool = True
    error: str | None = None


class CatalogTableSummary(BaseModel):
    """Lightweight reference to a catalog table (used in flow detail views)."""

    id: int
    name: str
    namespace_id: int | None = None

    model_config = ConfigDict(from_attributes=True)


# ==================== Flow Run Schemas ====================


class FlowRunOut(BaseModel):
    id: int
    registration_id: int | None = None
    flow_uuid: str | None = None
    flow_name: str
    flow_path: str | None = None
    user_id: int
    started_at: datetime
    ended_at: datetime | None = None
    success: bool | None = None
    cancelled: bool = Field(
        default=False,
        description="The run was stopped on purpose before it finished; success is False and it did not fail.",
    )
    nodes_completed: int = 0
    number_of_nodes: int = 0
    duration_seconds: float | None = None
    run_type: RunType = "in_designer_run"
    schedule_id: int | None = None
    # Which catalog keeps the row; a remote catalog's row carries the negative of its id there as ``id``.
    source: Literal["local", "hub"] = "local"
    has_snapshot: bool = False
    has_log: bool = False
    # A run executed elsewhere: where, under which run id, where its log is, and the published version that ran.
    executed_on: str | None = None
    remote_run_id: str | None = None
    log_ref: str | None = None
    flow_version: int | None = None

    model_config = {"from_attributes": True}


class PaginatedFlowRuns(BaseModel):
    """Paginated list of flow runs with total count for pagination controls."""

    items: list[FlowRunOut] = Field(default_factory=list)
    total: int = 0
    total_success: int = 0
    total_failed: int = 0
    total_running: int = 0
    total_cancelled: int = 0


class FlowRunDetail(FlowRunOut):
    """Extended run detail that includes the YAML flow snapshot and node results.

    ``flow_snapshot`` is the run's own snapshot, else the document of the published version it names; ``log_url``
    is the executor's log route for a run whose log is kept elsewhere, when this core can name it, and
    ``log_page_url`` the run's page in the executor's editor, which is what a person opens.
    """

    flow_snapshot: str | None = None
    node_results_json: str | None = None
    log_url: str | None = None
    log_page_url: str | None = None


# ==================== Favorite / Follow Schemas ====================


class FavoriteOut(BaseModel):
    id: int
    user_id: int
    registration_id: int
    created_at: datetime

    model_config = {"from_attributes": True}


class FollowOut(BaseModel):
    id: int
    user_id: int
    registration_id: int
    created_at: datetime

    model_config = {"from_attributes": True}


# ==================== Global Artifact Schemas ====================


class GlobalArtifactOut(BaseModel):
    """Read-only representation of a global artifact for catalog display."""

    id: int
    name: str
    version: int
    status: str  # "active", "deleted"
    description: str | None = None
    python_type: str | None = None
    python_module: str | None = None
    serialization_format: str | None = None  # "pickle", "joblib", "parquet"
    size_bytes: int | None = None
    sha256: str | None = None
    tags: list[str] = Field(default_factory=list)
    namespace_id: int | None = None
    source_registration_id: int | None = None
    source_flow_id: int | None = None
    source_node_id: int | None = None
    owner_id: int | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None
    blob_exists: bool = True  # False when the backing blob is missing (filesystem backend only)
    version_count: int = 1  # Active versions of this artifact (the tree lists only the latest)
    access: AccessInfo | None = None

    model_config = ConfigDict(from_attributes=True)


# ==================== Catalog Table Schemas ====================


class CatalogTableCreate(BaseModel):
    name: str
    file_path: str
    namespace_id: int | None = None
    description: str | None = None


class CatalogTableUpdate(BaseModel):
    """Patch a catalog table's metadata.

    ``prediction_table_id`` is tri-state: an explicitly-sent ``null`` clears the association,
    an absent field keeps whatever is stored (the route distinguishes via ``model_fields_set``).
    """

    name: str | None = None
    description: str | None = None
    namespace_id: int | None = None
    prediction_table_id: int | None = None


class CatalogTableFromDataCreate(BaseModel):
    """Register a new catalog table from already-materialized data.

    Used by the kernel runtime's ``flowfile_ctx.write_catalog_table`` to record
    a table whose Delta directory the kernel has just written. Unlike
    ``CatalogTableCreate``, no worker-side materialization is performed —
    Core only persists the metadata record.
    """

    name: str
    table_path: str
    namespace_id: int | None = None
    description: str | None = None
    storage_format: str = "delta"
    schema_columns: list[dict[str, str]] | None = None
    row_count: int | None = None
    column_count: int | None = None
    size_bytes: int | None = None


class CatalogTableKernelWrite(BaseModel):
    """A frame a kernel of a multi-user server staged for core to write into a catalog table.

    Used by the kernel runtime's ``flowfile_ctx.write_catalog_table`` where a kernel cannot write the catalog tables
    folder: the kernel writes the frame as Parquet in ``catalog_writes`` of its own folder and names it by ``file``,
    a bare file name; core checks access, takes the file and writes it as the Catalog Writer node would.
    """

    name: str
    namespace_id: int
    write_mode: Literal["overwrite", "append", "upsert", "update", "delete", "error"] = "overwrite"
    merge_keys: list[str] | None = None
    description: str | None = None
    file: str


class CatalogTableRefreshRequest(BaseModel):
    """Refresh the metadata of an existing catalog table after an in-place data write.

    Used by the kernel runtime after append / upsert / update / delete writes
    that mutate an existing Delta directory: the kernel sends back the new
    row_count / size_bytes / schema so Core's record stays consistent. A core that
    turned on the table's change feed sends ``cdc_enabled_version``, the version it
    was turned on at, which marks the table tracked. A core that optimized or vacuumed
    the table sends ``data_changed`` false: its data did not change, so the table's
    ``updated_at`` is kept and no table trigger fires, as for a local optimize.
    """

    table_path: str | None = None
    storage_format: str | None = None
    schema_columns: list[dict[str, str]] | None = None
    row_count: int | None = None
    column_count: int | None = None
    size_bytes: int | None = None
    description: str | None = None
    cdc_enabled_version: int | None = None
    data_changed: bool = True


class VirtualFlowTableCreate(BaseModel):
    name: str
    namespace_id: int | None = None
    description: str | None = None
    producer_registration_id: int


class VirtualFlowTableUpdate(BaseModel):
    name: str | None = None
    description: str | None = None
    namespace_id: int | None = None
    producer_registration_id: int | None = None


class QueryVirtualTableCreate(BaseModel):
    name: str
    namespace_id: int | None = None
    description: str | None = None
    sql_query: str


class QueryVirtualTableUpdate(BaseModel):
    name: str | None = None
    description: str | None = None
    namespace_id: int | None = None
    sql_query: str | None = None


class ColumnSchema(BaseModel):
    name: str
    dtype: str


class TableWriteMetadata(TypedDict, total=False):
    schema: list[dict[str, str]]
    row_count: int
    column_count: int
    size_bytes: int
    # Transport-only: popped by ``_handle_physical_table_write`` before ``**meta_kwargs`` reaches
    # the (explicit-kwarg) catalog service methods, which would raise on an unexpected key.
    scd2_metrics: dict[str, int]


class Scd2TableConfig(BaseModel):
    """SCD2 shape of a catalog table, persisted as JSON on ``CatalogTable.scd2_config``.

    Written by the SCD2 writer, consumed by the catalog reader, the code generator and the UI.
    This is the single source of truth for a table's SCD2 column names; no reader may take them
    from a writer node's settings.
    """

    business_keys: list[str]
    surrogate_key_column: str
    valid_from_column: str
    valid_to_column: str
    is_current_column: str
    # Resolved at write time: the columns actually compared for change detection.
    compare_columns: list[str] = Field(default_factory=list)
    full_snapshot: bool = False


def scd2_system_columns_missing(cfg: dict, schema_columns: list[dict]) -> bool:
    """True when *cfg* names a generated column that *schema_columns* no longer has.

    Enforced at two points that own opposite halves of the decoding, so the predicate lives here
    rather than in either caller.

    Args:
        cfg: A decoded ``Scd2TableConfig`` payload.
        schema_columns: Decoded schema entries, each a ``{"name": ..., "dtype": ...}`` dict.
    """
    present = {c.get("name") for c in schema_columns if isinstance(c, dict)}
    return any(
        name and name not in present
        for name in (
            cfg.get("surrogate_key_column"),
            cfg.get("valid_from_column"),
            cfg.get("valid_to_column"),
            cfg.get("is_current_column"),
        )
    )


class CdcCursorOut(BaseModel):
    """One consumer's position in a table's change feed.

    ``pending_commits`` is ``current_version - last_version``, filled in by the route that knows
    the live head; it is ``None`` when the head could not be read.
    """

    consumer_key: str
    consumer_label: str | None = None
    owner_id: int | None = None
    last_version: int
    last_commit_timestamp: datetime | None = None
    table_path: str | None = None
    pending_commits: int | None = None
    updated_at: datetime

    model_config = ConfigDict(from_attributes=True)


class CdcStatusOut(BaseModel):
    """A table's change-tracking state plus every consumer's position in its feed.

    ``current_version`` is the live Delta head, or ``None`` when it could not be read.
    """

    cdc_enabled: bool = False
    cdc_enabled_version: int | None = None
    current_version: int | None = None
    cursors: list[CdcCursorOut] = Field(default_factory=list)


class CdcCursorResetRequest(BaseModel):
    """Move one cursor to the live head, below the enablement floor, or an explicit version."""

    consumer_key: str
    to: int | Literal["now", "beginning"] = "now"


class CdcCursorCommitRequest(BaseModel):
    """Record ``last_version`` as fully read by one consumer, creating its cursor on the first read."""

    consumer_key: str
    last_version: int
    consumer_label: str | None = None
    table_path: str | None = None


class CatalogTableOut(BaseModel):
    id: int
    name: str
    namespace_id: int | None = None
    namespace_name: str | None = None
    full_table_name: str | None = None
    # Fully-qualified ``catalog.schema.table`` (full_table_name is only 2-part ``schema.table``).
    qualified_name: str | None = None
    # Semantic-model fact counts for this table; set only on the tables of a namespace tree.
    semantic_model: SemanticModelSummary | None = None
    description: str | None = None
    owner_id: int
    file_exists: bool = True
    # True when the table's data lives in object storage (the UI gates preview/history behind an explicit action).
    is_remote_storage: bool = False
    is_favorite: bool = False
    schema_columns: list[ColumnSchema] = Field(default_factory=list)
    row_count: int | None = None
    column_count: int | None = None
    size_bytes: int | None = None
    # Absolute path of the table's storage (Delta directory or parquet file).
    # Needed by the kernel runtime so ``flowfile_ctx.read_catalog_table`` can
    # open the Delta directory locally; tolerated as ``None`` for legacy rows
    # or virtual tables that don't materialise to disk.
    file_path: str | None = None
    source_registration_id: int | None = None
    source_registration_name: str | None = None
    source_run_id: int | None = None
    read_by_flows: list["FlowSummary"] = Field(default_factory=list)
    table_type: str = "physical"
    producer_registration_id: int | None = None
    producer_registration_name: str | None = None
    is_optimized: bool | None = None
    laziness_blockers: list[str] | None = None
    sql_query: str | None = None
    polars_plan: str | None = None
    source_table_versions: str | None = None
    partition_columns: list[str] | None = None
    # Set only for tables maintained by an SCD2 write; NULL for every other table.
    scd2: Scd2TableConfig | None = None
    # Delta change data feed: whether the table is tracked, and the commit version tracking
    # started at (the floor every change cursor is clamped to).
    cdc_enabled: bool = False
    cdc_enabled_version: int | None = None
    # Sibling catalog table holding model predictions; the name is None when the target row is gone.
    prediction_table_id: int | None = None
    prediction_table_name: str | None = None
    created_at: datetime
    updated_at: datetime
    access: AccessInfo | None = None
    # Where the table lives; a hub's row carries the negatives of the hub's own ids.
    source: Literal["local", "hub"] = "local"

    model_config = ConfigDict(from_attributes=True)


class FlowSummary(BaseModel):
    """Lightweight reference to a registered flow."""

    id: int
    name: str

    model_config = ConfigDict(from_attributes=True)


class ResolveTableCandidate(BaseModel):
    id: int
    name: str
    namespace_id: int | None = None
    namespace_name: str | None = None


class ResolveTableResult(BaseModel):
    """Response body for ``GET /catalog/tables/resolve``.

    When a bare reference matches multiple rows the resolver soft-picks the
    deterministic candidate and reports the full list under ``warnings``."""

    table: CatalogTableOut
    warnings: list[ResolveTableCandidate] = Field(default_factory=list)


class CatalogTablePreview(BaseModel):
    """Preview data: column names + rows of values."""

    columns: list[str]
    dtypes: list[str]
    rows: list[list] = Field(default_factory=list)
    total_rows: int = 0


class CatalogTableMaterializeResult(BaseModel):
    """Result of materialising a virtual table to a kernel-readable file."""

    path: str
    format: Literal["ipc"] = "ipc"
    row_count: int
    mtime: float


class DeltaTableHistory(BaseModel):
    """Version history of a Delta table."""

    current_version: int
    history: list[DeltaVersionCommit] = Field(default_factory=list)


# ==================== Delta Maintenance Schemas ====================


class OptimizeTableRequest(BaseModel):
    """Request to compact (and optionally Z-order) a Delta catalog table."""

    z_order_columns: list[str] | None = None


class OptimizeTableResponse(BaseModel):
    """Result of an optimize operation: raw deltalake metrics + table size after."""

    metrics: dict[str, Any] = Field(default_factory=dict)
    size_bytes: int | None = None


class VacuumTableRequest(BaseModel):
    """Request to vacuum tombstoned files from a Delta catalog table.

    ``dry_run`` (default) only lists what would be removed. Retention below the
    Delta 168h minimum is permitted (the retention guard is relaxed server-side).
    """

    retention_hours: int = Field(default=168, ge=0)
    dry_run: bool = True
    # Vacuuming past a change cursor's window breaks its next read; ``force`` acknowledges that.
    force: bool = False


class VacuumTableResponse(BaseModel):
    """Result of a vacuum operation."""

    dry_run: bool
    files_removed: list[str] = Field(default_factory=list)
    file_count: int = 0
    size_bytes: int | None = None


# ==================== Table Edit Schemas ====================


class NewColumnSpec(BaseModel):
    """A column added through the edit surface (e.g. a fresh label column)."""

    # Delta rejects column names containing whitespace or ,;{}()= characters.
    name: str = Field(min_length=1, max_length=255, pattern=r"^[^\s,;{}()=]+$")
    dtype: Literal["String", "Int64", "Float64", "Boolean", "Date", "Datetime"]


class CatalogTableEditsRequest(BaseModel):
    """Row-level edits from the catalog edit grid, applied as keyed Delta merges.

    ``upsert_rows`` carry full values for edited/added rows in ``upsert_columns``
    order (key columns plus whichever columns actually changed — unsent columns
    are preserved on matched rows). ``expected_version`` is the Delta version the
    grid was loaded at; a moved table raises a 409 stale-write instead of
    silently clobbering another writer.
    """

    key_columns: list[str] = Field(min_length=1, max_length=8)
    expected_version: int | None = None
    upsert_columns: list[str] | None = None
    upsert_rows: list[list] | None = Field(default=None, max_length=10000)
    new_columns: list[NewColumnSpec] = Field(default_factory=list, max_length=25)
    delete_keys: list[list] | None = Field(default=None, max_length=10000)


class CatalogTableEditsResponse(BaseModel):
    """Result of applying table edits: refreshed table DTO plus write metrics."""

    table: CatalogTableOut
    rows_upserted: int = 0
    rows_deleted: int = 0
    new_version: int | None = None


class CatalogTableKeyColumnRequest(BaseModel):
    """Request to mint a sequential row-id column on a table with no natural key."""

    column_name: str = Field(default="record_id", min_length=1, max_length=255, pattern=r"^[^\s,;{}()=]+$")
    expected_version: int | None = None


class CatalogTableKeyColumnResponse(BaseModel):
    table: CatalogTableOut
    column_name: str
    new_version: int | None = None


class CatalogTableRestoreRequest(BaseModel):
    """Request to restore a table to an earlier Delta version."""

    version: int = Field(ge=0)
    expected_version: int | None = None


class CatalogTableRestoreResponse(BaseModel):
    table: CatalogTableOut
    restored_version: int
    new_version: int | None = None


# ==================== SQL Query Schemas ====================


class SqlQueryRequest(BaseModel):
    """Request to execute a SQL query against catalog Delta tables."""

    query: str
    max_rows: int = 10_000


class SqlQueryResult(BaseModel):
    """Result of a SQL query execution."""

    columns: list[str] = Field(default_factory=list)
    dtypes: list[str] = Field(default_factory=list)
    rows: list[list] = Field(default_factory=list)
    total_rows: int = 0
    truncated: bool = False
    execution_time_ms: float = 0.0
    used_tables: list[str] = Field(default_factory=list)
    error: str | None = None


class SaveQueryAsFlowRequest(BaseModel):
    """Request to save a SQL query as a registered flow."""

    query: str
    name: str
    namespace_id: int | None = None
    description: str | None = None
    used_tables: list[str] = Field(default_factory=list)


# ==================== Visualization Schemas ====================


class VisualizationCreate(BaseModel):
    """Create a viz. The source must be either a catalog table or an inline
    SQL query — set ``source_type`` accordingly. ``namespace_id`` defaults to
    the parent table's namespace (when ``source_type="table"``) but can be
    overridden so a viz can live anywhere in the catalog tree.

    ``dashboard_id`` makes the chart that dashboard's own: it is listed with the dashboard, not in the
    chart library, and goes when the dashboard goes or stops using it."""

    name: str
    description: str | None = None
    chart_type: str | None = None
    # ``spec`` is the array of GraphicWalker IChart entries that
    # ``exportCode()`` returns — one per chart tab. A single-entry list is
    # the common case but multi-tab specs round-trip too.
    spec: list[dict]
    spec_gw_version: str | None = None
    source_type: Literal["table", "sql"] = "table"
    catalog_table_id: int | None = None
    sql_query: str | None = None
    namespace_id: int | None = None
    thumbnail_data_url: str | None = None
    dashboard_id: int | None = None


class VisualizationUpdate(BaseModel):
    name: str | None = None
    description: str | None = None
    chart_type: str | None = None
    spec: list[dict] | None = None
    spec_gw_version: str | None = None
    namespace_id: int | None = None
    sql_query: str | None = None
    catalog_table_id: int | None = None
    thumbnail_data_url: str | None = None
    # Optimistic-concurrency token: echo the ``updated_at`` from the last GET/PUT.
    expected_updated_at: datetime | None = None

    @field_validator("expected_updated_at")
    @classmethod
    def _normalize_expected_updated_at(cls, v: datetime | None) -> datetime | None:
        """Normalize tz-aware tokens to naive UTC — the DB returns naive UTC."""
        if v is not None and v.tzinfo is not None:
            return v.astimezone(UTC).replace(tzinfo=None)
        return v


class VisualizationOut(BaseModel):
    id: int
    name: str
    description: str | None = None
    chart_type: str | None = None
    spec: list[dict] = Field(default_factory=list)
    spec_gw_version: str | None = None
    source_type: Literal["table", "sql"]
    catalog_table_id: int | None = None
    sql_query: str | None = None
    namespace_id: int | None = None
    thumbnail_data_url: str | None = None
    created_by: int | None = None
    created_at: datetime
    updated_at: datetime
    # Enrichment so the viewer can show "ns.tablename" without a second
    # round-trip. None for SQL-source viz or when the parent table was deleted.
    table_name: str | None = None
    table_namespace_name: str | None = None
    table_full_name: str | None = None
    table_type: str | None = None
    namespace_name: str | None = None
    # The chart's dashboard: both None for a chart of its own, the name None for whoever may not read it.
    dashboard_id: int | None = None
    dashboard_name: str | None = None
    access: AccessInfo | None = None
    # Which catalog keeps the row; a remote catalog's row carries the negatives of its ids there.
    source: Literal["local", "hub"] = "local"

    model_config = ConfigDict(from_attributes=True)


class DashboardChartPruneOut(BaseModel):
    """What a prune of a dashboard's own charts did: the ids it deleted, and the ids it made charts of
    their own because another dashboard uses them."""

    deleted: list[int] = Field(default_factory=list)
    released: list[int] = Field(default_factory=list)


class VizSourceDescriptor(BaseModel):
    """Frontend-supplied identifier for the viz source.

    For saved viz this is implied by the URL (table_id); ad-hoc compute
    explicitly carries the descriptor so the editor can preview before saving.
    """

    source_type: Literal["table", "sql"]
    table_id: int | None = None
    sql_query: str | None = None


class VisualizationComputeRequest(BaseModel):
    payload: dict
    max_rows: int = 100_000


class VisualizationSavedComputeRequest(BaseModel):
    """Body for the saved-viz compute route.

    When ``payload`` is set, the worker runs ``polars_gw.execute_workflow``
    with that GraphicWalker IDataQueryPayload against the viz's stored
    source — this is the path GW's ``computation`` callback drives so every
    aggregation pushes down to the worker. When ``payload`` is omitted the
    server falls back to a "raw select all" so legacy callers (and the
    initial sample-fetch path) keep working.
    """

    payload: dict | None = None
    max_rows: int | None = None


class VisualizationAdHocComputeRequest(BaseModel):
    source: VizSourceDescriptor
    payload: dict
    max_rows: int = 100_000


class VisualizationFieldsRequest(BaseModel):
    source: VizSourceDescriptor


class VisualizationComputeResponse(BaseModel):
    rows: list[dict] = Field(default_factory=list)
    total_rows: int = 0
    truncated: bool = False
    elapsed_ms: float = 0.0
    cache_hit: bool = False
    error: str | None = None


class VisualizationFieldsResponse(BaseModel):
    fields: list[dict] = Field(default_factory=list)
    cache_hit: bool = False
    error: str | None = None


class ColumnStatsResponse(BaseModel):
    """Distinct values (capped) plus min/max for a single column on a catalog table.

    Used by the dashboard filter UI to pre-populate categorical option
    lists and numeric range inputs. ``truncated`` is true when there are
    more distinct values than ``values`` returns; ``min`` / ``max`` are
    only set for numeric and temporal columns.
    """

    dtype: str = ""
    values: list = Field(default_factory=list)
    truncated: bool = False
    distinct_count: int | None = None
    min: object | None = None
    max: object | None = None
    cache_hit: bool = False
    error: str | None = None


# ==================== Dashboard Schemas ====================


class DashboardKpiTrend(BaseModel):
    """A KPI's trend line: its own measure and aggregation per ``grain`` bucket of ``field``.

    ``field`` is a date or datetime column of the KPI's source, by name, so it travels in a
    project export as it is. ``grain`` "auto" picks day to year from the span of the rows in view.
    """

    field: str = Field(min_length=1, max_length=255)
    grain: Literal["auto", "day", "week", "month", "quarter", "year"] = "auto"


class DashboardKpi(BaseModel):
    """Headline-number config for a ``type == "kpi"`` tile.

    The value is one aggregate of ``field`` over the tile's visualization
    source (``DashboardTile.viz_id``) with the dashboard filters applied; the
    chart's own Graphic Walker filters are not applied. ``field`` None with
    ``agg == "count"`` counts rows. ``comparison`` "target" compares against
    ``target``; "previous_period" compares against the same aggregate over
    the targeting dashboard date_range filter shifted back by its own length.
    ``value_size`` fixes the number's font size ("auto" fits it to the tile).
    ``trend`` None draws no trend line.
    """

    field: str | None = None
    agg: Literal["sum", "mean", "median", "min", "max", "count", "distinctCount"] = "sum"
    label: str | None = Field(default=None, max_length=120)
    prefix: str | None = Field(default=None, max_length=8)
    suffix: str | None = Field(default=None, max_length=16)
    decimals: int | None = Field(default=None, ge=0, le=6)
    compact: bool = True
    comparison: Literal["none", "target", "previous_period"] = "none"
    target: float | None = None
    higher_is_better: bool = True
    value_size: Literal["auto", "sm", "md", "lg", "xl"] = "auto"
    trend: DashboardKpiTrend | None = None


class DashboardTableColumn(BaseModel):
    """One column a ``type == "table"`` tile shows, in display order.

    ``label`` replaces the column name in the header. ``decimals`` (None =
    auto) and ``thousands`` format the column's numbers; text cells ignore them.
    """

    field: str = Field(min_length=1)
    label: str | None = Field(default=None, max_length=120)
    decimals: int | None = Field(default=None, ge=0, le=6)
    thousands: bool = True


class DashboardTableConfig(BaseModel):
    """Rows config for a ``type == "table"`` tile.

    ``columns`` empty shows every column of the source. ``sort_by`` is the
    default sort, applied in ``sort_direction`` to every listed column (one
    polars-gw ``sort`` step); a viewer's header click replaces it for the
    session and is not saved, nor is the page they are on.
    """

    columns: list[DashboardTableColumn] = Field(default_factory=list)
    sort_by: list[str] = Field(default_factory=list)
    sort_direction: Literal["ascending", "descending"] = "ascending"
    page_size: int = Field(default=25, ge=5, le=500)


class DashboardChartFormat(BaseModel):
    """How a ``type == "viz"`` tile presents its chart, without touching the saved chart.

    ``number_format`` and ``time_format`` are d3-format and d3-time-format strings handed to
    Graphic Walker as the drawn copy's ``layout.format``; ``x_title`` and ``y_title`` become the
    display name of the field that ends the columns and rows shelves, which is what Graphic
    Walker writes as the axis title (an aggregated measure keeps its aggregation: ``sum(<title>)``).
    None keeps the chart's own. The same chart on two tiles can be formatted differently.
    """

    number_format: str | None = Field(default=None, max_length=64)
    time_format: str | None = Field(default=None, max_length=64)
    x_title: str | None = Field(default=None, max_length=120)
    y_title: str | None = Field(default=None, max_length=120)


DASHBOARD_IMAGE_MAX_BYTES = 300 * 1024
DASHBOARD_IMAGES_TOTAL_MAX_BYTES = 2 * 1024 * 1024
DASHBOARD_IMAGE_ALT_MAX_LENGTH = 300
_DASHBOARD_IMAGE_TYPES = {
    "image/png": "PNG",
    "image/jpeg": "JPEG",
    "image/webp": "WebP",
    "image/gif": "GIF",
    "image/svg+xml": "SVG",
}
_DATA_URL_HEADER = re.compile(r"data:([\w.+-]+/[\w.+-]+);base64")
# The header and a little slack over the base64 of the largest image allowed.
_MAX_DATA_URL_LENGTH = (DASHBOARD_IMAGE_MAX_BYTES + 2) // 3 * 4 + 64


def _byte_size(n: int) -> str:
    """A byte count as a user reads it, rounded up so a size just over a cap never reads as the cap:
    ``412 KB``, ``2.1 MB``."""
    if n > 1024 * 1024:
        return f"{math.ceil(n * 10 / (1024 * 1024)) / 10:g} MB"
    if n == 1024 * 1024:
        return "1 MB"
    return f"{max(1, math.ceil(n / 1024))} KB"


def _base64_size(payload: str) -> int:
    """The number of bytes a base64 payload decodes to, from its length alone."""
    return len(payload) * 3 // 4 - (2 if payload.endswith("==") else 1 if payload.endswith("=") else 0)


def _image_holds(mime: str, data: bytes) -> bool:
    if mime == "image/png":
        return data.startswith(b"\x89PNG\r\n\x1a\n")
    if mime == "image/jpeg":
        return data.startswith(b"\xff\xd8\xff")
    if mime == "image/gif":
        return data[:6] in (b"GIF87a", b"GIF89a")
    if mime == "image/webp":
        return data[:4] == b"RIFF" and data[8:12] == b"WEBP"
    try:
        return "<svg" in data.decode("utf-8-sig").lower()
    except UnicodeDecodeError:
        return False


def _split_data_url(data_url: str) -> tuple[str | None, str]:
    """A base64 data URL's media type (None when the header is not one) and its payload."""
    comma = data_url.find(",", 0, 256)
    match = _DATA_URL_HEADER.fullmatch(data_url[:comma]) if comma >= 0 else None
    return (match.group(1) if match else None), data_url[comma + 1 :]


def dashboard_image_size(data_url: str) -> int:
    """The image bytes an image tile's ``data_url`` holds, from its length."""
    return _base64_size(_split_data_url(data_url)[1])


def validate_dashboard_image(data_url: str) -> str:
    """Refuse a ``data_url`` that is not a base64 data URL of a PNG, JPEG, WebP, GIF or SVG image
    holding at most ``DASHBOARD_IMAGE_MAX_BYTES``, or whose bytes do not decode to that type."""
    mime, payload = _split_data_url(data_url)
    if mime not in _DASHBOARD_IMAGE_TYPES:
        raise ValueError("the image is not a PNG, JPEG, WebP, GIF or SVG image (expected a base64 data:image/... URL)")
    size = _base64_size(payload)
    if len(data_url) > _MAX_DATA_URL_LENGTH or size > DASHBOARD_IMAGE_MAX_BYTES:
        raise ValueError(
            f"the image is {_byte_size(size)}; an image may be at most {_byte_size(DASHBOARD_IMAGE_MAX_BYTES)}. "
            "Choose a smaller image"
        )
    try:
        data = base64.b64decode(payload, validate=True)
    except (binascii.Error, ValueError):
        raise ValueError("the image could not be read: its data is not valid base64") from None
    if not _image_holds(mime, data):
        raise ValueError(f"the image does not hold {_DASHBOARD_IMAGE_TYPES[mime]} data, though it says it does")
    return data_url


def _reading_stored(info: ValidationInfo) -> bool:
    """True while a stored layout is read back (``context={"stored": True}``): save-time limits, which may
    tighten after a row was written, are not applied to it again."""
    return bool(info.context and info.context.get("stored"))


def _checked_dashboard_image(data_url: str, info: ValidationInfo) -> str:
    return data_url if _reading_stored(info) else validate_dashboard_image(data_url)


class DashboardTileImage(BaseModel):
    """The picture a ``type == "image"`` tile shows, stored in the layout itself.

    ``data_url`` is a base64 ``data:`` URL of a PNG, JPEG, WebP, GIF or SVG image of at most
    ``DASHBOARD_IMAGE_MAX_BYTES`` (the browser scales a large raster down before it is sent); a
    layout holds at most ``DASHBOARD_IMAGES_TOTAL_MAX_BYTES`` of images in all. The frontend only
    ever shows it as an ``<img>`` source, where an SVG runs no script. ``fit`` "contain" shows the
    whole image, never larger than its own size; "cover" fills the tile and crops. ``alt`` is the
    text a screen reader reads. It holds no machine-local id, so it travels in a project as is.
    """

    data_url: Annotated[str, AfterValidator(_checked_dashboard_image)]
    alt: str | None = Field(default=None, max_length=DASHBOARD_IMAGE_ALT_MAX_LENGTH)
    fit: Literal["contain", "cover"] = "contain"


class DashboardTile(BaseModel):
    """One tile on a dashboard canvas.

    ``id`` is a client-generated UUID, stable across saves so the frontend
    can preserve component state on layout updates. ``type`` discriminates
    tile kinds: ``"viz"`` renders a saved visualization (uses ``viz_id`` /
    ``chart_index``; ``title`` replaces the chart's name as the tile's heading
    and ``show_title`` False hides the heading from viewers; ``chart_format`` formats its
    numbers, dates and axis titles); ``"text"`` renders user-authored Markdown from
    ``text_md``; ``"separator"`` draws a rule to break the page into
    sections (``orientation``, ``thickness`` in px and ``line_color`` style
    it); ``"kpi"`` shows one headline aggregate configured by ``kpi``
    (``chart_index`` is ignored; ``kpi`` None is an unconfigured placeholder);
    ``"table"`` shows the source's rows, paged and sorted on the worker,
    configured by ``table`` (None = every column, default page size);
    ``"filter"`` shows the control of the layout filter whose ``id`` is
    ``filter_id`` (a layout-internal id, so it travels in a project as is);
    a filter so placed is not shown in the filter strip, and it reads no data;
    ``"image"`` shows the picture in ``image`` (None: an empty tile, blank to viewers), reads no
    data and takes no filter or note.

    ``note_md`` is an optional Markdown note a chart, KPI, table or filter tile shows behind
    an info icon (a definition or a caveat); it holds no machine-local id, so it travels in
    a project as is. ``model_written`` marks a ``text_md`` or ``note_md`` the AI dashboard builder
    wrote and no person has edited since; the frontend renders it without images or links.

    A KPI or table tile reads either a catalog table directly (``table_id``)
    or a saved chart's data source (``viz_id``, how a SQL source is reached),
    never both. Type-irrelevant fields are simply ignored.

    ``tab_id`` names the layout tab the tile is on (``None`` on a layout without
    tabs); ``x``/``y`` are positions on that tab's own canvas.
    """

    id: str
    type: Literal["viz", "text", "separator", "kpi", "table", "filter", "image"] = "viz"
    viz_id: int | None = None
    table_id: int | None = None
    chart_index: int = 0
    title: str | None = Field(default=None, max_length=120)
    show_title: bool = True
    chart_format: DashboardChartFormat | None = None
    text_md: str | None = None
    note_md: str | None = Field(default=None, max_length=4000)
    model_written: bool = False
    bg_color: str | None = None
    text_color: str | None = None
    orientation: Literal["horizontal", "vertical"] = "horizontal"
    thickness: int | None = Field(default=None, ge=1, le=24)
    line_color: str | None = None
    kpi: DashboardKpi | None = None
    table: DashboardTableConfig | None = None
    filter_id: str | None = None
    image: DashboardTileImage | None = None
    tab_id: str | None = None
    x: int
    y: int
    w: int
    h: int

    @model_validator(mode="after")
    def _one_source(self) -> "DashboardTile":
        if self.type in ("kpi", "table") and self.viz_id is not None and self.table_id is not None:
            raise ValueError(f"tile '{self.id}' reads a chart or a table, not both (viz_id and table_id are set)")
        if self.type == "filter" and not self.filter_id:
            raise ValueError(f"filter tile '{self.id}' names no filter (filter_id is not set)")
        return self


class DashboardGrid(BaseModel):
    """Grid resolution a layout was placed on.

    Version 1 layouts used 12 columns; the frontend scales them onto the
    current 48-column grid on load and saves them back as version 2.
    """

    cols: int = 48
    row_height: int = 40
    version: int = 2


class DashboardFilter(BaseModel):
    """Dashboard-level filter applied to one or more tiles.

    ``datasource_id`` (optional) binds the filter to a ``CatalogTable``;
    only tiles whose visualization reads from the same table are eligible
    targets, and the field picker is populated from that table's
    ``schema_columns``. Filters without ``datasource_id`` are legacy /
    "untied" — they apply on field-name match alone.

    ``scope`` widens a bound filter beyond its own table: ``"datasource"``
    (default) applies only to tiles reading from ``datasource_id``, while
    ``"all"`` applies to every targeted tile whose data has a column named
    ``field_name`` of a compatible type — the datasource then only supplies
    the value list.

    ``datasource_viz_id`` (optional, never with ``datasource_id``) binds the
    filter to a saved SQL chart's source instead, for a query that has no
    table: the fields and values come from that chart's source, and scope
    ``"datasource"`` reaches the tiles reading that chart.

    ``state`` carries widget-specific values (selected categorical values,
    a date range, a numeric range). The frontend injects these as a
    ``filter`` workflow step at the front of every targeted tile's GW
    payload before forwarding to ``/visualizations/{viz_id}/compute``.
    ``multiple`` False makes a categorical filter single-select: the state
    keeps its ``selected`` list, holding at most one value.
    """

    id: str
    field_name: str
    label: str | None = None
    kind: Literal["categorical", "date_range", "numeric_range"]
    state: dict[str, Any] = Field(default_factory=dict)
    target: Literal["all", "tiles"] = "all"
    target_tile_ids: list[str] = Field(default_factory=list)
    datasource_id: int | None = None
    datasource_viz_id: int | None = None
    scope: Literal["datasource", "all"] = "datasource"
    multiple: bool = True

    @model_validator(mode="after")
    def _one_datasource(self) -> "DashboardFilter":
        if self.datasource_id is not None and self.datasource_viz_id is not None:
            raise ValueError(
                f"filter '{self.id}' reads a table or a chart, not both (datasource_id and datasource_viz_id are set)"
            )
        return self


class DashboardColorAssignment(BaseModel):
    """The colour one value of a chart colour field has on every chart tile of a dashboard.

    ``slot`` indexes the frontend's categorical chart palette (``vizTheme.ts``, the same slot in
    light and dark). The frontend gives a value the first free slot when a tile first draws it and
    stores it with the author's next edit; a value never gets a second entry, and one without an
    entry past the palette's last slot is drawn grey. Field names and values only, nothing
    machine-local, so the list travels in a project as is.
    """

    field: str = Field(min_length=1, max_length=255)
    value: StrictStr | StrictBool | StrictInt | StrictFloat | None
    slot: int = Field(ge=0, le=255)


def _color_value_key(value: str | bool | int | float | None) -> tuple[str, object]:
    """A value's identity as the frontend matches it: 1 and 1.0 are one value, 1 and "1" two."""
    if isinstance(value, bool):
        return ("boolean", value)
    if isinstance(value, int | float):
        return ("number", float(value))
    return (type(value).__name__, value)


DASHBOARD_AUTO_REFRESH_MIN_SECONDS = 60
DASHBOARD_AUTO_REFRESH_MAX_SECONDS = 24 * 60 * 60


class DashboardTab(BaseModel):
    """One tab of a dashboard, a canvas of its own. ``id`` is layout-internal, so it travels in a
    project as is."""

    id: str = Field(min_length=1, max_length=64)
    title: str = Field(min_length=1, max_length=60)


class DashboardLayout(BaseModel):
    """A dashboard's canvas.

    ``auto_refresh_seconds`` is the interval a viewer's page refreshes its data at by default
    (``None``: off). A viewer may change or pause it for their own session; it is never shorter
    than a minute, so an open dashboard cannot hammer the worker.

    ``tabs`` (ordered) splits the dashboard into canvases; each tile names its tab in ``tab_id``.
    No tabs is one canvas. A save must place every tile on a tab of the layout (the catalog service
    checks it); a stored layout whose tile names no known tab still reads, and the frontend shows that
    tile on the first tab until the author's next edit stores it there. The image limits and the one
    colour per value rule are save-time checks too: a stored layout read with ``context={"stored": True}``
    skips them.
    """

    tiles: list[DashboardTile] = Field(default_factory=list)
    grid: DashboardGrid = Field(default_factory=DashboardGrid)
    filters: list[DashboardFilter] = Field(default_factory=list)
    color_assignments: list[DashboardColorAssignment] = Field(default_factory=list, max_length=5000)
    auto_refresh_seconds: int | None = Field(
        default=None, ge=DASHBOARD_AUTO_REFRESH_MIN_SECONDS, le=DASHBOARD_AUTO_REFRESH_MAX_SECONDS
    )
    tabs: list[DashboardTab] = Field(default_factory=list, max_length=50)

    @model_validator(mode="after")
    def _images_fit(self, info: ValidationInfo) -> "DashboardLayout":
        if _reading_stored(info):
            return self
        total = sum(dashboard_image_size(t.image.data_url) for t in self.tiles if t.image is not None)
        if total > DASHBOARD_IMAGES_TOTAL_MAX_BYTES:
            raise ValueError(
                f"the images on this dashboard take {_byte_size(total)}; a dashboard may hold at most "
                f"{_byte_size(DASHBOARD_IMAGES_TOTAL_MAX_BYTES)} of images. Remove or replace an image"
            )
        return self

    @field_validator("color_assignments")
    @classmethod
    def _one_colour_per_value(
        cls, assignments: list[DashboardColorAssignment], info: ValidationInfo
    ) -> list[DashboardColorAssignment]:
        if _reading_stored(info):
            return assignments
        seen: set[tuple[str, tuple[str, object]]] = set()
        for a in assignments:
            key = (a.field, _color_value_key(a.value))
            if key in seen:
                raise ValueError(f"value {a.value!r} of field '{a.field}' has more than one colour")
            seen.add(key)
        return assignments


class DashboardCreate(BaseModel):
    name: str
    description: str | None = None
    namespace_id: int | None = None
    layout: DashboardLayout = Field(default_factory=DashboardLayout)


class DashboardUpdate(BaseModel):
    name: str | None = None
    description: str | None = None
    namespace_id: int | None = None
    layout: DashboardLayout | None = None
    # Optimistic-concurrency token: echo the ``layout_version`` from the last GET/PUT.
    expected_layout_version: int | None = None


class DashboardOut(BaseModel):
    id: int
    name: str
    description: str | None = None
    layout: DashboardLayout
    layout_version: int
    namespace_id: int | None = None
    namespace_name: str | None = None
    created_by: int | None = None
    created_at: datetime
    updated_at: datetime
    access: AccessInfo | None = None
    # Which catalog keeps the row; a remote catalog's row carries the negatives of its ids there.
    source: Literal["local", "hub"] = "local"

    model_config = ConfigDict(from_attributes=True)


# ==================== Catalog Overview ====================


class TableFavoriteOut(BaseModel):
    id: int
    user_id: int
    table_id: int
    created_at: datetime

    model_config = ConfigDict(from_attributes=True)


# ==================== Schedule Schemas ====================


def _schedule_backend(value: str | None) -> str | None:
    """A schedule's backend becomes the value of the run command's ``--backend``, so it may not read as an option."""
    stripped = (value or "").strip()
    if stripped.startswith("-") or len(stripped) > 255:
        raise ValueError("A backend id cannot start with '-' and is at most 255 characters long.")
    return value


ScheduleBackend = Annotated[str | None, AfterValidator(_schedule_backend)]


class FlowScheduleCreate(BaseModel):
    registration_id: int
    schedule_type: Literal["interval", "cron", "table_trigger", "table_set_trigger"]
    interval_seconds: int | None = None
    cron_expression: str | None = None
    cron_timezone: str | None = None
    trigger_table_id: int | None = None
    trigger_table_ids: list[int] | None = None
    enabled: bool = True
    name: str | None = None
    description: str | None = None
    backend: ScheduleBackend = None


class FlowScheduleUpdate(BaseModel):
    enabled: bool | None = None
    interval_seconds: int | None = None
    cron_expression: str | None = None
    cron_timezone: str | None = None
    name: str | None = None
    description: str | None = None
    backend: ScheduleBackend = None


class FlowScheduleOut(BaseModel):
    id: int
    registration_id: int
    owner_id: int
    enabled: bool
    name: str | None = None
    description: str | None = None
    schedule_type: Literal["interval", "cron", "table_trigger", "table_set_trigger"]
    interval_seconds: int | None = None
    cron_expression: str | None = None
    cron_timezone: str | None = None
    trigger_table_id: int | None = None
    trigger_table_name: str | None = None
    trigger_namespace_id: int | None = None
    trigger_namespace_name: str | None = None
    trigger_full_table_name: str | None = None
    trigger_table_ids: list[int] = Field(default_factory=list)
    trigger_table_names: list[str] = Field(default_factory=list)
    trigger_full_table_names: list[str] = Field(default_factory=list)
    backend: str | None = None
    disabled_reason: str | None = None
    last_triggered_at: datetime | None = None
    last_trigger_table_updated_at: datetime | None = None
    created_at: datetime
    updated_at: datetime
    # Which catalog keeps the row; a remote catalog's row carries the negative of its id there as ``id``.
    source: Literal["local", "hub"] = "local"

    model_config = ConfigDict(from_attributes=True)


class CronValidationRequest(BaseModel):
    cron_expression: str | None = None
    cron_timezone: str | None = None


class CronValidationResult(BaseModel):
    """Result of validating a cron expression (+ optional timezone) against the
    same croniter rules the create/update path enforces. ``valid`` drives the
    builder's submit gate; ``error`` is the backend's message when invalid."""

    valid: bool
    error: str | None = None


# ==================== Active Run Schemas ====================


class ActiveFlowRun(BaseModel):
    id: int
    registration_id: int | None = None
    flow_name: str
    flow_path: str | None = None
    user_id: int
    started_at: datetime
    nodes_completed: int = 0
    number_of_nodes: int = 0
    run_type: RunType = "in_designer_run"
    schedule_id: int | None = None
    remote_run_id: str | None = None
    # Which catalog keeps the row; a remote catalog's row carries the negative of its id there as ``id``.
    source: Literal["local", "hub"] = "local"

    model_config = ConfigDict(from_attributes=True)


# ==================== Catalog Overview ====================


class CatalogStats(BaseModel):
    total_namespaces: int = 0
    total_flows: int = 0
    total_runs: int = 0
    total_favorites: int = 0
    total_table_favorites: int = 0
    total_artifacts: int = 0
    total_tables: int = 0
    total_virtual_tables: int = 0
    total_schedules: int = 0
    recent_runs: list[FlowRunOut] = Field(default_factory=list)
    favorite_flows: list[FlowRegistrationOut] = Field(default_factory=list)
    favorite_tables: list[CatalogTableOut] = Field(default_factory=list)
    active_runs: list[ActiveFlowRun] = Field(default_factory=list)


# ==================== Scheduler Status ====================


class SchedulerStatusOut(BaseModel):
    """A scheduler's status; ``place`` says whose it is once a remote catalog's is listed beside this install's.

    ``note`` says where schedules run when this one is not running, in the words of the server's extension;
    ``stopped_by_hand`` that it was stopped from the editor since its core started, so it can be started again there.
    """

    place: str | None = None
    active: bool
    note: str | None = None
    stopped_by_hand: bool = False
    holder_id: str | None = None
    started_at: datetime | None = None
    heartbeat_at: datetime | None = None
    is_embedded: bool | None = None


class CatalogOverview(BaseModel):
    """Everything the catalog screen loads on mount, served from one DB session."""

    stats: CatalogStats
    tree: list[NamespaceTree] = Field(default_factory=list)
    flows: list[FlowRegistrationOut] = Field(default_factory=list)
    tables: list[CatalogTableOut] = Field(default_factory=list)
    favorites: list[FlowRegistrationOut] = Field(default_factory=list)
    schedules: list[FlowScheduleOut] = Field(default_factory=list)
    active_runs: list[ActiveFlowRun] = Field(default_factory=list)
    runs: PaginatedFlowRuns
    scheduler: SchedulerStatusOut
    schedulers: list[SchedulerStatusOut] = Field(default_factory=list)
    default_namespace_id: int | None = None


NotebookCellType = Literal["python", "sql", "markdown"]


class NotebookCellModel(BaseModel):
    """A single notebook cell. ``source`` holds code / SQL / markdown text;
    ``metadata`` carries per-cell extras (e.g. SQL ``max_rows``, collapsed flag).
    Transient execution output is never persisted here — it lives client-side."""

    id: str
    type: NotebookCellType
    source: str = ""
    metadata: dict = Field(default_factory=dict)


class NotebookCreate(BaseModel):
    name: str
    namespace_id: int | None = None
    description: str | None = None
    cells: list[NotebookCellModel] = Field(default_factory=list)
    default_kernel_id: str | None = None


class NotebookUpdate(BaseModel):
    """Full-document PUT. Only provided fields are applied (``model_fields_set``)."""

    name: str | None = None
    namespace_id: int | None = None
    description: str | None = None
    cells: list[NotebookCellModel] | None = None
    default_kernel_id: str | None = None


class NotebookOut(BaseModel):
    id: int
    name: str
    description: str | None = None
    namespace_id: int | None = None
    cells: list[NotebookCellModel] = Field(default_factory=list)
    default_kernel_id: str | None = None
    owner_id: int
    created_at: datetime
    updated_at: datetime
    namespace_name: str | None = None
    access: AccessInfo | None = None
    # Which catalog keeps the row; a remote catalog's row carries the negatives of its ids there.
    source: Literal["local", "hub"] = "local"

    model_config = ConfigDict(from_attributes=True)


class NotebookSummaryOut(BaseModel):
    """Lightweight listing DTO — omits ``cells`` for the notebook selector."""

    id: int
    name: str
    description: str | None = None
    namespace_id: int | None = None
    default_kernel_id: str | None = None
    owner_id: int
    created_at: datetime
    updated_at: datetime
    namespace_name: str | None = None
    access: AccessInfo | None = None
    # Which catalog keeps the row; a remote catalog's row carries the negatives of its ids there.
    source: Literal["local", "hub"] = "local"

    model_config = ConfigDict(from_attributes=True)


# ==================== Notification Schemas ====================

NotificationChannelType = Literal["slack", "discord", "teams", "generic"]

# Free-form name, trimmed so a whitespace-only name is rejected rather than stored.
NotificationName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=255)]


class NotificationChannelCreate(BaseModel):
    name: NotificationName
    channel_type: NotificationChannelType
    webhook_url: str
    enabled: bool = True


class NotificationChannelUpdate(BaseModel):
    """Partial update — ``None`` means "leave unchanged" for every field."""

    name: NotificationName | None = None
    channel_type: NotificationChannelType | None = None
    webhook_url: str | None = None
    enabled: bool | None = None


class NotificationChannelOut(BaseModel):
    """A channel as the API returns it.

    The webhook URL is a credential (anyone holding it can post to the workspace),
    so it is *never* returned — only ``webhook_url_preview``, a masked form that is
    enough for a human to tell two channels apart.
    """

    id: int
    owner_id: int
    name: str
    channel_type: str
    webhook_url_preview: str
    enabled: bool
    created_at: datetime
    updated_at: datetime


class NotificationRuleCreate(BaseModel):
    """Scope narrows in order: ``schedule_id`` ⇒ that schedule; else ``registration_id``
    ⇒ that flow; else every run the owner triggers. The two scope keys are mutually
    exclusive — setting both is rejected."""

    channel_id: int
    registration_id: int | None = None
    schedule_id: int | None = None
    on_failure: bool = True
    on_success: bool = False
    on_recovery: bool = True
    enabled: bool = True


class NotificationRuleUpdate(BaseModel):
    """Partial update. The rule's scope (registration/schedule) is immutable — a rule
    for a different flow is a different rule."""

    channel_id: int | None = None
    on_failure: bool | None = None
    on_success: bool | None = None
    on_recovery: bool | None = None
    enabled: bool | None = None


class NotificationRuleOut(BaseModel):
    id: int
    owner_id: int
    channel_id: int
    # Resolved for display; None when the referent no longer exists.
    channel_name: str | None = None
    channel_type: str | None = None
    registration_id: int | None = None
    flow_name: str | None = None
    schedule_id: int | None = None
    schedule_name: str | None = None
    on_failure: bool
    on_success: bool
    on_recovery: bool
    enabled: bool
    created_at: datetime
    updated_at: datetime


class NotificationTestResult(BaseModel):
    """Outcome of a webhook test. A delivery failure is a result, not an HTTP error."""

    ok: bool
    error: str | None = None


class NotificationChannelTestRequest(BaseModel):
    """Pre-save test: the URL is still plaintext in the request, nothing is stored."""

    channel_type: NotificationChannelType
    webhook_url: str


class NotificationHistoryItem(BaseModel):
    """One outbox row, flattened for the history table."""

    id: int
    event_type: str
    run_id: int | None = None
    flow_name: str | None = None
    channel_name: str | None = None
    status: str
    attempts: int
    last_error: str | None = None
    created_at: datetime
    sent_at: datetime | None = None


# Rebuild forward-referenced models
CatalogTableOut.model_rebuild()
ExternalTableDetail.model_rebuild()
FlowRegistrationOut.model_rebuild()
NamespaceTree.model_rebuild()
CatalogStats.model_rebuild()
PaginatedFlowRuns.model_rebuild()
