import datetime
import uuid

import sqlalchemy as sa
from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import relationship
from sqlalchemy.sql import func

from shared.models import RunType

Base = declarative_base()


class User(Base):
    __tablename__ = "users"

    id = Column(Integer, primary_key=True, index=True)
    username = Column(String, unique=True, index=True)
    email = Column(String, unique=True, index=True)
    full_name = Column(String)
    hashed_password = Column(String)
    disabled = Column(Boolean, default=False)
    is_admin = Column(Boolean, default=False)
    must_change_password = Column(Boolean, default=True)


class Secret(Base):
    __tablename__ = "secrets"

    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, index=True)
    encrypted_value = Column(Text)
    iv = Column(String)
    user_id = Column(Integer, ForeignKey("users.id"))


class DatabaseConnection(Base):
    __tablename__ = "database_connections"

    id = Column(Integer, primary_key=True, index=True)
    connection_name = Column(String, index=True)
    database_type = Column(String)
    username = Column(String)
    host = Column(String)
    port = Column(Integer)
    database = Column(String, default=None)
    ssl_enabled = Column(Boolean, default=False)
    password_id = Column(Integer, ForeignKey("secrets.id"))
    user_id = Column(Integer, ForeignKey("users.id"))
    # Snowflake only (NULL for every other dialect): what the secret is, and the session's role and warehouse.
    auth_method = Column(String, nullable=True)
    role = Column(String, nullable=True)
    warehouse = Column(String, nullable=True)


class CloudStorageConnection(Base):
    __tablename__ = "cloud_storage_connections"

    id = Column(Integer, primary_key=True, index=True)
    connection_name = Column(String, index=True, nullable=False)
    storage_type = Column(String, nullable=False)  # 's3', 'adls', 'gcs'
    auth_method = Column(String, nullable=False)  # 'access_key', 'iam_role', etc.

    # AWS S3 fields
    aws_region = Column(String, nullable=True)
    aws_access_key_id = Column(String, nullable=True)
    aws_secret_access_key_id = Column(Integer, ForeignKey("secrets.id"), nullable=True)
    aws_session_token_id = Column(Integer, ForeignKey("secrets.id"), nullable=True)
    aws_role_arn = Column(String, nullable=True)
    aws_allow_unsafe_html = Column(Boolean, nullable=True)
    aws_profile = Column(String, nullable=True)  # aws-cli only; NULL uses boto3's default credential chain

    # Azure ADLS fields
    azure_account_name = Column(String, nullable=True)
    azure_account_key_id = Column(Integer, ForeignKey("secrets.id"), nullable=True)
    azure_tenant_id = Column(String, nullable=True)
    azure_client_id = Column(String, nullable=True)
    azure_client_secret_id = Column(Integer, ForeignKey("secrets.id"), nullable=True)
    azure_sas_token_id = Column(Integer, ForeignKey("secrets.id"), nullable=True)

    # Google Cloud Storage fields
    gcs_service_account_key_id = Column(Integer, ForeignKey("secrets.id"), nullable=True)
    gcs_project_id = Column(String, nullable=True)

    # Common fields
    endpoint_url = Column(String, nullable=True)
    extra_config = Column(Text, nullable=True)  # JSON field for additional config
    verify_ssl = Column(Boolean, default=True)

    # Metadata
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)


class CloudStoragePermission(Base):
    __tablename__ = "cloud_storage_permissions"

    id = Column(Integer, primary_key=True, index=True)
    connection_id = Column(Integer, ForeignKey("cloud_storage_connections.id"), nullable=False)
    resource_path = Column(String, nullable=False)  # e.g., "s3://bucket-name"
    can_read = Column(Boolean, default=True)
    can_write = Column(Boolean, default=False)
    can_delete = Column(Boolean, default=False)
    can_list = Column(Boolean, default=True)


class Kernel(Base):
    __tablename__ = "kernels"

    id = Column(String, primary_key=True, index=True)
    name = Column(String, nullable=False)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    packages = Column(Text, default="[]")  # JSON-serialized list of package names
    # JSON list of {name, version} baked into the derived image; empty on legacy kernels until edited.
    resolved_packages = Column(Text, default="[]")
    cpu_cores = Column(Float, default=2.0)
    memory_gb = Column(Float, default=4.0)
    gpu = Column(Boolean, default=False)
    image_flavour = Column(String, nullable=False, default="base")
    custom_image = Column(String, nullable=True)
    # Scratch registration that cell-published artifacts are attributed to; SET NULL keeps the kernel row.
    scratch_flow_registration_id = Column(
        Integer,
        ForeignKey("flow_registrations.id", ondelete="SET NULL"),
        nullable=True,
    )
    # Names the token of the kernel's current run; null while the kernel is stopped.
    token_id = Column(String, nullable=True)
    created_at = Column(DateTime, default=func.now(), nullable=False)


class ConfiguredBackend(Base):
    """One configured worker: a compute backend core reaches by id, at its own URL, with its own token.

    - ``id``: the backend id a flow saves, ``worker:<name>``.
    - ``url``: the worker's base URL, without a trailing slash.
    - ``token``: the bearer token as ``encrypt_secret`` ciphertext, never the token itself; ``None`` on a hub-filled
      row.
    - ``ca_cert``: the PEM of the CA core trusts for a non-public worker certificate, else ``None``.
    - ``shares_core_disk``: the worker sees core's files, so core offers it ``file`` whatever it declares.
    - ``remote_id``: the backend's id at the controller that filled the row (a hub's compute node id); ``None`` on a
      row added by hand. A filled row stores no token and no CA: the registry asks the controller for a short-lived
      token when the backend is used.
    - ``account_user_id``: on a filled row, the local user whose account the row is for, whose session at the
      controller mints those tokens.

    The built-in ``local`` and ``worker`` are never rows. The registry reads a row on the first lookup of its id.
    """

    __tablename__ = "compute_backends"

    id = Column(String, primary_key=True)
    url = Column(String, nullable=False)
    token = Column(Text, nullable=True)
    ca_cert = Column(Text, nullable=True)
    shares_core_disk = Column(Boolean, nullable=False, default=False, server_default=sa.false())
    remote_id = Column(Integer, nullable=True)
    account_user_id = Column(Integer, nullable=True)


# ==================== Catalog Models ====================


class CatalogNamespace(Base):
    """Unity Catalog-style hierarchical namespace: catalog -> schema -> (flows live here).

    level 0 = catalog, level 1 = schema. Flows are registered under a schema
    via FlowRegistration.namespace_id.
    """

    __tablename__ = "catalog_namespaces"

    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, nullable=False, index=True)
    parent_id = Column(Integer, ForeignKey("catalog_namespaces.id"), nullable=True)
    level = Column(Integer, nullable=False, default=0)  # 0=catalog, 1=schema
    description = Column(Text, nullable=True)
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    # Seeded system namespaces show to every user as tree containers; contents stay per-user filtered.
    is_public = Column(Boolean, nullable=False, default=False, server_default="0")
    # A catalog, or a schema of one, that another provider keeps (an ``external_catalogs`` row says how to reach it).
    kept_elsewhere = Column(Boolean, nullable=False, default=False, server_default="0")
    # Set on a kept-elsewhere schema the other catalog stopped listing; the row stays until a person removes it.
    gone_since = Column(DateTime, nullable=True)
    # Per-catalog object storage (level-0 only; schemas/tables inherit). NULL ⇒ local filesystem.
    storage_uri = Column(String, nullable=True)
    storage_connection_name = Column(String, nullable=True)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)

    __table_args__ = (UniqueConstraint("name", "parent_id", name="uq_namespace_name_parent"),)


class ExternalCatalog(Base):
    """How a catalog kept by another provider is reached. Its level-0 namespace and that catalog's schemas are ordinary
    rows marked ``kept_elsewhere``; the sign-in is one secret of the owner's."""

    __tablename__ = "external_catalogs"

    id = Column(Integer, primary_key=True, index=True)
    namespace_id = Column(Integer, ForeignKey("catalog_namespaces.id"), nullable=False, unique=True)
    kind = Column(String, nullable=False, default="iceberg_rest")
    uri = Column(String, nullable=False)
    warehouse = Column(String, nullable=True)
    # "none", "token" or "client_credentials"; the token or the client secret is the secret's value.
    sign_in = Column(String, nullable=False, default="none")
    client_id = Column(String, nullable=True)
    scope = Column(String, nullable=True)
    token_endpoint = Column(String, nullable=True)
    secret_id = Column(Integer, ForeignKey("secrets.id"), nullable=True)
    synced_at = Column(DateTime, nullable=True)
    sync_error = Column(Text, nullable=True)
    not_shown = Column(Integer, nullable=False, default=0, server_default="0")
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)


class FlowRegistration(Base):
    """Persistent registry entry for a flow. Links a flow file path to catalog metadata."""

    __tablename__ = "flow_registrations"

    id = Column(Integer, primary_key=True, index=True)
    # Survives delete+recreate, so SQLite reusing a deleted id never pulls another flow's runs in.
    flow_uuid = Column(String(36), nullable=False, unique=True, default=lambda: str(uuid.uuid4()))
    name = Column(String, nullable=False, index=True)
    description = Column(Text, nullable=True)
    flow_path = Column(String, nullable=False)
    namespace_id = Column(Integer, ForeignKey("catalog_namespaces.id"), nullable=True)
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    # True when the flow has exactly one api_response node (publishable as a data API); set on save.
    is_api_compatible = Column(Boolean, default=False, nullable=False, server_default="0")
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)


class WorkspaceProject(Base):
    """A git-friendly project folder mirroring this install's flows/connections/schedules.

    The folder is a deterministic, secret-free projection of the catalog DB. The DB stays
    the runtime source of truth; this row just maps it to its on-disk project tree.
    """

    __tablename__ = "workspace_projects"

    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, nullable=False)
    folder_path = Column(String, nullable=False)
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    is_active = Column(Boolean, default=False, nullable=False)
    # HEAD last projected/imported; differs from the live HEAD only after git changed the tree outside.
    last_synced_head_sha = Column(String(40), nullable=True)
    # Mirrors project.yaml (the source of truth); False leaves catalog tables and global artifacts out.
    track_data_artifacts = Column(Boolean, default=True, nullable=False)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)

    __table_args__ = (
        UniqueConstraint("owner_id", "folder_path", name="uq_project_owner_path"),
        Index(
            "ix_workspace_projects_active_owner",
            "owner_id",
            sqlite_where=sa.text("is_active = 1"),
            postgresql_where=sa.text("is_active = true"),
            unique=True,
        ),
    )


class FlowRun(Base):
    """Persistent record of every flow execution, with a snapshot of the flow version."""

    __tablename__ = "flow_runs"

    id = Column(Integer, primary_key=True, index=True)
    registration_id = Column(Integer, ForeignKey("flow_registrations.id"), nullable=True)
    # Copied from the registration; survives its deletion so old runs stay with the original flow.
    flow_uuid = Column(String(36), nullable=True, index=True)
    flow_name = Column(String, nullable=False)
    flow_path = Column(String, nullable=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    started_at = Column(DateTime, nullable=False)
    ended_at = Column(DateTime, nullable=True)
    success = Column(Boolean, nullable=True)
    # Stopped on purpose before it finished; only read with success False, which a cancelled run keeps.
    cancelled = Column(Boolean, nullable=False, default=False, server_default=sa.false())
    nodes_completed = Column(Integer, default=0)
    number_of_nodes = Column(Integer, default=0)
    duration_seconds = Column(Float, nullable=True)
    run_type: RunType = Column(String, nullable=False, default="in_designer_run")
    pid = Column(Integer, nullable=True)
    schedule_id = Column(Integer, ForeignKey("flow_schedules.id"), nullable=True)
    # YAML snapshot of the flow definition at run time
    flow_snapshot = Column(Text, nullable=True)
    # Where a run executed elsewhere ran, its id there, its log and its version (catalog/run_records.py).
    executed_on = Column(String, nullable=True)
    remote_run_id = Column(String(64), nullable=True)
    log_ref = Column(String, nullable=True)
    flow_version = Column(Integer, nullable=True)
    # JSON-serialised node step results
    node_results_json = Column(Text, nullable=True)
    # Set once the run is evaluated for notifications, whether or not one was sent; NULL means pending.
    notification_processed_at = Column(DateTime, nullable=True)


class FlowFavorite(Base):
    """Allows a user to bookmark/favorite a registered flow."""

    __tablename__ = "flow_favorites"

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    registration_id = Column(Integer, ForeignKey("flow_registrations.id"), nullable=False)
    created_at = Column(DateTime, default=func.now(), nullable=False)

    __table_args__ = (UniqueConstraint("user_id", "registration_id", name="uq_user_favorite"),)


class FlowFollow(Base):
    """Allows a user to follow/subscribe to a registered flow for updates."""

    __tablename__ = "flow_follows"

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    registration_id = Column(Integer, ForeignKey("flow_registrations.id"), nullable=False)
    created_at = Column(DateTime, default=func.now(), nullable=False)

    __table_args__ = (UniqueConstraint("user_id", "registration_id", name="uq_user_follow"),)


class FlowApiEndpoint(Base):
    """Publishes a registered flow as an HTTP data API endpoint.

    At most one endpoint per registered flow. A GET to ``/api/data/{slug}``
    authenticated by a ``FlowApiKey`` runs the flow synchronously and returns the
    data flowing into the flow's single ``api_response`` node.
    """

    __tablename__ = "flow_api_endpoints"

    id = Column(Integer, primary_key=True, index=True)
    registration_id = Column(Integer, ForeignKey("flow_registrations.id"), nullable=False)
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    slug = Column(String, nullable=False, unique=True, index=True)
    enabled = Column(Boolean, default=True, nullable=False, server_default="1")
    # node_id of the flow's api_response node, resolved at publish time.
    response_node_id = Column(Integer, nullable=True)
    # JSON list of typed parameter specs (see schemas/flow_api_schema.py:ApiParamSpec).
    param_schema_json = Column(Text, nullable=True)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)

    __table_args__ = (UniqueConstraint("registration_id", name="uq_api_endpoint_registration"),)


class ApiConsumer(Base):
    """A reusable API client / service account.

    Holds one or more rotatable ``FlowApiKey`` tokens and is granted access to one
    or more published flow endpoints via ``api_consumer_endpoints``. Owned by the
    user who created it (in local/Electron mode everything belongs to ``local_user``).

    ``is_implicit`` marks a consumer auto-created to back a single per-flow "Create
    key" button, so that path shares the one consumer-based auth path. Implicit
    consumers are hidden from the consumers list and deleted with their endpoint.
    """

    __tablename__ = "api_consumers"

    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, nullable=False)
    description = Column(Text, nullable=True)
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    enabled = Column(Boolean, default=True, nullable=False, server_default="1")
    is_implicit = Column(Boolean, default=False, nullable=False, server_default="0")
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)

    __table_args__ = (UniqueConstraint("owner_id", "name", name="uq_api_consumer_owner_name"),)


class ApiConsumerEndpoint(Base):
    """Grant linking an ``ApiConsumer`` to a ``FlowApiEndpoint`` it may call."""

    __tablename__ = "api_consumer_endpoints"

    id = Column(Integer, primary_key=True, index=True)
    consumer_id = Column(Integer, ForeignKey("api_consumers.id", ondelete="CASCADE"), nullable=False, index=True)
    endpoint_id = Column(Integer, ForeignKey("flow_api_endpoints.id", ondelete="CASCADE"), nullable=False, index=True)
    created_at = Column(DateTime, default=func.now(), nullable=False)

    __table_args__ = (UniqueConstraint("consumer_id", "endpoint_id", name="uq_consumer_endpoint"),)


class FlowApiKey(Base):
    """An API key belonging to an ``ApiConsumer``.

    The raw token is shown once at creation; only its SHA-256 hash is stored
    (one-way) so it can never be recovered from the database. Access is decided by
    the consumer's grants (``api_consumer_endpoints``), not by the key itself, so a
    single key can call every endpoint its consumer is granted.
    """

    __tablename__ = "flow_api_keys"

    id = Column(Integer, primary_key=True, index=True)
    # Nullable only for migration 018's add-then-backfill; every row has one once it has run.
    consumer_id = Column(Integer, ForeignKey("api_consumers.id", ondelete="CASCADE"), nullable=True, index=True)
    # Display and back-compat only (a per-flow key's endpoint); the grant check alone authorizes.
    endpoint_id = Column(Integer, ForeignKey("flow_api_endpoints.id"), nullable=True, index=True)
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    name = Column(String, nullable=False)
    key_hash = Column(String, nullable=False, unique=True, index=True)
    key_prefix = Column(String, nullable=False)  # display only, e.g. "ffk_ab12…"
    enabled = Column(Boolean, default=True, nullable=False, server_default="1")
    last_used_at = Column(DateTime, nullable=True)
    expires_at = Column(DateTime, nullable=True)
    created_at = Column(DateTime, default=func.now(), nullable=False)


class DeltaShare(Base):
    """A Delta Sharing share: catalog tables served to outside tools over the Delta Sharing protocol.

    ``name`` is what a recipient sees and addresses (``/delta-sharing/shares/{name}``). The owner may add only
    tables they manage, and a table stops being served once its owner loses that right.
    """

    __tablename__ = "delta_shares"

    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, nullable=False, unique=True, index=True)
    description = Column(Text, nullable=True)
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    uuid = Column(String, nullable=False, default=lambda: str(uuid.uuid4()))
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)


class DeltaShareTable(Base):
    """A catalog table in a share, under the schema and table names the recipient sees."""

    __tablename__ = "delta_share_tables"

    id = Column(Integer, primary_key=True, index=True)
    share_id = Column(Integer, ForeignKey("delta_shares.id", ondelete="CASCADE"), nullable=False, index=True)
    table_id = Column(Integer, ForeignKey("catalog_tables.id"), nullable=False, index=True)
    schema_name = Column(String, nullable=False)
    table_name = Column(String, nullable=False)
    share_history = Column(Boolean, nullable=False, default=True, server_default="1")
    # The table's storage path when added: SQLite reuses rowids, so a mismatch means the table is gone.
    table_path = Column(Text, nullable=True)
    uuid = Column(String, nullable=False, default=lambda: str(uuid.uuid4()))
    created_at = Column(DateTime, default=func.now(), nullable=False)

    __table_args__ = (
        UniqueConstraint("share_id", "schema_name", "table_name", name="uq_delta_share_table_name"),
        UniqueConstraint("share_id", "table_id", name="uq_delta_share_table_id"),
    )


class ApiConsumerDeltaShare(Base):
    """Grant linking an ``ApiConsumer`` to a ``DeltaShare`` it may read."""

    __tablename__ = "api_consumer_delta_shares"

    id = Column(Integer, primary_key=True, index=True)
    consumer_id = Column(Integer, ForeignKey("api_consumers.id", ondelete="CASCADE"), nullable=False, index=True)
    share_id = Column(Integer, ForeignKey("delta_shares.id", ondelete="CASCADE"), nullable=False, index=True)
    created_at = Column(DateTime, default=func.now(), nullable=False)

    __table_args__ = (UniqueConstraint("consumer_id", "share_id", name="uq_consumer_delta_share"),)


class FlowSchedule(Base):
    """Defines a schedule for automatic flow execution."""

    __tablename__ = "flow_schedules"

    id = Column(Integer, primary_key=True, index=True)
    schedule_uuid = Column(String(36), unique=True, nullable=False, default=lambda: str(uuid.uuid4()))
    registration_id = Column(Integer, ForeignKey("flow_registrations.id"), nullable=False)
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    enabled = Column(Boolean, default=True, nullable=False)
    name = Column(String, nullable=True)
    description = Column(String, nullable=True)
    schedule_type = Column(String, nullable=False)  # "interval" | "cron" | "table_trigger" | "table_set_trigger"
    interval_seconds = Column(Integer, nullable=True)
    cron_expression = Column(String, nullable=True)  # 5-field cron string, used when schedule_type == "cron"
    cron_timezone = Column(String, nullable=True)  # IANA tz name (e.g. "Europe/Amsterdam") the cron runs in
    trigger_table_id = Column(Integer, ForeignKey("catalog_tables.id"), nullable=True)
    backend = Column(String, nullable=True)  # compute backend id passed as --backend; NULL leaves it to the flow
    disabled_reason = Column(Text, nullable=True)  # why the scheduler disabled it; NULL when a person did
    last_triggered_at = Column(DateTime, nullable=True)
    last_cron_slot = Column(DateTime, nullable=True)  # naive LOCAL wall-clock cron cursor (NOT UTC); DST-safe
    last_trigger_table_updated_at = Column(DateTime, nullable=True)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)


class ScheduleTriggerTable(Base):
    """Join table linking a table_set_trigger schedule to multiple catalog tables."""

    __tablename__ = "schedule_trigger_tables"

    id = Column(Integer, primary_key=True, index=True)
    schedule_id = Column(Integer, ForeignKey("flow_schedules.id"), nullable=False)
    table_id = Column(Integer, ForeignKey("catalog_tables.id"), nullable=False)
    created_at = Column(DateTime, default=func.now(), nullable=False)

    __table_args__ = (UniqueConstraint("schedule_id", "table_id", name="uq_schedule_trigger_table"),)


class NotificationChannel(Base):
    """A webhook destination for run alerts. All channel types are webhooks; only the payload differs."""

    __tablename__ = "notification_channels"

    id = Column(Integer, primary_key=True, index=True)
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    name = Column(String, nullable=False)
    channel_type = Column(String, nullable=False)  # "slack" | "discord" | "teams" | "generic"
    # $ffsec$1$<owner_id>$<token> — the URL is a credential (anyone holding it can post).
    webhook_url_encrypted = Column(Text, nullable=False)
    enabled = Column(Boolean, default=True, nullable=False)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)


class NotificationRule(Base):
    """Which run outcomes reach which channel.

    Scope narrows in order: ``schedule_id`` set ⇒ that schedule's runs; else
    ``registration_id`` set ⇒ that flow's runs; else every run owned by ``owner_id``.
    """

    __tablename__ = "notification_rules"

    id = Column(Integer, primary_key=True, index=True)
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    channel_id = Column(Integer, ForeignKey("notification_channels.id"), nullable=False)
    registration_id = Column(Integer, ForeignKey("flow_registrations.id"), nullable=True)
    schedule_id = Column(Integer, ForeignKey("flow_schedules.id"), nullable=True)
    on_failure = Column(Boolean, default=True, nullable=False)
    on_success = Column(Boolean, default=False, nullable=False)
    on_recovery = Column(Boolean, default=True, nullable=False)
    enabled = Column(Boolean, default=True, nullable=False)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)


class NotificationOutbox(Base):
    """Transactional outbox row: one pending webhook delivery.

    Enqueued in the same transaction that claims a run for evaluation, so a crash
    between "run evaluated" and "alert queued" is impossible. ``channel_id`` is a
    snapshot at enqueue time; the channel row is re-read at send. ``next_attempt_at``
    doubles as the sending lease expiry, so a drainer that dies mid-send releases it.
    """

    __tablename__ = "notification_outbox"

    id = Column(Integer, primary_key=True, index=True)
    rule_id = Column(Integer, ForeignKey("notification_rules.id"), nullable=False)
    channel_id = Column(Integer, ForeignKey("notification_channels.id"), nullable=False)
    run_id = Column(Integer, ForeignKey("flow_runs.id"), nullable=True)
    event_type = Column(String, nullable=False)  # run_failed | run_success | run_recovered | run_orphaned
    payload_json = Column(Text, nullable=False)
    status = Column(String, nullable=False, default="pending")  # pending | sending | sent | dead
    attempts = Column(Integer, nullable=False, default=0)
    next_attempt_at = Column(DateTime, nullable=True)
    last_error = Column(Text, nullable=True)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    sent_at = Column(DateTime, nullable=True)

    __table_args__ = (UniqueConstraint("rule_id", "run_id", "event_type", name="uq_outbox_rule_run_event"),)


class TableFavorite(Base):
    """Allows a user to bookmark/favorite a catalog table."""

    __tablename__ = "table_favorites"

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    table_id = Column(Integer, ForeignKey("catalog_tables.id"), nullable=False)
    created_at = Column(DateTime, default=func.now(), nullable=False)

    __table_args__ = (UniqueConstraint("user_id", "table_id", name="uq_user_table_favorite"),)


# ==================== Global Artifacts ====================


class GlobalArtifact(Base):
    """Persisted Python object with versioning and lineage tracking.

    Global artifacts allow users to persist Python objects (ML models, DataFrames,
    configuration objects) from kernel code and retrieve them later—either in the
    same flow, a different flow, or a different session.
    """

    __tablename__ = "global_artifacts"

    id = Column(Integer, primary_key=True, index=True)

    # Identity
    name = Column(String, nullable=False, index=True)
    namespace_id = Column(Integer, ForeignKey("catalog_namespaces.id"), nullable=True)
    version = Column(Integer, nullable=False, default=1)

    # Status: pending (upload in progress), active (ready to use), deleted (soft delete)
    status = Column(String, nullable=False, default="pending")

    # Ownership & Lineage
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    source_registration_id = Column(
        Integer,
        ForeignKey("flow_registrations.id"),
        nullable=False,
    )
    source_flow_id = Column(Integer, nullable=True)
    source_node_id = Column(Integer, nullable=True)
    source_kernel_id = Column(String, nullable=True)

    source_registration = relationship(
        "FlowRegistration",
        backref="artifacts",
        passive_deletes=True,
    )

    # Serialization
    python_type = Column(String, nullable=True)  # e.g., "sklearn.ensemble.RandomForestClassifier"
    python_module = Column(String, nullable=True)  # e.g., "sklearn.ensemble"
    serialization_format = Column(String, nullable=False)  # parquet, joblib, pickle

    # Storage
    storage_key = Column(String, nullable=True)  # e.g., "42/model.joblib"
    size_bytes = Column(Integer, nullable=True)
    sha256 = Column(String, nullable=True)

    # Metadata
    description = Column(Text, nullable=True)
    tags = Column(Text, nullable=True)  # JSON array: ["ml", "classification"]

    # Timestamps
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)

    __table_args__ = (UniqueConstraint("name", "namespace_id", "version", name="uq_artifact_name_ns_version"),)


# ==================== Catalog Tables ====================


class CatalogTable(Base):  # Pydantic schemas: schemas/catalog_schema.py; interface: catalog/repository.py
    """A materialized data table registered in the catalog.

    When a user registers a table, its data is materialized as a Delta table
    (or legacy Parquet file) in the catalog tables storage directory for fast,
    consistent reads and previews.
    """

    __tablename__ = "catalog_tables"

    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, nullable=False, index=True)
    namespace_id = Column(Integer, ForeignKey("catalog_namespaces.id"), nullable=True)
    description = Column(Text, nullable=True)
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=False)

    # Delta directory or legacy Parquet file; NULL for optimized virtual tables with no storage.
    file_path = Column(String, nullable=True)
    storage_format = Column(String, nullable=False, default="delta")  # "delta", "parquet" or "iceberg"

    # Schema metadata (JSON array of {name, dtype} objects)
    schema_json = Column(Text, nullable=True)
    row_count = Column(Integer, nullable=True)
    column_count = Column(Integer, nullable=True)
    size_bytes = Column(Integer, nullable=True)

    # Delta partitioning: JSON array of partition column names (NULL = unpartitioned)
    partition_columns = Column(Text, nullable=True)

    # JSON Scd2TableConfig of an SCD2-maintained table, the readers' source of truth; other writes clear it.
    scd2_config = Column(Text, nullable=True)

    prediction_table_id = Column(Integer, nullable=True)

    # Delta change data feed; the enabling commit is every cursor's floor (reads below it are inconsistent).
    cdc_enabled = Column(Boolean, nullable=False, default=False, server_default="0")
    cdc_enabled_version = Column(Integer, nullable=True)

    # Lineage: which flow produced this table
    source_registration_id = Column(Integer, ForeignKey("flow_registrations.id"), nullable=True)
    source_run_id = Column(Integer, ForeignKey("flow_runs.id"), nullable=True)

    # Virtual Table fields (NULL for physical tables)
    table_type = Column(String, nullable=False, default="physical", server_default="physical")
    producer_registration_id = Column(Integer, ForeignKey("flow_registrations.id"), nullable=True)
    is_optimized = Column(Boolean, nullable=True, default=False)
    sql_query = Column(Text, nullable=True)  # SQL definition for query-based virtual tables
    polars_plan = Column(Text, nullable=True)  # print_tree drawing of a flow virtual table's producer branch
    source_table_versions = Column(Text, nullable=True)  # JSON list of SourceTableVersion for staleness detection

    # Timestamps
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)

    __table_args__ = (UniqueConstraint("name", "namespace_id", name="uq_catalog_table_name_ns"),)


class CatalogCdcCursor(Base):
    """One consumer's position in a catalog table's Delta change feed.

    ``last_version`` is the last commit version that consumer fully processed; the next read starts
    at ``last_version + 1`` (clamped to the table's ``cdc_enabled_version``). ``consumer_key`` is
    either ``name:<typed name>`` — global to the table, deliberately shared across flows — or
    ``flow:<flow_uuid>:node:<node_id>``. ``table_path`` is the table's path at mint time: SQLite
    reuses rowids, so a mismatch means the cursor outlived its table and must be re-initialised.
    """

    __tablename__ = "catalog_cdc_cursors"

    id = Column(Integer, primary_key=True, index=True)
    table_id = Column(Integer, ForeignKey("catalog_tables.id"), nullable=False, index=True)
    consumer_key = Column(String, nullable=False)
    consumer_label = Column(String, nullable=True)
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=True)
    last_version = Column(Integer, nullable=False)
    last_commit_timestamp = Column(DateTime, nullable=True)
    table_path = Column(Text, nullable=True)
    last_run_id = Column(Integer, ForeignKey("flow_runs.id"), nullable=True)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)

    __table_args__ = (UniqueConstraint("table_id", "consumer_key", name="uq_cdc_cursor_table_consumer"),)


class CatalogTableReadLink(Base):
    """Tracks which registered flows read from which catalog tables."""

    __tablename__ = "catalog_table_read_links"

    id = Column(Integer, primary_key=True, index=True)
    table_id = Column(Integer, ForeignKey("catalog_tables.id"), nullable=False)
    registration_id = Column(Integer, ForeignKey("flow_registrations.id"), nullable=False)
    created_at = Column(DateTime, default=func.now(), nullable=False)

    __table_args__ = (UniqueConstraint("table_id", "registration_id", name="uq_table_read_link"),)


class CatalogVisualization(Base):
    """A saved GraphicWalker chart spec.

    Visualizations are first-class catalog entities. A viz may reference a
    catalog table (``source_type="table"``, ``catalog_table_id`` set), or
    embed a SQL query that runs against the catalog (``source_type="sql"``,
    ``sql_query`` set). ``namespace_id`` controls where the viz lives in
    the catalog hierarchy independently of any source table.
    """

    __tablename__ = "catalog_visualizations"

    id = Column(Integer, primary_key=True, index=True)
    # Stable identity for the git project projection, since the machine-local id doesn't round-trip.
    viz_uuid = Column(String(36), unique=True, nullable=False, default=lambda: str(uuid.uuid4()))
    name = Column(String, nullable=False)
    description = Column(Text, nullable=True)
    chart_type = Column(String, nullable=True)
    spec_json = Column(Text, nullable=False)
    spec_gw_version = Column(String, nullable=True)

    source_type = Column(String, nullable=False, default="table")
    catalog_table_id = Column(Integer, ForeignKey("catalog_tables.id"), nullable=True, index=True)
    sql_query = Column(Text, nullable=True)

    # Client-captured base64 PNG, a static grid thumbnail so cards don't re-mount the chart.
    thumbnail_data_url = Column(Text, nullable=True)

    namespace_id = Column(Integer, ForeignKey("catalog_namespaces.id"), nullable=True, index=True)

    # The dashboard this chart was made on and belongs to; null for a chart of its own.
    dashboard_id = Column(
        Integer,
        ForeignKey("catalog_dashboards.id", name="fk_catalog_visualizations_dashboard_id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )

    created_by = Column(Integer, ForeignKey("users.id"), nullable=True)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)


class CatalogDashboard(Base):
    """A saved canvas of catalog visualizations.

    A dashboard is a 2D layout of tiles, each referencing an existing
    ``CatalogVisualization`` by id. The full layout (tiles, grid metadata,
    optional dashboard-level filters) is serialised into ``layout_json``;
    no FK to visualizations because tiles are decoupled (deleted-viz tiles
    surface a placeholder at view time rather than cascading).
    """

    __tablename__ = "catalog_dashboards"

    id = Column(Integer, primary_key=True, index=True)
    # Stable identity for the git project projection, since the machine-local id doesn't round-trip.
    dashboard_uuid = Column(String(36), unique=True, nullable=False, default=lambda: str(uuid.uuid4()))
    name = Column(String, nullable=False)
    description = Column(Text, nullable=True)
    layout_json = Column(Text, nullable=False)
    layout_version = Column(Integer, nullable=False, default=1)

    namespace_id = Column(Integer, ForeignKey("catalog_namespaces.id"), nullable=True, index=True)

    created_by = Column(Integer, ForeignKey("users.id"), nullable=True)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)


class CatalogNotebook(Base):
    """A saved notebook: the catalog's exploration console.

    This row is registration/metadata only. The cell content lives on disk as a
    deterministic YAML file keyed by ``notebook_uuid`` (see
    ``catalog/services/notebook_store.py``) so notebooks diff cleanly and fold
    into the project git-tracking the same way flows do (a ``FlowRegistration``
    row + its on-disk file). ``namespace_id`` places it in the catalog
    hierarchy. Python cells run on a kernel; ``default_kernel_id`` remembers the
    last selected kernel (plain id, no FK — a deleted kernel just means "nothing
    pre-selected", never a cascade). The integer ``id`` stays the public handle
    (the frontend derives the kernel session key from it) and the grant key.
    """

    __tablename__ = "catalog_notebooks"

    id = Column(Integer, primary_key=True, index=True)
    # Stable handle for the on-disk content file (``<owner>/<uuid>.notebook.yaml``).
    notebook_uuid = Column(String(36), unique=True, nullable=False, default=lambda: str(uuid.uuid4()))
    name = Column(String, nullable=False)
    description = Column(Text, nullable=True)
    namespace_id = Column(Integer, ForeignKey("catalog_namespaces.id"), nullable=True, index=True)

    # Last kernel selected for Python cells (string id; no FK by design).
    default_kernel_id = Column(String, nullable=True)

    owner_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)

    __table_args__ = (UniqueConstraint("name", "namespace_id", name="uq_catalog_notebook_name_ns"),)


class SchedulerLock(Base):
    """Advisory lock row to ensure only one scheduler instance is active.

    The table always contains at most one row (id=1). The active scheduler
    updates ``heartbeat_at`` every poll cycle. A new scheduler can only
    acquire the lock if no heartbeat has been seen for ``STALE_THRESHOLD``
    seconds, or if the row doesn't exist yet.
    """

    __tablename__ = "scheduler_lock"

    id = Column(Integer, primary_key=True, default=1)
    holder_id = Column(String, nullable=False)
    started_at = Column(DateTime, default=func.now(), nullable=False)
    heartbeat_at = Column(DateTime, default=func.now(), nullable=False)


class GoogleAnalyticsConnection(Base):
    """A Google Analytics 4 connection. The credential — an OAuth refresh token
    or a service-account JSON key, per ``auth_method`` — is stored as a single
    encrypted Secret, referenced by ``credential_secret_id``. ``oauth_user_email``
    holds the principal identity (the signed-in Google account for OAuth, or the
    service account's ``client_email``).
    """

    __tablename__ = "google_analytics_connections"

    id = Column(Integer, primary_key=True, index=True)
    connection_name = Column(String, index=True, nullable=False)
    description = Column(Text, nullable=True)
    default_property_id = Column(String, nullable=True)
    auth_method = Column(String, nullable=False, server_default="oauth")
    oauth_user_email = Column(String, nullable=True)
    credential_secret_id = Column(Integer, ForeignKey("secrets.id"), nullable=False)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)

    credential_secret = relationship("Secret", foreign_keys=[credential_secret_id], lazy="joined")


class KafkaConnection(Base):
    __tablename__ = "kafka_connections"

    id = Column(Integer, primary_key=True, index=True)
    connection_name = Column(String, index=True, nullable=False)
    bootstrap_servers = Column(String, nullable=False)
    security_protocol = Column(String, nullable=False, default="PLAINTEXT")
    sasl_mechanism = Column(String, nullable=True)
    sasl_username = Column(String, nullable=True)
    sasl_password_id = Column(Integer, ForeignKey("secrets.id"), nullable=True)
    ssl_ca_location = Column(String, nullable=True)
    ssl_cert_location = Column(String, nullable=True)
    ssl_key_id = Column(Integer, ForeignKey("secrets.id"), nullable=True)
    schema_registry_url = Column(String, nullable=True)
    extra_config = Column(Text, nullable=True)  # JSON string
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)

    sasl_password = relationship("Secret", foreign_keys=[sasl_password_id], lazy="joined")
    ssl_key = relationship("Secret", foreign_keys=[ssl_key_id], lazy="joined")


class DbInfo(Base):
    """Single-row table tracking the application version that last touched this database."""

    __tablename__ = "db_info"

    id = Column(Integer, primary_key=True, default=1)
    app_version = Column(String, nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)


# ==================== AI Audit Log ====================


class AiAuditEvent(Base):
    """One row per AI-driven action.

    Records what the agent did on the user's behalf so the user can inspect
    after the fact. Source for the §13 success metrics (tool-call validation
    pass rate, diff accept rate, cost-per-flow). ``flow_id`` is the in-memory
    runtime id — kept as a plain integer rather than an FK because draft flows
    don't always have a ``FlowRegistration``. ``tool_args`` is a JSON blob
    truncated to ``ai.audit.MAX_ARGS_BYTES`` before persistence.
    """

    __tablename__ = "ai_audit_events"

    id = Column(Integer, primary_key=True, index=True)
    session_id = Column(String, nullable=False, index=True)
    flow_id = Column(Integer, nullable=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    tool_name = Column(String, nullable=False, index=True)
    tool_args = Column(Text, nullable=True)
    result_status = Column(String, nullable=False)  # "success" | "error" | "rejected"
    error = Column(Text, nullable=True)
    provider = Column(String, nullable=True)
    model = Column(String, nullable=True)
    prompt_tokens = Column(Integer, nullable=False, default=0, server_default="0")
    completion_tokens = Column(Integer, nullable=False, default=0, server_default="0")
    total_tokens = Column(Integer, nullable=False, default=0, server_default="0")
    diff_action = Column(String, nullable=True)  # "accepted" | "rejected" | None
    created_at = Column(DateTime, default=func.now(), nullable=False, index=True)


# ==================== AI BYOK Credentials ====================


class AiProviderCredential(Base):
    """One row per (user, provider) BYOK credential.

    Mirrors ``cloud_storage_connections``: plaintext metadata in the row,
    encrypted ``api_key`` blob via FK to the ``secrets`` table. Deletion of a
    referenced ``Secret`` row sets ``api_key_secret_id`` to NULL rather than
    cascading — a safety net so an accidental secret-row delete doesn't lose
    the user's BYOK metadata. ``delete_provider_credential`` deletes both
    rows explicitly inside a transaction.
    """

    __tablename__ = "ai_provider_credentials"

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    provider = Column(String, nullable=False, index=True)  # 'anthropic', 'openai', ...
    api_key_secret_id = Column(
        Integer,
        ForeignKey("secrets.id", ondelete="SET NULL"),
        nullable=True,
    )
    api_base = Column(String, nullable=True)
    default_model = Column(String, nullable=True)
    # JSON list[str] of curated models; NULL or empty means none, so the resolution order applies.
    models = Column(Text, nullable=True)
    last_tested_at = Column(DateTime, nullable=True)
    last_test_status = Column(String, nullable=True)  # "ok" | "error"
    last_test_error = Column(Text, nullable=True)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)

    api_key_secret = relationship("Secret", foreign_keys=[api_key_secret_id], lazy="joined")

    __table_args__ = (UniqueConstraint("user_id", "provider", name="uq_ai_provider_per_user"),)


ASSISTANT_CONTENT_DAYS = 30
"""How long a task, a pending change and the flow behind an answer are kept, counted from when they were written."""


def _assistant_content_expiry() -> datetime.datetime:
    return datetime.datetime.now(datetime.UTC).replace(tzinfo=None) + datetime.timedelta(days=ASSISTANT_CONTENT_DAYS)


class AssistantTask(Base):
    """One request to the assistant: what was asked, how it went and what it answered.

    ``kind``, ``status``, ``outcome`` and ``source`` are short strings the assistant's contract checks, never a database
    enum, so a new kind needs no migration. ``source`` is ``app``, ``key:<id>`` or ``system:<event>``; an
    ``idempotency_key`` is unique per owner and source. ``result_json`` (the capped result rows) is cleared once
    ``result_expires_at`` passes; the row and its events go once ``expires_at`` passes (``assistant/retention.py``).
    A task may own many changes, each pointing back at it.
    """

    __tablename__ = "assistant_tasks"

    id = Column(Integer, primary_key=True, index=True)
    task_uuid = Column(String(36), nullable=False, unique=True, default=lambda: str(uuid.uuid4()))
    kind = Column(String, nullable=False)
    job = Column(String, nullable=True)
    status = Column(String, nullable=False, default="queued")
    outcome = Column(String, nullable=True)
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    source = Column(String, nullable=False, default="app")
    key_id = Column(Integer, nullable=True)
    flow_id = Column(Integer, nullable=True)
    flow_uuid = Column(String(36), nullable=True)
    registration_id = Column(Integer, ForeignKey("flow_registrations.id"), nullable=True, index=True)
    request_json = Column(Text, nullable=True)
    request_hash = Column(String(64), nullable=True)
    idempotency_key = Column(String, nullable=True)
    provider = Column(String, nullable=True)
    model = Column(String, nullable=True)
    state_json = Column(Text, nullable=True)
    result_json = Column(Text, nullable=True)
    result_expires_at = Column(DateTime, nullable=True)
    # What an answer case needs from the task: tables read with versions and columns, answer shape, trust label.
    case_json = Column(Text, nullable=True)
    budget_json = Column(Text, nullable=True)
    error_code = Column(String, nullable=True)
    error_message = Column(Text, nullable=True)
    runner_id = Column(String, nullable=True)
    heartbeat_at = Column(DateTime, nullable=True)
    cancel_requested_at = Column(DateTime, nullable=True)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    started_at = Column(DateTime, nullable=True)
    finished_at = Column(DateTime, nullable=True)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)
    expires_at = Column(DateTime, nullable=False, default=_assistant_content_expiry, index=True)

    __table_args__ = (UniqueConstraint("owner_id", "source", "idempotency_key", name="uq_assistant_task_idempotency"),)


class AssistantTaskEvent(Base):
    """One step of a task, in order (``seq``); its payload names what happened and never holds a data value."""

    __tablename__ = "assistant_task_events"

    id = Column(Integer, primary_key=True, index=True)
    task_id = Column(Integer, ForeignKey("assistant_tasks.id"), nullable=False, index=True)
    seq = Column(Integer, nullable=False)
    type = Column(String, nullable=False)
    payload_json = Column(Text, nullable=True)
    created_at = Column(DateTime, default=func.now(), nullable=False)

    __table_args__ = (UniqueConstraint("task_id", "seq", name="uq_assistant_task_event_seq"),)


class AssistantChange(Base):
    """A change the assistant proposed, with its owner, the flow it targets, its effects and how it was applied.

    ``kind`` and ``status`` are strings the contract checks. ``tainted_by`` names what marked the context the change
    came from; ``depends_on_change_id`` the change it waits on. The apply record ``apply_json`` is
    ``{flow_uuid, flow_path, nodes: [{node_id, node_type, op, settings_digest, inputs, prior_settings}], id_map,
    result_ref}``, so a revert can rebuild the settings it replaced. A change that is not applied goes once
    ``expires_at`` passes; an applied one stays with its flow and goes with its registration or its owner.
    """

    __tablename__ = "assistant_changes"

    id = Column(Integer, primary_key=True, index=True)
    change_uuid = Column(String(36), nullable=False, unique=True, default=lambda: str(uuid.uuid4()))
    kind = Column(String, nullable=False)
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    source = Column(String, nullable=False, default="app")
    task_id = Column(Integer, ForeignKey("assistant_tasks.id"), nullable=True, index=True)
    depends_on_change_id = Column(Integer, ForeignKey("assistant_changes.id"), nullable=True, index=True)
    flow_uuid = Column(String(36), nullable=True)
    registration_id = Column(Integer, ForeignKey("flow_registrations.id"), nullable=True, index=True)
    flow_id = Column(Integer, nullable=True)
    flow_path = Column(String, nullable=True)
    flow_file_hash = Column(String(64), nullable=True)
    payload_json = Column(Text, nullable=False)
    base_json = Column(Text, nullable=True)
    summary_json = Column(Text, nullable=True)
    required_level = Column(String, nullable=True)
    max_data_level = Column(String, nullable=True)
    verified = Column(String, nullable=True)
    tainted_by = Column(Text, nullable=True)
    status = Column(String, nullable=False, default="pending")
    rejected_note = Column(Text, nullable=True)
    reverted_at = Column(DateTime, nullable=True)
    applied_at = Column(DateTime, nullable=True)
    applied_by = Column(Integer, ForeignKey("users.id"), nullable=True)
    applied_source = Column(String, nullable=True)
    apply_json = Column(Text, nullable=True)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)
    expires_at = Column(DateTime, nullable=False, default=_assistant_content_expiry, index=True)


class AssistantScratchFlow(Base):
    """The flow behind an answer: the code the model wrote, its built payload and the tables it read.

    Kept on its task's clock (``expires_at``, written with the task's); ``kept_by`` names what keeps it past that (a
    save, a verdict), and a kept flow has no expiry. Its owner's alone; never in a project export or telemetry.
    """

    __tablename__ = "assistant_scratch_flows"

    id = Column(Integer, primary_key=True, index=True)
    scratch_uuid = Column(String(36), nullable=False, unique=True, default=lambda: str(uuid.uuid4()))
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    task_id = Column(Integer, ForeignKey("assistant_tasks.id"), nullable=True, index=True)
    code = Column(Text, nullable=False)
    payload_json = Column(Text, nullable=True)
    parameters_json = Column(Text, nullable=True)
    tables_json = Column(Text, nullable=True)
    kept_by = Column(String, nullable=True)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    expires_at = Column(DateTime, nullable=True, default=_assistant_content_expiry, index=True)


# ==================== User Groups & Resource Sharing ====================


class UserGroup(Base):
    """A named set of users that resources can be shared with (multi-user mode only).

    Distinct from node-canvas groups (``/editor/create_group/``) — always
    ``user_groups``/``UserGroup`` in code and ``/user-groups`` in routes.
    """

    __tablename__ = "user_groups"

    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, nullable=False, unique=True, index=True)
    description = Column(Text, nullable=True)
    created_by = Column(Integer, ForeignKey("users.id"), nullable=False)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)


class UserGroupMembership(Base):
    """Membership of a user in a group.

    ``role`` controls group administration only (``owner``/``manager`` may manage
    members); resource permissions come from ``ResourceGrant``. Only global admins
    create groups, after which group owners run them.
    """

    __tablename__ = "user_group_memberships"

    id = Column(Integer, primary_key=True, index=True)
    group_id = Column(Integer, ForeignKey("user_groups.id"), nullable=False, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    role = Column(String, nullable=False, default="member")  # "owner" | "manager" | "member"
    created_at = Column(DateTime, default=func.now(), nullable=False)

    __table_args__ = (UniqueConstraint("group_id", "user_id", name="uq_group_member"),)


class ResourceGrant(Base):
    """Grant of ``use`` or ``manage`` on one resource to one group.

    Polymorphic by design: SQLite FK enforcement is off and deletes are explicit
    app-level cascades anyway, so per-resource grant tables would buy nothing.
    Every resource-delete path must call ``auth.sharing.delete_grants_for_resource``
    — SQLite reuses rowids, so a stale grant would silently attach to a future
    resource (the same hazard documented on ``FlowRegistration.flow_uuid``).
    """

    __tablename__ = "resource_grants"

    id = Column(Integer, primary_key=True, index=True)
    # A RESOURCE_REGISTRY key from auth/sharing.py ("secret", "catalog_table", "flow", ...).
    resource_type = Column(String, nullable=False, index=True)
    resource_id = Column(Integer, nullable=False)
    group_id = Column(Integer, ForeignKey("user_groups.id"), nullable=False, index=True)
    permission = Column(String, nullable=False, default="use")  # "use" | "manage" (secrets: "use" only)
    granted_by = Column(Integer, ForeignKey("users.id"), nullable=False)
    created_at = Column(DateTime, default=func.now(), nullable=False)

    __table_args__ = (
        UniqueConstraint("resource_type", "resource_id", "group_id", name="uq_resource_group_grant"),
        Index("ix_resource_grants_resource", "resource_type", "resource_id"),
    )
