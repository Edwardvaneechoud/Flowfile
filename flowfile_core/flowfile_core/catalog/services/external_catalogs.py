"""Catalogs kept by another provider: an Iceberg REST catalog added to Flowfile's catalog by its address and sign-in.

The catalog is a level-0 ``catalog_namespaces`` row marked ``kept_elsewhere`` with one ``external_catalogs`` row
saying how to reach it, and the other catalog's top-level namespaces are level-1 rows marked the same way, kept in
line by ``sync``. Its tables are listed live and kept a minute per schema in this process. A table gets a
``catalog_tables`` row (``storage_format`` iceberg, no path, no row count, the catalog's owner) only once the catalog
described it for a node or a flow wrote it, so read and write lineage can name it; no listing of tables shows such a
row (``repository.tables_kept_here``), and removing the catalog or a gone schema removes them. The sign-in is one
secret of the owner's, a bearer token or a client id and secret, and only its ciphertext leaves this module. Nothing
here asks the other catalog for a storage key.
"""

from __future__ import annotations

import logging
import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING, NamedTuple

from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from flowfile_core.catalog.constants import KEPT_ELSEWHERE_FORMAT
from flowfile_core.catalog.exceptions import (
    KeptElsewhereError,
    NamespaceExistsError,
    NamespaceNotEmptyError,
    NamespaceNotFoundError,
)
from flowfile_core.catalog.repository import CatalogRepository, SQLAlchemyCatalogRepository
from flowfile_core.catalog.validators import reject_dot_in_name
from flowfile_core.database.models import CatalogNamespace, CatalogTable, ExternalCatalog, Secret
from flowfile_core.schemas.catalog_schema import (
    CatalogTableOut,
    ColumnSchema,
    ExternalCatalogConnection,
    ExternalCatalogCreate,
    ExternalCatalogOut,
    ExternalCatalogSyncResult,
    ExternalCatalogTest,
    ExternalCatalogTestResult,
    ExternalCatalogUpdate,
    ExternalTableDetail,
    ExternalTableList,
    ExternalTableOut,
    FlowSummary,
    NamespaceOut,
)
from shared.dtype_utils import dtype_text
from shared.iceberg_utils import IcebergCatalogRef, IcebergTableRef, client_credentials_sign_in

if TYPE_CHECKING:
    from flowfile_core.schemas.input_schema import CatalogWriteSettings, NodeCatalogReader

logger = logging.getLogger(__name__)

SYNC_MIN_SECONDS = 30
"""A sync asked for within this many seconds of the last one answers the stored state, unless forced."""

TABLE_LIST_SECONDS = 60
"""How long a schema's table names are kept in this process before the other catalog is asked again."""

KIND = "iceberg_rest"

_SIGN_IN_AGAIN = "Enter the sign-in again to change where it is sent."

SIGN_IN_SUFFIX = "__catalog_sign_in"
"""The end of the name a catalog's sign-in secret is stored under, after the catalog's name when it was stored."""

_CONNECTION_FIELDS = ("uri", "warehouse", "sign_in", "client_id", "scope", "token_endpoint")

_TABLE_LISTS: dict[tuple[int, str], tuple[float, datetime, list[str]]] = {}


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def forget_tables(external_catalog_id: int) -> None:
    """Drop the kept table names of one catalog, so its next listing asks the other catalog."""
    for key in [key for key in _TABLE_LISTS if key[0] == external_catalog_id]:
        _TABLE_LISTS.pop(key, None)


def forget_schema_tables(schema_name: str) -> None:
    """Drop the kept table names of every catalog's schema called ``schema_name``, after a run wrote a table into one.

    A write names its catalog by name, not by row, so every schema of that name is dropped: the next listing of each
    asks its catalog again, which costs one call and shows a table the run just made.
    """
    for key in [key for key in _TABLE_LISTS if key[1] == schema_name]:
        _TABLE_LISTS.pop(key, None)


def gone_sentence(catalog_name: str, gone_since: datetime) -> str:
    return f"No longer in {catalog_name}'s own catalog since {gone_since:%Y-%m-%d %H:%M} UTC."


def refuse_kept_elsewhere(db: Session, namespace_id: int | None, action: str = "save anything into it") -> None:
    """Raise ``KeptElsewhereError`` when ``namespace_id`` is a catalog or schema another provider keeps."""
    if namespace_id is None:
        return
    namespace = db.get(CatalogNamespace, namespace_id)
    if namespace is not None and namespace.kept_elsewhere:
        raise KeptElsewhereError(namespace.name, action)


def _sign_in_text(connection: ExternalCatalogConnection, secret: str | None) -> str | None:
    """What the stored secret holds for this sign-in: the token, or the client id and secret as Flowfile writes them."""
    if connection.sign_in == "none" or secret is None:
        return None
    if connection.sign_in == "token":
        return secret
    return client_credentials_sign_in(connection.client_id, secret, connection.scope, connection.token_endpoint)


def _connection_of(source: ExternalCatalogConnection | ExternalCatalog) -> dict:
    """How a form or a stored row reaches its catalog, without the secret."""
    return {name: getattr(source, name) for name in _CONNECTION_FIELDS}


def _sent_to(source: ExternalCatalogConnection | ExternalCatalog) -> tuple:
    """Where the sign-in is sent and as what kind: a stored secret is reused only while this stays the same."""
    return source.uri, source.token_endpoint, source.sign_in


def sign_in_name(catalog_name: str) -> str:
    """The name ``create`` and ``update`` store a catalog's sign-in secret under."""
    return f"{catalog_name}{SIGN_IN_SUFFIX}"


def sign_in_again(catalog_name: str) -> str:
    """The one sentence for a catalog whose sign-in Flowfile no longer holds."""
    return f"Flowfile no longer holds the sign-in for {catalog_name}; enter it again with Edit on the catalog."


def own_sign_in(db: Session, row: ExternalCatalog) -> Secret | None:
    """The secret ``row.secret_id`` names when it is this catalog's own sign-in; else ``None``.

    Nothing enforces the foreign key and SQLite gives a deleted row's id to the next row stored, so the id of a sign-in
    deleted elsewhere can name another secret, of anyone. Every read of a catalog's secret goes through here, and a
    row that fails is treated as no stored sign-in: its value is never sent, overwritten or deleted. The catalog's own
    belongs to the catalog's owner and is named ``sign_in_name`` of the catalog; a catalog renamed since keeps the name
    it was stored under, so a name with that ending is its own too while no other catalog's row names the secret.
    """
    if row.secret_id is None:
        return None
    secret = db.get(Secret, row.secret_id)
    namespace = db.get(CatalogNamespace, row.namespace_id)
    if secret is None or namespace is None or secret.user_id != namespace.owner_id:
        return None
    if secret.name == sign_in_name(namespace.name):
        return secret
    if not (secret.name or "").endswith(SIGN_IN_SUFFIX):
        return None
    shared = db.query(ExternalCatalog).filter(ExternalCatalog.secret_id == secret.id, ExternalCatalog.id != row.id)
    return None if shared.first() is not None else secret


def catalog_signed_in_with(db: Session, secret: Secret) -> str | None:
    """The name of the catalog kept elsewhere whose own sign-in ``secret`` is, or ``None``."""
    for row in db.query(ExternalCatalog).filter(ExternalCatalog.secret_id == secret.id).all():
        if own_sign_in(db, row) is secret:
            return db.get(CatalogNamespace, row.namespace_id).name
    return None


def _catalog_ref(db: Session, row: ExternalCatalog) -> IcebergCatalogRef:
    """The stored catalog, its sign-in as its secret's ciphertext; refused when it signs in and has none of its own."""
    secret = own_sign_in(db, row)
    if secret is None and row.sign_in != "none":
        raise ValueError(sign_in_again(db.get(CatalogNamespace, row.namespace_id).name))
    return IcebergCatalogRef(row.uri, row.warehouse, secret.encrypted_value if secret is not None else None)


def _decrypting():
    """Core's decryptor for a ``$ffsec$`` value, registered when this module is imported."""
    from flowfile_core.flowfile.flow_data_engine import cloud_storage_reader  # noqa: F401


class ExternalCatalogService:
    """Add, test, change, remove and sync catalogs kept elsewhere, and list their tables."""

    def __init__(self, repo: CatalogRepository) -> None:
        self.repo = repo

    @property
    def _db(self) -> Session:
        return self.repo._db

    # -- refs --

    def _ref(self, connection: ExternalCatalogConnection, plain_sign_in: str | None, user_id: int) -> IcebergCatalogRef:
        """The catalog of an unsaved form, its sign-in encrypted in memory as a stored one is, so both run the same."""
        from flowfile_core.secret_manager.secret_manager import encrypt_secret

        _decrypting()
        token = encrypt_secret(plain_sign_in, user_id) if plain_sign_in else None
        return IcebergCatalogRef(connection.uri, connection.warehouse, token)

    def _secret_row(self, row: ExternalCatalog) -> Secret | None:
        return own_sign_in(self._db, row)

    def _stored_ref(self, row: ExternalCatalog) -> IcebergCatalogRef:
        _decrypting()
        return _catalog_ref(self._db, row)

    def _stored_secret(self, row: ExternalCatalog) -> str | None:
        """The token or the client secret the row's secret holds, decrypted here in core."""
        import json

        from flowfile_core.secret_manager.secret_manager import decrypt_secret

        secret = self._secret_row(row)
        if secret is None:
            return None
        plain = decrypt_secret(secret.encrypted_value).get_secret_value()
        if row.sign_in == "client_credentials":
            return json.loads(plain)["client_secret"]
        return plain

    def _row(self, namespace_id: int) -> tuple[CatalogNamespace, ExternalCatalog]:
        namespace = self.repo.get_namespace(namespace_id)
        row = self.repo.get_external_catalog(namespace_id) if namespace is not None else None
        if namespace is None or row is None:
            raise NamespaceNotFoundError(namespace_id=namespace_id)
        return namespace, row

    # -- out --

    def out(self, row: ExternalCatalog) -> ExternalCatalogOut:
        return ExternalCatalogOut.model_validate(row)

    def namespace_out(self, namespace: CatalogNamespace) -> NamespaceOut:
        out = NamespaceOut.model_validate(namespace)
        row = self.repo.get_external_catalog(namespace.id) if namespace.level == 0 else None
        if row is not None:
            out.external = self.out(row)
        return out

    # -- test, add, change, remove --

    def _try(self, ref: IcebergCatalogRef) -> ExternalCatalogTestResult:
        from shared.iceberg_utils import list_schemas

        try:
            shown, _ = list_schemas(ref)
        except ValueError as exc:
            return ExternalCatalogTestResult(ok=False, message=str(exc))
        said = "Signed in." if ref.token else "Reached."
        return ExternalCatalogTestResult(ok=True, message=f"{said} {len(shown)} schemas.", schemas=len(shown))

    def test(self, body: ExternalCatalogTest | ExternalCatalogConnection, user_id: int) -> ExternalCatalogTestResult:
        """Whether the catalog answers with this sign-in, in one sentence; with a stored catalog, its secret if none."""
        secret = body.sign_in_secret()
        namespace_id = getattr(body, "namespace_id", None)
        if secret is None and namespace_id is not None and body.sign_in != "none":
            namespace, row = self._row(namespace_id)
            if _sent_to(body) != _sent_to(row):
                return ExternalCatalogTestResult(ok=False, message=_SIGN_IN_AGAIN)
            stored = self._secret_row(row)
            if stored is None:
                return ExternalCatalogTestResult(ok=False, message=sign_in_again(namespace.name))
            secret = self._stored_secret(row)
            user_id = stored.user_id
        if body.sign_in != "none" and secret is None:
            return ExternalCatalogTestResult(ok=False, message="Enter the sign-in to test it.")
        return self._try(self._ref(body, _sign_in_text(body, secret), user_id))

    def create(self, body: ExternalCatalogCreate, owner_id: int) -> CatalogNamespace:
        """Add the catalog once a test passes, then bring its schemas in; nothing stays when a step fails."""
        from flowfile_core.auth.models import SecretInput
        from flowfile_core.secret_manager.secret_manager import store_secret

        reject_dot_in_name(body.name, "Catalog")
        if self.repo.get_namespace_by_name(body.name, None) is not None:
            raise NamespaceExistsError(name=body.name)
        tried = self.test(body, owner_id)
        if not tried.ok:
            raise ValueError(tried.message)
        text = _sign_in_text(body, body.sign_in_secret())
        made: dict = {}
        try:
            if text is not None:
                made["secret"] = store_secret(self._db, SecretInput(name=sign_in_name(body.name), value=text), owner_id)
            namespace = CatalogNamespace(
                name=body.name, level=0, description=body.description, owner_id=owner_id, kept_elsewhere=True
            )
            made["namespace"] = self.repo.create_namespace(namespace)
            made["row"] = self.repo.create_external_catalog(
                ExternalCatalog(
                    namespace_id=namespace.id,
                    kind=KIND,
                    secret_id=made["secret"].id if "secret" in made else None,
                    **_connection_of(body),
                )
            )
            self.sync(namespace.id, force=True)
        except Exception:
            self._db.rollback()
            self._undo(made)
            raise
        logger.info("Added the catalog %s kept at %s", body.name, body.uri)
        return self.repo.get_namespace(namespace.id)

    def _undo(self, made: dict) -> None:
        if "namespace" in made:
            for schema in self.repo.list_child_namespaces(made["namespace"].id):
                self.repo.delete_namespace(schema.id)
            self.repo.delete_external_catalog(made["namespace"].id)
            self.repo.delete_namespace(made["namespace"].id)
        if "secret" in made:
            self._db.delete(made["secret"])
            self._db.commit()

    def update(self, namespace_id: int, body: ExternalCatalogUpdate) -> CatalogNamespace:
        """Change the description or how the catalog is reached; a new target or kind of sign-in needs the secret."""
        from flowfile_core.auth.models import SecretInput
        from flowfile_core.secret_manager.secret_manager import encrypt_secret, store_secret

        namespace, row = self._row(namespace_id)
        given = body.model_dump(exclude_unset=True, exclude={"description"})
        base = _connection_of(row)
        if given.get("sign_in", row.sign_in) != row.sign_in:
            base.update(client_id=None, scope=None, token_endpoint=None)
        connection = ExternalCatalogConnection(**{**base, **given})
        new_secret = connection.sign_in_secret()
        moved = _sent_to(connection) != _sent_to(row)
        if moved and new_secret is None and connection.sign_in != "none":
            raise ValueError(_SIGN_IN_AGAIN)
        stored = self._secret_row(row)
        if given and new_secret is None and connection.sign_in != "none" and stored is None:
            raise ValueError(sign_in_again(namespace.name))
        secret = new_secret if new_secret is not None else self._stored_secret(row)
        text = _sign_in_text(connection, secret)
        if given:
            tried = self._try(self._ref(connection, text, stored.user_id if stored else namespace.owner_id))
            if not tried.ok:
                raise ValueError(tried.message)
        if text is not None and stored is not None:
            stored.encrypted_value = encrypt_secret(text, stored.user_id)
        elif text is not None:
            stored = store_secret(
                self._db, SecretInput(name=sign_in_name(namespace.name), value=text), namespace.owner_id
            )
            row.secret_id = stored.id
        dropped = stored if text is None else None
        for name, value in _connection_of(connection).items():
            setattr(row, name, value)
        if text is None:
            row.secret_id = None
        if "description" in body.model_fields_set:
            namespace.description = body.description
        self.repo.update_external_catalog(row)
        if dropped is not None:
            self._db.delete(dropped)
            self._db.commit()
        forget_tables(row.id)
        logger.info("Changed the catalog %s kept at %s", namespace.name, row.uri)
        return self.repo.get_namespace(namespace_id)

    def delete(self, namespace_id: int) -> None:
        """Remove the catalog from Flowfile: its rows, their grants and its secret. The other catalog is not touched.

        The rows its tables got for lineage go first, with their read links; any other table, flow or notebook in one
        of its schemas refuses the removal before anything is deleted.
        """
        namespace, row = self._row(namespace_id)
        schemas = self.repo.list_child_namespaces(namespace_id)
        for schema in schemas:
            tables = self.repo.count_tables_in_namespace(schema.id) - len(_table_rows(self._db, schema.id))
            flows = self.repo.count_flows_in_namespace(schema.id)
            notebooks = self.repo.count_notebooks_in_namespace(schema.id)
            if tables or flows or notebooks:
                raise NamespaceNotEmptyError(schema.id, tables=tables, flows=flows, notebooks=notebooks)
        secret = self._secret_row(row)
        for schema in schemas:
            drop_table_rows(self.repo, schema.id)
            self.repo.delete_namespace(schema.id)
        forget_tables(row.id)
        self.repo.delete_external_catalog(namespace_id)
        self.repo.delete_namespace(namespace_id)
        if secret is not None:
            self._db.delete(secret)
            self._db.commit()
        logger.info("Removed the catalog %s kept at %s from Flowfile", namespace.name, row.uri)

    # -- sync --

    def sync(self, namespace_id: int, *, force: bool = False) -> ExternalCatalogSyncResult:
        """Bring the schema rows in line with the other catalog's namespaces; never deletes a row."""
        from shared.iceberg_utils import list_schemas

        namespace, row = self._row(namespace_id)
        recent = row.synced_at is not None and (_now() - row.synced_at).total_seconds() < SYNC_MIN_SECONDS
        if recent and not force:
            return ExternalCatalogSyncResult(
                not_shown=row.not_shown, synced_at=row.synced_at, skipped=True, error=row.sync_error
            )
        try:
            names, not_shown = list_schemas(self._stored_ref(row))
        except ValueError as exc:
            row.sync_error = str(exc)
            self.repo.update_external_catalog(row)
            logger.info("Could not bring the catalog %s at %s in line", namespace.name, row.uri)
            return ExternalCatalogSyncResult(not_shown=row.not_shown, synced_at=row.synced_at, error=row.sync_error)
        now = _now()
        existing = {schema.name: schema for schema in self.repo.list_child_namespaces(namespace_id)}
        result = ExternalCatalogSyncResult(not_shown=not_shown, synced_at=now)
        for name in names:
            schema = existing.get(name)
            if schema is None:
                self._db.add(
                    CatalogNamespace(
                        name=name, parent_id=namespace_id, level=1, owner_id=namespace.owner_id, kept_elsewhere=True
                    )
                )
                result.added.append(name)
            elif schema.gone_since is not None:
                schema.gone_since = None
                result.back.append(name)
        for name, schema in existing.items():
            if name not in names and schema.gone_since is None:
                schema.gone_since = now
                result.gone.append(name)
        row.synced_at, row.sync_error, row.not_shown = now, None, not_shown
        self.repo.update_external_catalog(row)
        if force:
            forget_tables(row.id)
        return result

    # -- tables --

    def _schema(self, namespace_id: int, schema_id: int) -> tuple[CatalogNamespace, ExternalCatalog, CatalogNamespace]:
        namespace, row = self._row(namespace_id)
        schema = self.repo.get_namespace(schema_id)
        if schema is None or schema.parent_id != namespace_id:
            raise NamespaceNotFoundError(namespace_id=schema_id)
        if schema.gone_since is not None:
            raise ValueError(gone_sentence(namespace.name, schema.gone_since))
        return namespace, row, schema

    def tables(self, namespace_id: int, schema_id: int, *, refresh: bool = False) -> ExternalTableList:
        """The schema's tables as the other catalog lists them, kept ``TABLE_LIST_SECONDS`` in this process."""
        from shared.iceberg_utils import list_table_names

        namespace, row, schema = self._schema(namespace_id, schema_id)
        key = (row.id, schema.name)
        kept = _TABLE_LISTS.get(key)
        cached = kept is not None and not refresh and time.monotonic() - kept[0] < TABLE_LIST_SECONDS
        if not cached:
            kept = (time.monotonic(), _now(), list_table_names(self._stored_ref(row), schema.name))
            _TABLE_LISTS[key] = kept
        return ExternalTableList(
            tables=[
                ExternalTableOut(name=name, reference=f"{namespace.name}.{schema.name}.{name}") for name in kept[2]
            ],
            listed_at=kept[1],
            cached=cached,
        )

    def table(self, namespace_id: int, schema_id: int, name: str) -> ExternalTableDetail:
        """One table as the other catalog describes it, asked each time: its columns and metadata, no row count."""
        from shared.iceberg_utils import describe_table

        namespace, row, schema = self._schema(namespace_id, schema_id)
        described = describe_table(self._stored_ref(row).table(f"{schema.name}.{name}"))
        updated = described.updated_at_ms
        committed = described.last_commit_ms
        lineage = table_row(self._db, schema.id, name)
        writer = (
            self.repo.get_flow(lineage.source_registration_id) if lineage and lineage.source_registration_id else None
        )
        readers = self.repo.list_readers_for_table(lineage.id) if lineage is not None else []
        return ExternalTableDetail(
            name=name,
            reference=f"{namespace.name}.{schema.name}.{name}",
            table=f"{schema.name}.{name}",
            columns=[ColumnSchema(name=column, dtype=dtype_text(dtype)) for column, dtype in described.columns.items()],
            format_version=described.format_version,
            location=described.location,
            partitioned_by=list(described.partitioned_by),
            updated_at=datetime.fromtimestamp(updated / 1000, UTC).replace(tzinfo=None) if updated else None,
            last_commit_at=datetime.fromtimestamp(committed / 1000, UTC).replace(tzinfo=None) if committed else None,
            last_operation=described.last_operation,
            snapshot_count=described.snapshot_count,
            read_by_flows=[FlowSummary(id=flow.id, name=flow.name) for flow in readers],
            written_by=FlowSummary(id=writer.id, name=writer.name) if writer is not None else None,
        )


class OutsideTable(NamedTuple):
    """A table a node names in a catalog kept elsewhere, as Flowfile's catalog rows say, without asking that catalog.

    ``namespace_id`` is the schema's row, or the catalog's when the schema has no row (yet): what Use is checked on.
    """

    catalog: str
    schema: str
    table: str
    namespace_id: int

    @property
    def reference(self) -> str:
        return f"{self.catalog}.{self.schema}.{self.table}"


def _outside(db: Session, schema_full_name: str | None, table: str, namespace_id: int | None) -> OutsideTable | None:
    """``table`` in the schema kept elsewhere that ``catalog.schema`` names, else ``namespace_id`` is; else ``None``.

    The name decides when its catalog has a row, also one Flowfile keeps itself, which answers ``None``.
    """
    parts = schema_full_name.split(".") if schema_full_name else []
    if len(parts) == 2 and all(parts):
        catalog = (
            db.query(CatalogNamespace)
            .filter(CatalogNamespace.name == parts[0], CatalogNamespace.parent_id.is_(None))
            .first()
        )
        if catalog is not None:
            if not catalog.kept_elsewhere:
                return None
            schema = db.query(CatalogNamespace).filter_by(parent_id=catalog.id, name=parts[1]).first()
            return OutsideTable(catalog.name, parts[1], table, schema.id if schema is not None else catalog.id)
    schema = db.get(CatalogNamespace, namespace_id) if namespace_id is not None else None
    if schema is None or not schema.kept_elsewhere or schema.parent_id is None:
        return None
    catalog = db.get(CatalogNamespace, schema.parent_id)
    return OutsideTable(catalog.name, schema.name, table, schema.id)


def outside_table(
    db: Session, full_name: str | None, table_name: str | None, namespace_id: int | None, *, source: str | None
) -> OutsideTable | None:
    """The table a catalog reader names when its schema is kept elsewhere, from the database alone; else ``None``.

    Named as a table of Flowfile's own is: ``catalog.schema.table`` in ``full_name``, or a schema row's id in
    ``namespace_id`` with the table's name in ``table_name`` (else the last part of ``full_name``). A reader whose
    ``source`` is a remote catalog (the hub) names that catalog's table, never one of this Flowfile's rows.
    """
    if _remote(source):
        return None
    parts = full_name.split(".") if full_name else []
    if len(parts) == 3 and all(parts):
        return _outside(db, f"{parts[0]}.{parts[1]}", parts[2], None)
    name = table_name or (parts[-1] if parts else None)
    return _outside(db, None, name, namespace_id) if name else None


def outside_reader_table(db: Session, settings: NodeCatalogReader) -> OutsideTable | None:
    """``outside_table`` of a catalog reader's settings."""
    return outside_table(
        db,
        settings.catalog_full_table_name,
        settings.catalog_table_name,
        settings.catalog_namespace_id,
        source=settings.source,
    )


def _remote(source: str | None) -> bool:
    from flowfile_core.catalog.table_sources import is_remote

    return is_remote(source)


def _table_rows(db: Session, namespace_id: int) -> list[CatalogTable]:
    return db.query(CatalogTable).filter_by(namespace_id=namespace_id, storage_format=KEPT_ELSEWHERE_FORMAT).all()


def table_row(db: Session, schema_id: int, name: str) -> CatalogTable | None:
    """The lineage row of the table ``name`` in a schema kept elsewhere, or ``None`` when no node was shown it yet."""
    return (
        db.query(CatalogTable)
        .filter_by(namespace_id=schema_id, name=name, storage_format=KEPT_ELSEWHERE_FORMAT)
        .first()
    )


def ensure_table_row(db: Session, table: OutsideTable | None, *, written_by: int | None = None) -> CatalogTable | None:
    """The ``catalog_tables`` row of a table kept elsewhere, made the first time; ``None`` when its schema has no row.

    Called once the other catalog described the table for a node, or a flow wrote it (``written_by``, the flow's
    registration, then names that flow as the table's writer). The row holds no path, no row count and no columns,
    and belongs to the catalog's owner whoever asked. Two requests that make it at once make one row: the loser of
    the unique name in its schema rolls back and reads the winner's. Commits, so pass a session with no pending work.
    """
    if table is None:
        return None
    schema = db.get(CatalogNamespace, table.namespace_id)
    if schema is None or schema.parent_id is None or not schema.kept_elsewhere:
        return None
    row = table_row(db, schema.id, table.table)
    if row is None:
        catalog = db.get(CatalogNamespace, schema.parent_id)
        db.add(
            CatalogTable(
                name=table.table,
                namespace_id=schema.id,
                owner_id=catalog.owner_id,
                storage_format=KEPT_ELSEWHERE_FORMAT,
                source_registration_id=written_by,
            )
        )
        try:
            db.commit()
        except IntegrityError:
            db.rollback()
        row = table_row(db, schema.id, table.table)
    if row is not None and written_by is not None and row.source_registration_id != written_by:
        row.source_registration_id = written_by
        db.commit()
    return row


def kept_table_row_count(repo: CatalogRepository, namespace_id: int) -> int:
    """How many of a schema's ``catalog_tables`` rows are lineage rows of tables kept elsewhere."""
    return len(_table_rows(repo._db, namespace_id))


def drop_table_rows(repo: CatalogRepository, namespace_id: int) -> None:
    """Delete the lineage rows of a catalog kept elsewhere's schema, with their read links, favourites and grants, and
    the snapshots a kernel's reads of their tables left on the shared folder (``fvt-<row id>-*.arrow``), in each
    kernel's own folder too."""
    from shared.storage_config import storage

    kernels = storage.shared_directory.glob("kernels/*/catalog_virtual_results")
    folders = [storage.shared_virtual_results_directory, *kernels]
    for row in _table_rows(repo._db, namespace_id):
        repo.delete_table(row.id)
        for snapshot in (path for folder in folders for path in folder.glob(f"fvt-{row.id}-*.arrow")):
            snapshot.unlink(missing_ok=True)


def shared_server_refusal(reference: str) -> str:
    """The one sentence a notebook kernel gets for a table kept elsewhere (``catalog.schema.table``) on a server."""
    return f"On a shared server {reference} is read in a flow, not in this notebook."


def _kernel_read_ref(db: Session, catalog: str, schema: str, table: str, user_id: int | None) -> IcebergTableRef:
    """The table a notebook kernel reads, after Use is checked as ``user_id``; both kernel paths go through here.

    Where sharing is on (docker and server modes) every kernel on the server mounts the whole shared folder its
    snapshot would be written to, so another person's kernel could open it: the read is refused, after the access
    check, so someone without Use still gets the access sentence, and before the other catalog is asked anything.
    """
    from flowfile_core.auth import sharing

    ref = table_ref_for_run(db, catalog, f"{schema}.{table}", user_id, writes=False)
    if sharing.sharing_enabled():
        raise ValueError(shared_server_refusal(f"{catalog}.{schema}.{table}"))
    return ref


def kernel_table(db: Session, reference: str, namespace_id: int | None, user_id: int | None) -> CatalogTableOut | None:
    """The table a notebook kernel names in a catalog kept elsewhere, answered as a view with its columns; ``None``
    when ``reference`` names no table of such a catalog, so the caller asks the next catalog.

    Named as a cell names a table of Flowfile's own: ``catalog.schema.table``, or the table's name with its schema's
    row in ``namespace_id``. Use on the schema is checked as ``user_id``, the kernel's owner, before the other catalog
    is asked anything (``_kernel_read_ref``, which refuses every read on a shared server); that catalog then describes
    the table, asked for no storage key, and the table gets its hidden row, whose id the kernel's materialize names
    (``snapshot_scan``). A refusal is a ``ValueError`` with one sentence. No sign-in, ciphertext or key is in the
    answer: it is the row, its name and its columns.
    """
    from shared.iceberg_utils import describe_table

    outside = outside_table(db, reference, None, namespace_id, source=None)
    if outside is None or not outside.table:
        return None
    ref = _kernel_read_ref(db, outside.catalog, outside.schema, outside.table, user_id)
    if db.get(CatalogNamespace, outside.namespace_id).parent_id is None:
        raise ValueError(f"{outside.catalog} shows no schema {outside.schema} in Flowfile's catalog; refresh it first.")
    columns = describe_table(ref).columns
    row = ensure_table_row(db, outside)
    return CatalogTableOut(
        id=row.id,
        name=row.name,
        namespace_id=row.namespace_id,
        namespace_name=outside.schema,
        full_table_name=f"{outside.schema}.{outside.table}",
        qualified_name=outside.reference,
        owner_id=row.owner_id,
        is_remote_storage=True,
        schema_columns=[ColumnSchema(name=name, dtype=dtype_text(dtype)) for name, dtype in columns.items()],
        column_count=len(columns),
        table_type="virtual",
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def _ensure_table_rows(
    db: Session, schema: CatalogNamespace, owner_id: int, names: list[str]
) -> dict[str, CatalogTable]:
    """The hidden rows of the tables ``names`` in ``schema``, the missing ones made in one commit.

    When another request made one of them first, the commit fails on the unique name; each is then made as a single
    table's row is (``ensure_table_row``), which reads the row already there.
    """
    rows = {row.name: row for row in _table_rows(db, schema.id)}
    missing = [name for name in names if name not in rows]
    if missing:
        db.add_all(
            CatalogTable(name=name, namespace_id=schema.id, owner_id=owner_id, storage_format=KEPT_ELSEWHERE_FORMAT)
            for name in missing
        )
        try:
            db.commit()
        except IntegrityError:
            db.rollback()
            catalog = db.get(CatalogNamespace, schema.parent_id)
            for name in missing:
                ensure_table_row(db, OutsideTable(catalog.name, schema.name, name, schema.id))
        rows = {row.name: row for row in _table_rows(db, schema.id)}
    return rows


def schema_tables(db: Session, namespace_id: int, user_id: int | None) -> list[CatalogTableOut] | None:
    """The tables the other catalog has in a schema kept elsewhere, asked live; ``None`` when ``namespace_id`` is not
    such a schema, so the caller lists the rows kept here.

    What ``ff``'s ``list_tables`` answers for such a schema, in a script, a flow's kernel session and a catalog page's
    cell alike. Use on the schema is checked as ``user_id`` before the other catalog is asked anything
    (``allowed_catalog`` on this very catalog, which another may share a name with, as a read; listing names is
    allowed on a shared server too, as the tree lists them). A schema the other catalog no longer has answers ``[]``
    without asking. Each table is answered as ``kernel_table`` answers it, with its hidden row's id (made when
    missing), but not described: no columns, no counts. Its lineage is the hidden row's, as the table's panel names
    it (``ExternalCatalogService.table``): the flows that read it and the flow that wrote it, from the database
    alone. A catalog that cannot be reached or refuses is a ``ValueError`` with its sentence. No sign-in, ciphertext
    or key is in the answer.
    """
    schema = db.get(CatalogNamespace, namespace_id)
    if schema is None or not schema.kept_elsewhere or schema.parent_id is None:
        return None
    catalog = db.get(CatalogNamespace, schema.parent_id)
    allowed_catalog(db, catalog.name, schema.name, user_id, writes=False, catalog_id=catalog.id)
    if schema.gone_since is not None:
        return []
    repo = SQLAlchemyCatalogRepository(db)
    listed = ExternalCatalogService(repo).tables(catalog.id, schema.id, refresh=True)
    names = [table.name for table in listed.tables]
    rows = _ensure_table_rows(db, schema, catalog.owner_id, names)
    answer = []
    for name in names:
        row = rows[name]
        writer = repo.get_flow(row.source_registration_id) if row.source_registration_id else None
        answer.append(
            CatalogTableOut(
                id=row.id,
                name=name,
                namespace_id=schema.id,
                namespace_name=schema.name,
                full_table_name=f"{schema.name}.{name}",
                qualified_name=f"{catalog.name}.{schema.name}.{name}",
                owner_id=row.owner_id,
                is_remote_storage=True,
                table_type="virtual",
                source_registration_id=writer.id if writer is not None else None,
                source_registration_name=writer.name if writer is not None else None,
                read_by_flows=[FlowSummary(id=flow.id, name=flow.name) for flow in repo.list_readers_for_table(row.id)],
                created_at=row.created_at,
                updated_at=row.updated_at,
            )
        )
    return answer


def snapshot_scan(db: Session, row: CatalogTable, user_id: int | None):
    """The plan a kernel's snapshot of the table kept elsewhere behind hidden ``row`` is written from.

    Use is checked as ``user_id`` (and the read refused on a shared server, ``_kernel_read_ref``) and the catalog
    describes the table here, asked for no key; the plan holds the table's ``IcebergTableRef`` (the sign-in's
    ciphertext only) and those columns, so the process that runs it, the worker, asks the catalog for the keys. A
    refusal is a ``ValueError`` with one sentence.
    """
    from shared.iceberg_utils import describe_table, scan_iceberg_table

    schema = db.get(CatalogNamespace, row.namespace_id)
    catalog = db.get(CatalogNamespace, schema.parent_id) if schema is not None and schema.parent_id else None
    if catalog is None:
        raise ValueError(f"The table {row.name} is no longer in a catalog kept elsewhere.")
    ref = _kernel_read_ref(db, catalog.name, schema.name, row.name, user_id)
    return scan_iceberg_table(ref, schema=describe_table(ref).columns)


def outside_write_target(db: Session, settings: CatalogWriteSettings) -> OutsideTable | None:
    """The table a catalog writer names in a schema kept elsewhere, from the database alone; else ``None``.

    Named as a writer names a schema of Flowfile's own, name first: ``catalog.schema`` in ``namespace_full_name``
    decides when its catalog has a row, else the schema row ``namespace_id``. ``table`` is empty while the writer names
    no table yet. A writer on the catalog row itself is no such table: nothing is written into a catalog. A writer
    whose ``source`` is a remote catalog (the hub) names that catalog's schema, never one of this Flowfile's rows.
    """
    if _remote(settings.source):
        return None
    return _outside(db, settings.namespace_full_name, settings.table_name or "", settings.namespace_id)


_REFUSED_WRITE_MODES = {
    "upsert": "Upsert",
    "update": "Update",
    "delete": "Delete",
    "scd2": "SCD2",
    "error": "Error if exists",
    "virtual": "Virtual Table",
}


def outside_write_refusal(
    catalog: str, *, table: str | None = None, write_mode: str, track_changes: bool, partition_by: list[str] | None
) -> str | None:
    """Why a writer cannot write a table kept elsewhere as its settings ask, in one sentence; ``None`` when it can.

    The one wording of these refusals, for the settings route and for the run, naming each choice by the label the
    writer's drawer shows it with (``el/catalogWriter/outsideTarget.ts`` says the same): the write is
    ``iceberg_write``, which only appends to or overwrites the table as it is. A table name with a dot is refused as
    a Delta table's is, since the other catalog would read it as a nested namespace.
    """
    if table and "." in table:
        try:
            reject_dot_in_name(table, "Table")
        except ValueError as exc:
            return str(exc)
    choice = _REFUSED_WRITE_MODES.get(write_mode)
    if choice is None and track_changes:
        choice = "Track changes"
    if choice is None and partition_by:
        choice = "Partition by"
    if choice is None:
        return None
    return f"{catalog} keeps this table. Flowfile can Append to it or Overwrite it; {choice} is not available there."


def refuse_outside_write(outside: OutsideTable | None, settings: CatalogWriteSettings) -> None:
    """Raise ``outside_write_refusal``'s sentence for a choice it refuses; nothing for any other target."""
    if outside is None:
        return
    refusal = outside_write_refusal(
        outside.catalog,
        table=outside.table,
        write_mode=settings.write_mode,
        track_changes=settings.track_changes,
        partition_by=settings.partition_by,
    )
    if refusal is not None:
        raise ValueError(refusal)


def outside_read_refusal(catalog: str, *, changes: bool, version: bool) -> str | None:
    """Why a reader cannot read a table kept elsewhere as its settings ask, in one sentence; ``None`` when it can.

    The reader's drawer says the same words (``el/catalogPick.ts``: ``outsideNoChanges``, ``outsideNoVersion``).
    """
    if changes:
        return (
            f"{catalog} keeps this table. Flowfile can read it only as it is now; reading its changes is not "
            "available there."
        )
    if version:
        return (
            f"{catalog} keeps this table. Flowfile can read it only as it is now; reading it at a version is not "
            "available there."
        )
    return None


def read_only_refusal(schema: str) -> str:
    """The one sentence for someone who may read the schema ``catalog.schema`` and not write it, for the run and the
    writer's settings route."""
    return f"You may read {schema} but not write it; ask its owner to let you write it."


def table_ref_for_run(
    db: Session, catalog_name: str, table: str, user_id: int | None, *, writes: bool
) -> IcebergTableRef:
    """The table a flow names through a catalog kept elsewhere, as an ``IcebergTableRef`` holding only ciphertext.

    The catalog is found and the run's grants checked by ``allowed_catalog``.
    """
    chosen = allowed_catalog(db, catalog_name, table.split(".", 1)[0], user_id, writes=writes)
    return _catalog_ref(db, chosen).table(table)


def allowed_catalog(
    db: Session,
    catalog_name: str,
    schema_name: str,
    user_id: int | None,
    *,
    writes: bool,
    catalog_id: int | None = None,
) -> ExternalCatalog:
    """The catalog kept elsewhere named ``catalog_name`` that ``user_id`` may read (or, ``writes``, write)
    ``schema_name`` of; a refusal is a ``ValueError`` with one sentence.

    ``catalog_id`` (a level-0 namespace id) checks that one catalog only, for a caller that already knows which
    catalog it reads, since two catalogs can carry one name. Without it the catalog is found by name, the run's own
    catalog first, else the lowest id the user may reach. Allowed when
    the run is for nobody (an internal or scheduled run), sharing is off or the user is an administrator; otherwise
    Use on the schema (the catalog row when there is no such schema row) for a read, and a writable schema for a
    write. An unresolvable user is refused.
    """
    from flowfile_core.auth import sharing
    from flowfile_core.database.models import User

    rows = SQLAlchemyCatalogRepository(db).get_external_catalog_by_name(catalog_name)
    if catalog_id is not None:
        rows = [row for row in rows if row.namespace_id == catalog_id]
    own = [
        row for row in rows if user_id is not None and db.get(CatalogNamespace, row.namespace_id).owner_id == user_id
    ]
    restricted = user_id is not None and sharing.sharing_enabled()
    user = db.get(User, user_id) if restricted else None
    if restricted and user is None:
        raise ValueError("The user this run is for could not be found; nothing is read or written.")
    if restricted and getattr(user, "is_admin", False):
        restricted = False

    def target(row: ExternalCatalog) -> int:
        schema = db.query(CatalogNamespace).filter_by(parent_id=row.namespace_id, name=schema_name).first()
        return schema.id if schema is not None else row.namespace_id

    def reachable(row: ExternalCatalog) -> bool:
        return not restricted or sharing.can_use(db, user, "catalog_namespace", target(row))

    chosen = own[0] if own else next((row for row in rows if reachable(row)), None)
    if not rows:
        raise ValueError(f"No catalog named {catalog_name!r} is kept elsewhere in Flowfile's catalog.")
    if chosen is None or (not writes and not reachable(chosen)):
        raise ValueError(f"You have no access to {catalog_name}.{schema_name}; ask its owner to share it.")
    if writes and restricted:
        from flowfile_core.catalog.access import AccessResolver

        if target(chosen) not in AccessResolver(db, user).writable_namespace_ids():
            raise ValueError(read_only_refusal(f"{catalog_name}.{schema_name}"))
    return chosen
