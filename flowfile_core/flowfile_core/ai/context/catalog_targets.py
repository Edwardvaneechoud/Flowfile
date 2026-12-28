"""Where an AI's proposed Write to Catalog step may write: a new table in a schema the person may write to.

The assistant only ever makes new tables. :func:`new_table` is the one check of a step before it is staged, by either
build path: its write mode becomes ``error``, so the run stops when the table exists by then, its schema is one the
person may write to (:func:`writable_schemas`) and its name is free now. The node policy
(:func:`flowfile_core.ai.node_policy.makes_a_new_table`) holds the mode again when the person accepts, and the run
checks the person's right to write there as it does for any writer.
"""

from __future__ import annotations

import logging
import re
import unicodedata
from typing import Any, NamedTuple

logger = logging.getLogger(__name__)

SCHEMAS_LISTED = 20
NAME_CHARS = 128
HEADING = "## Catalog schemas you may write a new table to"
_INTRO = (
    "Only when the request asks to save, store, keep or publish a result as a table in the catalog. The first one is "
    "used when the request names no schema."
)
FOR_THE_STAGES = (
    "Then stage one `catalog_writer`, for the person to review, below the last step that holds the result: "
    '`{"catalog_write_settings": {"table_name": "sales_per_city", "namespace_full_name": "<a schema below, copied '
    'exactly>", "write_mode": "error"}}`. The table name holds no dots. `write_mode` is always `"error"`: you only '
    "make tables that do not exist yet. Replacing, appending to or updating a table that is there is the person's to "
    "do: say so and describe the **Write to Catalog** step. Nothing can follow the step, and once it is on the canvas "
    "you cannot change or delete it. Never add one the person did not ask for."
)
_BAD_NAME = re.compile(r"[\\/\x00-\x1f.\"'`]")


NO_SCHEMA_HEADING = "## Saving in the catalog"
"""Above the sentence that says why nothing can be saved, in every message that carries it. Not :data:`HEADING`, the
heading of the schemas a run may write to: the one-call instructions tell the model to answer when the message has no
such section."""
NO_SCHEMA = "There is no catalog schema this person may write to."
KEPT_ON_A_HUB = (
    "This Flowfile keeps its tables in the catalog of the hub it is connected to, where the assistant does not save. "
    "To save a result there, the person adds a Write to Catalog step by hand."
)


class Schema(NamedTuple):
    """A schema by its full name, ``catalog.schema``, and its id."""

    name: str
    id: int


class NotWritable(ValueError):
    """Why a proposed Write to Catalog step is refused, in one or two sentences; ``for_model`` adds what a model is to
    do about it."""

    def __init__(self, said: str, to_do: str = "") -> None:
        super().__init__(said)
        self.for_model = f"{said} {to_do}".strip()


def writable_schemas(db: Any, user: Any) -> list[Schema]:
    """This machine's schemas ``user`` may write to, the default one first; none while its own catalog is not where
    work is saved."""
    from flowfile_core.auth import sharing
    from flowfile_core.catalog import CatalogService, SQLAlchemyCatalogRepository, save_places, table_sources
    from flowfile_core.catalog.access import AccessResolver
    from flowfile_core.catalog.validators import format_full_name

    if not table_sources.local_catalog_offered():
        return []
    access = AccessResolver(db, user) if sharing.sharing_enabled() else None
    rows = save_places.schemas(db, access, None)
    default = CatalogService(SQLAlchemyCatalogRepository(db)).get_default_namespace_id()
    found = [Schema(format_full_name(row["catalog"], row["schema"]), row["namespace_id"]) for row in rows]
    return sorted(found, key=lambda schema: schema.id != default)


def why_none() -> str:
    """Why this install lists no schema: its own catalog is not where work is saved, or the person may write to
    none."""
    from flowfile_core.catalog import table_sources

    return NO_SCHEMA if table_sources.local_catalog_offered() else KEPT_ON_A_HUB


def none_listed(why: str | None) -> str:
    """The message's section saying ``why`` this run can save no catalog table, under its heading; ``""`` when
    there is nothing to say."""
    return f"{NO_SCHEMA_HEADING}\n{why}" if why else ""


def listed(names: list[str], how: str = "") -> str:
    """The message's section naming the schemas a run may write to, with ``how`` to write one when the instructions
    do not say it (:data:`FOR_THE_STAGES`), or ``""`` when there are none."""
    if not names:
        return ""
    more = [f"- and {len(names) - SCHEMAS_LISTED} more"] if len(names) > SCHEMAS_LISTED else []
    said = " ".join(part for part in (_INTRO, how) if part)
    return "\n".join([HEADING, said, *(f"- `{name}`" for name in names[:SCHEMAS_LISTED]), *more])


def _schema_of(written: Any, schemas: list[Schema]) -> Schema:
    if not schemas:
        raise NotWritable(why_none())
    wanted = written.namespace_full_name
    if wanted:
        same = [s for s in schemas if s.name.casefold() == wanted.casefold()]
        # a schema named without its catalog is taken when only one has that name
        same = same or [s for s in schemas if s.name.casefold().endswith(f".{wanted.casefold()}")]
        if len(same) == 1:
            return same[0]
        names = ", ".join(f"`{s.name}`" for s in schemas[:SCHEMAS_LISTED])
        raise NotWritable(f"`{wanted}` is no schema this person may write to. They may write to: {names}.")
    if written.namespace_id is not None:
        found = next((s for s in schemas if s.id == written.namespace_id), None)
        if found is None:
            raise NotWritable("That is no schema this person may write to; name one by `namespace_full_name`.")
        return found
    return schemas[0]


def new_table(settings: Any, user_id: int | None) -> Any:
    """``settings`` (a ``NodeCatalogWriter``) as a step that makes a new table: its schema named and found, its write
    mode ``error``. Raises :class:`NotWritable` for any other kind of write, a schema the person may not write to, an
    unusable name or a name that is taken."""
    from flowfile_core.ai import node_policy
    from flowfile_core.database.connection import get_db_context
    from flowfile_core.database.models import CatalogTable, User

    written = settings.catalog_write_settings
    if written.write_mode == "overwrite":
        written = written.model_copy(update={"write_mode": "error"})
    if not node_policy.makes_a_new_table({"catalog_write_settings": written}):
        raise NotWritable(
            "You only make new catalog tables: no append, upsert, update, delete, SCD2 or virtual write, no key "
            "columns and no change tracking. Tell the person to add a Write to Catalog step for that themselves."
        )
    # one spelling per name: the letters a reader sees, so no table is made that looks like one that is there
    name = unicodedata.normalize("NFKC", written.table_name or "").strip()
    if not name:
        raise NotWritable("Name the new table in `table_name`.")
    unseen = any(unicodedata.category(c) == "Cf" for c in name)
    if len(name) > NAME_CHARS or _BAD_NAME.search(name) or unseen or "${" in name:
        raise NotWritable(
            f"`{name[:NAME_CHARS]}` is no table name: leave out dots, slashes, quotes and parameters, and put the "
            "schema in `namespace_full_name`."
        )
    with get_db_context() as db:
        user = db.get(User, user_id) if user_id is not None else None
        if user is None:
            raise NotWritable("The person this run is for could not be found.")
        schema = _schema_of(written, writable_schemas(db, user))
        names = db.query(CatalogTable.name).filter(CatalogTable.namespace_id == schema.id)
        if name.casefold() in {unicodedata.normalize("NFKC", row.name).casefold() for row in names}:
            raise NotWritable(
                f"The table `{schema.name}.{name}` already exists, and the assistant only makes new tables. Use "
                "another name, or add a Write to Catalog step by hand to replace or extend it.",
                "When the request gave this name, never pick another one: stage no table, and tell the person this and "
                "ask which name to use. When you made the name up, make up another.",
            )
    update = {
        "table_name": name,
        "write_mode": "error",
        "namespace_id": schema.id,
        "namespace_full_name": schema.name,
        "source": "local",
        "partition_by": [],
    }
    return settings.model_copy(update={"catalog_write_settings": written.model_copy(update=update)})


def run_once_note(settings: dict[str, Any]) -> str:
    """What the card says of a step that makes a new table."""
    written = settings.get("catalog_write_settings") or {}
    name = ".".join(part for part in (written.get("namespace_full_name"), written.get("table_name")) if part)
    return (
        f"Makes the new table {name}. The flow stops when that table already exists, so to run it again, set "
        "Write mode to Overwrite in the Write to Catalog step."
    )


__all__ = [
    "HEADING",
    "NO_SCHEMA_HEADING",
    "NotWritable",
    "Schema",
    "listed",
    "new_table",
    "none_listed",
    "run_once_note",
    "writable_schemas",
]
