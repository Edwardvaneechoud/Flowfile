"""What an AI request may send to a model, decided in one place.

:func:`may_send_values` is the server's switch (``FLOWFILE_AI_SEND_DATA``) and the person's own together; a request
that does not say counts as "no values". :func:`withheld_for` is what the semantic model keeps from AI among some
catalog tables (Confidential and Restricted columns, whole tables, and tables whose level could not be read).

For a flow's context: :func:`settings_without_values` is a node's settings with the data typed into them left out (a
Manual Input node's rows, a basic filter's values, the literals of every formula field); :func:`kept_columns` names
the columns a flow's Catalog Reader nodes read that are kept from AI, and :func:`without_names` takes those names out
of settings and text.
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Iterable
from typing import Any

from pydantic import BaseModel

from flowfile_core.ai.feature_flag import send_data_allowed
from flowfile_core.schemas.input_schema import RawData
from flowfile_core.schemas.transform_schema import BasicFilter

logger = logging.getLogger(__name__)

VALUE_PLACEHOLDER = "<value>"
KEPT_PLACEHOLDER = "<kept back>"
_FILTER_VALUES = frozenset({"value", "value2", "filter_value"})
_LITERAL = re.compile(
    r"""(?P<keep>\[[^\]]*\]|\$\{[^}]*\})|'(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*"|(?<![\w.])\d+(?:\.\d+)?(?![\w.])"""
)


def may_send_values(request_allows: bool | None) -> bool:
    """Whether data values may go to a cloud model: the person said yes and the server allows it."""
    return request_allows is True and send_data_allowed()


def withheld_for(db: Any, table_ids: list[int]):
    """What the semantic model keeps from AI among ``table_ids``, a ``Withheld``; read fails closed."""
    from flowfile_core.catalog.semantic.confidentiality import read_withheld

    return read_withheld(db, table_ids)


def mask_literals(expression: str) -> str:
    """``expression`` with each quoted text and each number replaced by the placeholder; ``[column]`` references and
    ``${parameter}`` references stay as written."""
    return _LITERAL.sub(lambda m: m.group("keep") or VALUE_PLACEHOLDER, expression)


def settings_without_values(settings: Any) -> dict[str, Any]:
    """A node's settings as a prompt shows them, without the data typed into them. Settings that are not a model, or
    do not dump, show nothing."""
    if not isinstance(settings, BaseModel):
        return {}
    try:
        dumped = settings.model_dump(mode="json", exclude_none=True)
    except Exception:  # noqa: BLE001
        logger.warning("settings of %s could not be read without values", type(settings).__name__, exc_info=True)
        return {}
    return _strip(settings, dumped)


def _is_expression(model: BaseModel, name: str) -> bool:
    extra = type(model).model_fields[name].json_schema_extra
    return isinstance(extra, dict) and extra.get("expression") is True


def _strip(model: BaseModel, dumped: dict[str, Any]) -> dict[str, Any]:
    for name in type(model).model_fields:
        if name not in dumped:
            continue
        value = getattr(model, name, None)
        if isinstance(model, RawData) and name == "data":
            rows = len(value[0]) if value else 0
            dumped[name] = f"<{rows} rows left out>"
        elif isinstance(model, BasicFilter) and name in _FILTER_VALUES:
            dumped[name] = VALUE_PLACEHOLDER if dumped[name] else dumped[name]
        elif isinstance(dumped[name], str) and _is_expression(model, name):
            dumped[name] = mask_literals(dumped[name])
        elif isinstance(value, BaseModel) and isinstance(dumped[name], dict):
            _strip(value, dumped[name])
        elif isinstance(value, list | tuple) and isinstance(dumped[name], list):
            for item, out in zip(value, dumped[name], strict=False):
                if isinstance(item, BaseModel) and isinstance(out, dict):
                    _strip(item, out)
    return dumped


def _reader_columns(db: Any, node: Any, table_id: int) -> set[str]:
    """Every column a Catalog Reader node's table has: its stored columns and the node's own schema."""
    from flowfile_core.database.models import CatalogTable

    names: set[str] = set()
    row = db.get(CatalogTable, table_id)
    if row is not None and row.schema_json:
        try:
            names.update(column["name"] for column in json.loads(row.schema_json))
        except (TypeError, ValueError, KeyError):
            logger.warning("stored columns of catalog table %s could not be read", table_id)
    predicted = getattr(getattr(node, "node_schema", None), "predicted_schema", None)
    if not predicted and not names:
        try:
            predicted = node.get_predicted_schema()
        except Exception:  # noqa: BLE001
            predicted = None
    names.update(column.column_name for column in predicted or [])
    return names


def _query_tables(db: Any, sql_query: str) -> list[int]:
    """The ids of the catalog tables whose name ``sql_query`` holds as a word: every table the query may read."""
    from flowfile_core.database.models import CatalogTable

    return [
        table_id
        for table_id, name in db.query(CatalogTable.id, CatalogTable.name).all()
        if name and re.search(rf"(?<!\w){re.escape(name)}(?!\w)", sql_query, re.IGNORECASE)
    ]


def _reader_tables(db: Any, settings: Any) -> list[int]:
    """The catalog tables a Catalog Reader node reads: the one it names by id and the ones its SQL query names."""
    table_id = getattr(settings, "catalog_table_id", None)
    sql_query = getattr(settings, "sql_query", None)
    return ([table_id] if table_id is not None else []) + (_query_tables(db, sql_query) if sql_query else [])


def kept_columns(db: Any, graph: Any) -> frozenset[str]:
    """The names of the columns ``graph``'s Catalog Reader nodes read that are kept from AI; a whole table kept back
    names all of its columns."""
    readers = {
        node: _reader_tables(db, node.setting_input) for node in graph.nodes if node.node_type == "catalog_reader"
    }
    table_ids = sorted({table_id for ids in readers.values() for table_id in ids})
    if not table_ids:
        return frozenset()
    withheld = withheld_for(db, table_ids)
    if not withheld:
        return frozenset()
    names: set[str] = set()
    for node, ids in readers.items():
        for table_id in ids:
            if withheld.whole_table(table_id):
                names.update(_reader_columns(db, node, table_id))
            else:
                names.update(withheld.columns.get(table_id, ()))
    return frozenset(names)


def _names_pattern(names: Iterable[str]) -> re.Pattern[str] | None:
    words = sorted({n for n in names if n}, key=len, reverse=True)
    if not words:
        return None
    return re.compile(r"(?<!\w)(?:" + "|".join(re.escape(w) for w in words) + r")(?!\w)")


def without_names(value: Any, names: Iterable[str]) -> Any:
    """``value`` (text, or settings of dicts and lists) with each of ``names`` replaced by the kept-back mark, in keys
    and in text."""
    pattern = _names_pattern(names)
    return value if pattern is None else _replace(value, pattern)


def _replace(value: Any, pattern: re.Pattern[str]) -> Any:
    if isinstance(value, str):
        return pattern.sub(KEPT_PLACEHOLDER, value)
    if isinstance(value, dict):
        return {_replace(k, pattern): _replace(v, pattern) for k, v in value.items()}
    if isinstance(value, list):
        return [_replace(v, pattern) for v in value]
    return value


__all__ = [
    "KEPT_PLACEHOLDER",
    "VALUE_PLACEHOLDER",
    "kept_columns",
    "mask_literals",
    "may_send_values",
    "settings_without_values",
    "withheld_for",
    "without_names",
]
