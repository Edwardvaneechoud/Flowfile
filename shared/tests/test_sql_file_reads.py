"""SQL over given tables never reads a file: Polars 2.2 reads a quoted path in a ``FROM``, which is no function call."""

import polars as pl
import pytest
from polars.io.plugins import register_io_source

from shared.sql_validation import execute_over_tables, validate_sql_query

FILE_READS_REFUSED = "reading files is disabled"


@pytest.fixture
def tables() -> dict[str, pl.LazyFrame]:
    return {"input_1": pl.LazyFrame({"a": [1, 2]}), "default.orders": pl.LazyFrame({"a": [7]})}


@pytest.fixture
def secret(tmp_path) -> str:
    path = tmp_path / "secret.csv"
    path.write_text("a\n1\n")
    return path.as_posix()


@pytest.mark.parametrize(
    "query",
    [
        "SELECT * FROM '{path}'",
        "SELECT * FROM E'{path}'",
        "SELECT * FROM ('{path}') AS x",
        "SELECT * FROM input_1, '{path}'",
        "SELECT * FROM input_1 JOIN '{path}' AS x ON input_1.a = x.a",
        "SELECT * FROM input_1 WHERE a IN (SELECT a FROM '{path}')",
        "WITH x AS (SELECT * FROM '{path}') SELECT * FROM x",
        "SELECT a FROM input_1 UNION ALL SELECT a FROM '{path}'",
        "SELECT * FROM 'file://{path}'",
        "SELECT * FROM 'http://127.0.0.1:9/x.csv'",
    ],
)
def test_a_quoted_path_is_refused_where_the_gate_lets_it_pass(query, tables, secret):
    sql = query.format(path=secret)
    validate_sql_query(sql)

    with pytest.raises(pl.exceptions.SQLInterfaceError, match=FILE_READS_REFUSED):
        execute_over_tables(sql, tables).collect()


@pytest.mark.parametrize(
    "query",
    [
        "SELECT * FROM read_csv('{path}')",
        "WITH read_csv AS (SELECT 1) SELECT * FROM read_csv('{path}')",
        """SELECT * FROM input_1 WHERE a IN (WITH "{path}" AS (SELECT 1 AS a) SELECT a FROM "{path}")
           AND a IN (SELECT a FROM '{path}')""",
        "COPY input_1 FROM '{path}'",
        "/* /* */ SELECT */ COPY input_1 FROM '{path}'",
        "/* /* */ SELECT \\ */ COPY input_1 FROM '{path}'",
    ],
)
def test_other_ways_to_a_file_are_refused_without_the_gate(query, tables, secret):
    with pytest.raises(pl.exceptions.SQLInterfaceError, match=FILE_READS_REFUSED):
        execute_over_tables(query.format(path=secret), tables).collect()


def test_a_file_is_not_written(tables, tmp_path):
    target = tmp_path / "out.csv"
    with pytest.raises(pl.exceptions.SQLInterfaceError, match="writing files is disabled"):
        execute_over_tables(f"COPY input_1 TO '{target.as_posix()}'", tables).collect()
    assert not target.exists()


@pytest.mark.parametrize(
    ("query", "rows"),
    [
        ("SELECT * FROM INPUT_1", [(1,), (2,)]),
        ("SELECT * FROM 'input_1'", [(1,), (2,)]),
        ("SELECT * FROM default.orders", [(7,)]),
        ('WITH "my step" AS (SELECT * FROM input_1) SELECT * FROM "my step"', [(1,), (2,)]),
        ('WITH "q.x" AS (SELECT * FROM input_1) SELECT * FROM "q.x"', [(1,), (2,)]),
        ("SELECT a FROM input_1 WHERE REGEXP_LIKE(CAST(a AS VARCHAR), '\\d')", [(1,), (2,)]),
        ("SELECT * FROM (VALUES (1)) v(a)", [(1,)]),
    ],
)
def test_known_names_still_answer(query, rows, tables):
    assert sorted(execute_over_tables(query, tables).collect().rows()) == rows


def test_an_unknown_table_is_named(tables):
    with pytest.raises(pl.exceptions.SQLInterfaceError, match="relation 'nope' was not found"):
        execute_over_tables("SELECT * FROM nope", tables).collect()


@pytest.mark.parametrize("query", ["SELECT * FROM t", "WITH x AS (SELECT * FROM t) SELECT * FROM x"])
def test_a_query_over_known_names_opens_no_table(query):
    """A table on object storage is opened where the plan runs, not where the query is planned."""

    def opened():
        raise AssertionError("the table was opened while the query was planned")

    table = register_io_source(lambda *_: iter(()), schema=opened)

    execute_over_tables(query, {"t": table})
