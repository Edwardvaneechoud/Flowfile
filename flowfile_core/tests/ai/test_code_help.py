"""AI help in the code editors: the checks, what the model is shown, and the route."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Callable, Iterator
from types import SimpleNamespace
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.ai import code_check, code_help, code_help_routes, data_rule
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as PydanticUser
from flowfile_core.flowfile.flow_data_engine.polars_code_parser import polars_code_parser
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.notebook.render import render
from flowfile_core.notebook.runner import install_notebook_runner
from flowfile_core.schemas import input_schema, schemas, transform_schema
from tests.ai.fake_providers import ScriptedProvider

_FLOW_ID = 9877
_USER = PydanticUser(id=1, username="local_user")
_PROMPTS = Path(code_help.__file__).parent / "prompts"


def _table(graph: FlowGraph, node_id: int, columns: dict[str, tuple[str, list[Any]]], name: str) -> None:
    graph.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=_FLOW_ID,
            node_id=node_id,
            node_reference=name,
            raw_data_format=input_schema.RawData(
                columns=[input_schema.MinimalFieldInfo(name=n, data_type=t) for n, (t, _) in columns.items()],
                data=[values for _, values in columns.values()],
            ),
        )
    )


def _connect(graph: FlowGraph, source: int, target: int) -> None:
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(source, target))


@pytest.fixture
def flow() -> Iterator[FlowGraph]:
    """Orders and products going into a Polars Code, an SQL and a Python Script step."""
    install_notebook_runner()
    graph = FlowGraph(
        flow_settings=schemas.FlowSettings(
            flow_id=_FLOW_ID, execution_mode="Development", execution_location="local", path="/tmp/test_code_help"
        ),
        name="code_help",
    )
    _table(
        graph,
        1,
        {"city": ("String", ["Utrecht", "Delft"]), "ordered": ("String", ["03/01/2026", "04/02/2026"]),
         "amount": ("Float64", [10.5, 2.0])},
        "orders",
    )  # fmt: skip
    _table(graph, 2, {"city": ("String", ["Utrecht"]), "region": ("String", ["Midden"])}, "regions")
    where = {"flow_id": _FLOW_ID, "depending_on_ids": [1, 2]}
    graph.add_polars_code(
        input_schema.NodePolarsCode(
            node_id=3, polars_code_input=transform_schema.PolarsCodeInput(polars_code="output_df = input_df_1"), **where
        )
    )
    graph.add_sql_query(
        input_schema.NodeSqlQuery(
            node_id=4, sql_query_input=transform_schema.SqlQueryInput(sql_code="SELECT * FROM input_1"), **where
        )
    )
    for target in (3, 4):
        _connect(graph, 1, target)
        _connect(graph, 2, target)
    flow_file_handler._flows[_FLOW_ID] = graph
    flow_file_handler._register_user_session(1, _FLOW_ID)
    yield graph
    flow_file_handler._flows.pop(_FLOW_ID, None)


@pytest.fixture
def ask(monkeypatch: pytest.MonkeyPatch, flow: FlowGraph) -> Iterator[Callable[..., tuple[dict[str, Any], ScriptedProvider]]]:
    """``ask(body, *replies)``: the route's answer and the model it asked."""
    main.app.dependency_overrides[get_current_active_user] = lambda: _USER
    client = TestClient(main.app)

    def send(body: dict[str, Any], *replies: str, status: int = 200) -> tuple[dict[str, Any], ScriptedProvider]:
        model = ScriptedProvider(replies[:-1], then=replies[-1])
        monkeypatch.setattr(code_help_routes, "resolve", lambda *_a, **_k: model)
        response = client.post("/ai/code_help", json={"send_values": True, **body})
        assert response.status_code == status, response.text
        return response.json(), model

    yield send
    main.app.dependency_overrides.pop(get_current_active_user, None)


def _polars(prompt: str = "do it", **more: Any) -> dict[str, Any]:
    return {"place": "polars_code", "flow_id": _FLOW_ID, "node_id": 3, "prompt": prompt, **more}


def _reply(code: str, said: str = "Does it.", language: str = "python") -> str:
    return f"{said}\n\n```{language}\n{code}\n```"


_GOOD = 'def transform(orders, regions):\n    return orders.join(regions, on="city", how="left")'


# --- the prompts ---------------------------------------------------------------------------------------------------


def _examples(place: str) -> list[str]:
    text = (_PROMPTS / f"code_help_{place}.md").read_text()
    return [code.strip() for code in re.findall(r"```(?:python|sql)\n(.*?)```", text, re.DOTALL)]


def test_the_polars_examples_run_and_give_what_they_say() -> None:
    changes, totals = _examples("polars_code")
    orders = pl.LazyFrame(
        {"customer": ["a", "b", "a"], "ordered": ["10/01/2026", "03/01/2026", "03/01/2026"], "amount": [5.0, 1.0, 2.0]}
    )
    out = polars_code_parser.get_executable(changes, 1)(orders).collect()
    assert out["change"].to_list() == [None, 3.0, None]
    products = pl.LazyFrame({"sku": ["x", "x", "y"], "category": ["A", "A", "B"]})
    sold = pl.LazyFrame({"sku": ["x", "y"], "amount": [2.0, 9.0]})
    out = polars_code_parser.get_executable(totals, 2)(sold, products).collect()
    assert out.rows() == [("B", 9.0), ("A", 2.0)]
    assert all(code_check.is_plain_polars(code) for code in (changes, totals))


def test_the_sql_example_runs() -> None:
    (query,) = _examples("sql_query")
    frame = pl.LazyFrame({"city": ["a", "a", "b"], "amount": [600.0, 500.0, 3.0]})
    assert pl.SQLContext(input_1=frame).execute(query).collect().rows() == [("a", 1100.0)]


@pytest.mark.parametrize("place", ["python_script", "notebook"])
def test_the_kernel_examples_use_calls_that_exist(place: str) -> None:
    for code in _examples(place):
        assert code_check.check_kernel_code(code, ["orders"]).state == "not_checked"
    named = re.findall(r"flowfile_ctx\.(\w+)\(", (_PROMPTS / f"code_help_{place}.md").read_text())
    assert named and set(named) <= code_check.kernel_calls()


def test_the_flow_notebook_examples_build(flow: FlowGraph) -> None:
    columns = {"orders": ["city", "status", "amount"], "sales": ["day", "shop", "amount"]}
    for number, code in enumerate(_examples("flow_notebook"), start=20):
        frame = next(name for name in columns if f"{name}." in code)
        kinds = {"amount": "Float64", "day": "Date"}
        _table(flow, number, {c: (kinds.get(c, "String"), []) for c in columns[frame]}, f"{frame}_{number}")
        found = _check_cell(flow, code.replace(f"{frame}.", f"{frame}_{number}."))
        assert found.state == "ok", (code, found)


def test_every_editor_has_a_prompt() -> None:
    for place in ("polars_code", "sql_query", "python_script", "flow_notebook", "notebook"):
        assert "## The editor" in code_help.system_prompt(place)
    assert "ff.read_csv" in code_help.system_prompt("flow_notebook")
    assert "print(...)" in code_help.system_prompt("flow_notebook", True)
    assert "Simple build" not in code_help.system_prompt("flow_notebook")


# --- the checks ----------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "code",
    [
        'output_df = pl.read_csv("/etc/passwd")',
        'input_df.sink_csv("/tmp/x.csv")\noutput_df = input_df',
        "output_df = input_df.collect()",
        'output_df = input_df.with_columns(pl.col("a").map_elements(lambda x: x))',
        'output_df = input_df.sql("select 1")',
        'output_df = pl.sql("select 1")',
        "while True:\n    pass",
        'output_df = pl.LazyFrame.deserialize("x")',
        "output_df = input_df.pipe(print)",
        "f = pl.scan_parquet\noutput_df = f('x')",
        "p = pl\noutput_df = p.scan_parquet('x')",
        'match input_df:\n    case pl.LazyFrame(sink_csv=w):\n        w("/tmp/x.csv")\noutput_df = input_df',
        "match input_df:\n    case pl.LazyFrame(sql=s):\n        output_df = s(\"select * from read_csv('/x')\")",
        "l = [1]\nfor x in l:\n    l.append(1)\noutput_df = input_df",
        "output_df = input_df.select([pl.lit(x) for x in range(10000000)])",
        "output_df = pl.LazyFrame({'a': [10 ** 99999999]})",
        "x = [0] * 10 ** 10\noutput_df = input_df",
        "x = 'a' * 1000000 * 1000000\noutput_df = input_df",
        "x = '%1000000000d' % 1\noutput_df = input_df",
        "x = f'{1:1000000000}'\noutput_df = input_df",
        "output_df = pl.DataFrame({'a': [1]}).join(pl.DataFrame({'b': [1]}), how='cross').lazy()",
        "a = input_df.select(pl.len())\noutput_df = pl.concat([a] * 50).join(a, on='len')",
        "a = pl.concat([input_df, input_df])\noutput_df = a.join(a, on='x')",
        "output_df = input_df.select(pl.int_range(0, 1000000).repeat_by(1000000))",
        "output_df = input_df.select(pl.arange(0, pl.lit(1000000) * 1000000, eager=False))",
        "output_df = input_df.select(pl.date_ranges(1, 2))",
        "def f(a):\n    return f(a)",
        "def f(a):\n    def g(b):\n        return b\n    return g(a)",
        "@staticmethod\ndef f(a):\n    return a",
        "col = pl.scan_csv\noutput_df = col('x')",
        "output_df = [pl.concat][0]([input_df])",
        "output_df = '{0.__class__}'.format(input_df)",
        "e = pl.col('a')\n" + "e = e + e\n" * 40 + "output_df = input_df.select(e)",
        "output_df = input_df.select(**{'a': pl.col('b')})",
        "output_df = (x := input_df)",
        "with input_df as x:\n    output_df = x",
        "try:\n    output_df = input_df\nexcept Exception:\n    pass",
        "output_df = pl.select(1).lazy()",
        "output_df = pl.selectors.sys",
        'output_df = input_df.select(pl.LazyFrame({"a": [1]}).columns * 1000000 * 1000000)',
        'w = pl.LazyFrame({"a": [1]}).width + 9\nx = w ** 1000000\noutput_df = input_df.with_columns(pl.lit(x))',
        'a = "xxxxxxxxxxxxxxxxxxxx"\nb = a.replace("x", a)\noutput_df = input_df.with_columns(pl.lit(b))',
        'a = input_df.clear(1000000)\noutput_df = a.join(a, on="x", nulls_equal=True)',
        'output_df = input_df.select(pl.col("a").meta.output_name() * 1000000)',
        'input_df = "xxxxxxxxxx"\noutput_df = input_df.replace("x", input_df)',
        'def f(df, n="xxxx"):\n    return df.select(pl.lit(n * 1000000 * 1000))',
        "def f(*dfs):\n    return dfs[0].select(pl.lit(len(dfs * 1000000)))",
        "output_df = input_df.describe().lazy()",
        'output_df = input_df.select(pl.lit("x").sample(n=1000000, with_replacement=True))',
        'output_df = input_df.select(pl.lit("x").new_from_index(0, 1000000))',
        'output_df = input_df.select(pl.lit(pl.escape_regex("xxxx") * 1000000))',
        "output_df = input_df.select(pl.lit(input_df.width * 1000000 * 1000000))",
    ],
)
def test_code_that_reaches_outside_is_never_run(code: str) -> None:
    assert not code_check.is_plain_polars(code)


@pytest.mark.parametrize(
    "code",
    [
        'output_df = input_df.with_columns(pl.col("a").dt.truncate("1mo").alias("m"), x=pl.col("b") ** 2)',
        'output_df = input_df.select(cs.numeric().round(2), pl.col("s").str.replace_all(".", "", literal=True))',
        'output_df = pl.concat([input_df_1, input_df_2], how="diagonal_relaxed")',
        'output_df = input_df.group_by("a").agg(pl.len().alias("n"), pl.col("b").sort_by("c").first())',
        'output_df = input_df.with_columns(pl.when(pl.col("a") > 1).then(pl.lit("x")).otherwise(pl.lit("y")).alias("z"))',
        "cols = ['a', 'b']\noutput_df = input_df.with_columns([pl.col(c).fill_null(0).alias(f'{c}_x') for c in cols])",
        "price = pl.col('p')\nqty = pl.col('q')\noutput_df = input_df.select((price * qty * 2).alias('t'))",
        "output_df = input_df.select(pl.col('d').dt.offset_by('1mo'), pl.lit(datetime.date(2026, 1, 1)))",
        'output_df = input_df.with_columns(pl.col("a").cast(pl.Float64).rolling_mean(3).over("b", order_by="c"))',
        "df = input_df.filter(pl.col('a') > 1)\ndf = df.with_columns((pl.col('a') > 2).alias('big'))\noutput_df = df",
        "def f(df):\n    df = df.filter(pl.col('a') > 1)\n    return df.select((pl.col('a') + 1).alias('b'))",
        'output_df = input_df_1.join(input_df_2, on="k", how="left")',
    ],
)
def test_ordinary_polars_is_plain(code: str) -> None:
    assert code_check.is_plain_polars(code)


_USES_X = "\noutput_df = input_df.with_columns(pl.lit(x))"


@pytest.mark.parametrize(
    "code",
    [
        pytest.param('a = pl.LazyFrame({"k": [1, 1]})\noutput_df = a.join(a, on="k")', id="own-frame-joined-to-itself"),
        pytest.param('output_df = input_df.join(pl.LazyFrame({"k": [1, 1]}), on="k")', id="own-frame-joined-to-input"),
        pytest.param(
            'a = pl.LazyFrame({"k": [1, 1]})\nb = a.join(a, on="k")\noutput_df = b.join(b, on="k")',
            id="own-frame-joined-twice",
        ),
        pytest.param(
            'output_df = pl.LazyFrame({"k": [1]}).join(pl.LazyFrame({"k": [1]}), on="k")', id="two-own-frames-joined"
        ),
        pytest.param('x = "x" * 1000' + _USES_X, id="text-times-number"),
        pytest.param('n = 1000\nx = "x" * n' + _USES_X, id="text-times-name"),
        pytest.param('n = 1000\nx = n * "x"' + _USES_X, id="name-times-text"),
        pytest.param('output_df = input_df.with_columns(pl.lit("x" * 1000))', id="text-times-inside-a-call"),
        pytest.param('cols = ["a"] * 1000\noutput_df = input_df.select(cols)', id="list-times-number"),
        pytest.param('x = "x"\nx *= 1000' + _USES_X, id="text-times-in-place"),
        pytest.param(
            'cols = ["a", "b"]\noutput_df = input_df.select([[pl.col(c) for c in cols] for d in cols])',
            id="comprehension-in-a-comprehension",
        ),
        pytest.param(
            'cols = ["a", "b"]\noutput_df = input_df.select([pl.col(c + d) for c in cols for d in cols])',
            id="comprehension-with-two-loops",
        ),
        pytest.param(
            'cols = ["a", "b"]\noutput_df = input_df.select([pl.col(c) for c in [d for d in cols]])',
            id="comprehension-over-a-comprehension",
        ),
        pytest.param(
            'cols = ["a", "b"]\nmore = [c for c in cols]\noutput_df = input_df.select([pl.col(c) for c in more])',
            id="comprehension-over-a-named-comprehension",
        ),
        pytest.param(
            'cols = ["a", "b"]\noutput_df = input_df.select(pl.concat_str(pl.col(c) for c in [d for d in cols]))',
            id="generator-over-a-comprehension",
        ),
        pytest.param('output_df = input_df.select([pl.col("a") for c in range(3)])', id="comprehension-over-a-range"),
        pytest.param(
            'cols = ["a", "b"]\noutput_df = input_df.with_columns(**{c: pl.col(c) for c in cols})',
            id="dict-comprehension",
        ),
        pytest.param(
            'cols = ["a", "b"]\noutput_df = input_df.select({pl.col(c) for c in cols})', id="set-comprehension"
        ),
        pytest.param('x = "abc".join(["a", "b"])' + _USES_X, id="method-of-a-text"),
        pytest.param('sep = ","\nx = sep.join(["a", "b"])' + _USES_X, id="method-of-a-named-text"),
        pytest.param('x = "{}".format("a")' + _USES_X, id="format-of-a-text"),
        pytest.param('x = f"{input_df}".join(["a"])' + _USES_X, id="method-of-an-f-string"),
        pytest.param('x = str(1).join(["a", "b"])' + _USES_X, id="method-of-a-str-call"),
        pytest.param('cols = ["a", "b"]\nx = cols[0].upper()' + _USES_X, id="method-of-a-list-item"),
        pytest.param('cols = ["a", "b"]\nn = cols.count("a")\noutput_df = input_df.head(n)', id="method-of-a-list"),
        pytest.param('n = ("a", "b").count("a")\noutput_df = input_df.head(n)', id="method-of-a-tuple"),
    ],
)
def test_rows_or_a_value_made_outside_the_inputs_are_never_run(code: str) -> None:
    assert not code_check.is_plain_polars(code)


@pytest.mark.parametrize("pattern", ["(a+)+$", "^(a|aa)+$", "(.*a){12}", "(a{1000}){1000}"])
def test_a_pattern_costs_the_check_no_more_than_its_text(pattern: str) -> None:
    """Polars matches without backtracking and refuses a pattern too large to build, so the check may run any."""
    assert code_check.is_plain_polars(f'output_df = input_df.select(pl.col("a").str.replace_all("{pattern}", ""))')
    hard = pl.LazyFrame({"a": ["a" * 5000 + "!"]})
    try:
        hard.select(pl.col("a").str.replace_all(pattern, "")).collect()
    except pl.exceptions.ComputeError as refused:
        assert "size limit" in str(refused)


def _check_step(flow: FlowGraph, code: str, node_id: int = 3) -> code_check.Check:
    node = flow.get_node(node_id)
    asked = code_help.Asked(place=node.node_type, action="write", prompt="", code="")
    return code_help.step_context(asked, flow=flow, node=node, user_id=1).check(code)


def test_a_polars_step_is_checked_over_its_input_columns(flow: FlowGraph) -> None:
    good = _check_step(flow, _GOOD)
    assert good.state == "ok"
    assert good.columns == (("city", "String"), ("ordered", "String"), ("amount", "Float64"), ("region", "String"))
    missing = _check_step(flow, 'def f(a, b):\n    return a.select("town")')
    assert missing.state == "problem" and "town" in missing.problem
    wrong_type = _check_step(flow, 'def f(a, b):\n    return a.with_columns(pl.col("ordered").dt.year())')
    assert wrong_type.state == "problem"
    one_input = _check_step(flow, "def f(a):\n    return a")
    assert one_input.state == "problem" and "2 inputs" in one_input.problem
    broken = _check_step(flow, "def f(a, b):\n    return (a")
    assert broken.state == "problem" and broken.line == 2
    assert _check_step(flow, "import os\noutput_df = input_df_1").state == "problem"
    pandas = _check_step(flow, 'def f(a, b):\n    return a.groupby("city")')
    assert pandas.problem == "Polars has no `.groupby`; it has `.group_by`." and pandas.line == 2
    pivot = _check_step(flow, 'def f(a, b):\n    return a.pivot(on="city", index="ordered", values="amount")')
    assert pivot.state == "problem" and "on_columns" in pivot.problem
    assert _check_step(flow, "def f(a, b):\n    return a.collect()").state == "not_checked"


@pytest.mark.parametrize(
    "code",
    [
        "output_df = input_df_1.select(pl.col.amount)",
        "output_df = input_df_1.select(pl.col('amount').cast(pl.Datetime('us', datetime.timezone.utc.tzname(None))))",
        "output_df = input_df_1.select(cs.numeric().as_expr())",
        "s = input_df_1.collect_schema()\noutput_df = input_df_1.select([n for n, t in s.items() if t.is_numeric()])",
        "x = range(3).stop\noutput_df = input_df_1.head(x)",
        "start = time.perf_counter()\noutput_df = input_df_1",
    ],
)
def test_code_that_is_only_unusual_is_no_problem(flow: FlowGraph, code: str) -> None:
    found = _check_step(flow, code)
    assert found.state != "problem", found


def test_a_check_writes_no_file(flow: FlowGraph, tmp_path: Path) -> None:
    out = tmp_path / "x.csv"
    code = f"def f(a, b):\n    match a:\n        case pl.LazyFrame(sink_csv=w):\n            w({str(out)!r})\n    return a"
    assert _check_step(flow, code).state == "not_checked"
    cell = f"x = orders.polars_code({code.replace('def f(a, b)', 'def f(a)')!r})"
    assert _check_cell(flow, cell).state == "not_checked"
    assert _check_cell(flow, f"p = orders.polars_code\nx = p({code!r})").state != "ok"
    assert not out.exists()


def test_a_sql_step_is_checked(flow: FlowGraph) -> None:
    assert _check_step(flow, "SELECT city, SUM(amount) AS t FROM input_1 GROUP BY city", 4).columns == (
        ("city", "String"),
        ("t", "Float64"),
    )
    assert _check_step(flow, "SELECT town FROM input_1", 4).state == "problem"


def test_kernel_code_is_checked_by_name() -> None:
    assert code_check.check_kernel_code('flowfile_ctx.read_table("x")').problem == "`flowfile_ctx.read_table` does not exist."
    wrong = code_check.check_kernel_code('df = flowfile_ctx.read_input("sales")', ["orders"])
    assert wrong.state == "problem" and '"orders"' in wrong.problem
    assert code_check.check_kernel_code("x = (", None).line == 1


def _cells(flow: FlowGraph) -> list[tuple[str, str]]:
    return [(cell.cell_id, cell.code) for cell in render(flow).cells]


def _check_cell(flow: FlowGraph, code: str, *, kernel: bool = False) -> code_check.Check:
    return code_check.check_cell(
        code,
        before="",
        cells=[*_cells(flow), ("new", "")],
        cell_id="new",
        flow=flow,
        user_id=1,
        rendering=render(flow),
        kernel=kernel,
    )


def test_a_new_cell_is_read_not_run_and_its_steps_are_predicted(flow: FlowGraph) -> None:
    good = _check_cell(flow, 'per_city = orders.group_by(["city"]).agg(ff.col("amount").sum().alias("total"))')
    assert good.state == "ok" and good.columns == (("city", "String"), ("total", "Float64"))
    missing = _check_cell(flow, 'x = orders.filter(ff.col("town") == "a")')
    assert missing.state == "problem" and "town" in missing.problem
    unknown = _check_cell(flow, "a = 1\nx = nothing.head(2)")
    assert unknown.state == "problem" and unknown.line == 2
    step = _check_cell(flow, "x = orders.polars_code(\"output_df = input_df.select(pl.col('nope'))\")")
    assert step.state == "problem" and "nope" in step.problem


@pytest.mark.parametrize(
    "code",
    [
        'orders.write_csv("/tmp/out.csv")',
        'x = ff.read_database("db", table_name="t")',
        "x = orders.collect()",
        "for i in range(3):\n    pass",
        "import os",
    ],
)
def test_a_cell_may_not_write_reach_a_connection_or_run(flow: FlowGraph, code: str) -> None:
    found = _check_cell(flow, code)
    assert found.state == "problem"
    assert "Simple build" not in found.problem


def test_a_write_beside_a_line_that_stays_is_still_seen(flow: FlowGraph) -> None:
    line = "a = orders.head(2)"
    cells = [*_cells(flow), ("new", line)]
    found = code_check.check_cell(
        f'{line}; orders.write_csv("/tmp/x.csv")',
        before=line, cells=cells, cell_id="new", flow=flow, user_id=1, rendering=render(flow),
    )  # fmt: skip
    assert found.state == "problem" and "writes data" in found.problem


def test_the_polars_code_of_a_cell_can_be_changed(flow: FlowGraph) -> None:
    cell_id, code = next((known, code) for known, code in _cells(flow) if "polars_code" in code)
    changed = code.replace("output_df = input_df_1", "output_df = input_df_1.select('city')")
    assert changed != code
    found = code_check.check_cell(
        changed, before=code, cells=_cells(flow), cell_id=cell_id, flow=flow, user_id=1, rendering=render(flow)
    )
    assert found.state == "ok" and found.columns == (("city", "String"),), found


def test_a_def_in_a_cell_is_checked_too(flow: FlowGraph) -> None:
    body = "def top(df):\n    return df.select({})\n\n\nx = orders.polars_code(top)"
    assert _check_cell(flow, body.format("pl.col('city')")).columns == (("city", "String"),)
    assert _check_cell(flow, body.format("pl.col('town')")).state == "problem"


def test_a_column_changed_above_is_followed_through_the_cells_between(flow: FlowGraph) -> None:
    a, b = 'a = orders.rename({"city": "town"})', "b = a.head(2)"
    cells = [*_cells(flow), ("a", a), ("b", b), ("c", "")]

    def check(code: str) -> code_check.Check:
        return code_check.check_cell(
            code, before="", cells=cells, cell_id="c", flow=flow, user_id=1, rendering=render(flow)
        )

    assert check('c = b.select(["town"])').state == "ok"
    assert check('c = b.select(["city"])').state != "ok"


def test_ff_concat_and_a_frame_read_twice_are_no_problem(flow: FlowGraph) -> None:
    both = _check_cell(flow, 'both = ff.concat([orders, regions], how="diagonal")')
    assert both.state != "problem", both
    pairs = 'pairs = ff.sql("SELECT a.city FROM input_1 a JOIN input_2 b ON a.city = b.city", orders, orders)'
    assert _check_cell(flow, pairs).state == "not_checked"


def test_the_call_of_a_rendered_polars_cell_can_be_changed(flow: FlowGraph) -> None:
    cell = "def _polars_code_6(df: pl.LazyFrame):\n    return df.head(2)\n\n\nx = orders.polars_code(_polars_code_6)"
    cells = [*_cells(flow), ("p", cell)]
    renamed = cell.replace("x = orders", "top = orders")
    found = code_check.check_cell(
        renamed, before=cell, cells=cells, cell_id="p", flow=flow, user_id=1, rendering=render(flow)
    )
    assert found.state == "ok" and len(found.columns) == 3, found


@pytest.mark.parametrize("code", ['orders.write_csv("/tmp/x.csv")', 'x = ff.read_database("db", table_name="t")'])
def test_a_kernel_changes_nothing_about_writing_and_connections(flow: FlowGraph, code: str) -> None:
    assert _check_cell(flow, code, kernel=True).state == "problem"


def test_the_line_is_the_one_the_name_is_on(flow: FlowGraph) -> None:
    code = 'output_df = input_df_1.groupby(\n    "city",\n).agg(pl.len())'
    assert _check_step(flow, code).line == 1


def test_a_cell_sees_only_the_frames_above_it(ask, flow: FlowGraph) -> None:
    rendered = _cells(flow)
    cells = [{"id": known, "code": code} for known, code in [rendered[0], ("new", ""), *rendered[1:]]]
    body = {"place": "flow_notebook", "flow_id": _FLOW_ID, "cells": cells, "cell_id": "new", "prompt": "x"}
    _, model = ask(body, _reply("a = 1"))
    assert "## The cells below" in model.sent and "- `orders`" not in model.sent


def test_a_cell_on_a_kernel_may_hold_other_python(flow: FlowGraph) -> None:
    assert _check_cell(flow, "for i in range(3):\n    print(i)", kernel=True).state == "not_checked"


def test_a_changed_cell_that_breaks_one_below_is_told(flow: FlowGraph) -> None:
    cells = [*_cells(flow), ("a", "top = orders.head(5)"), ("b", 'cities = top.select(["city"])')]
    check = lambda code: code_check.check_cell(  # noqa: E731
        code, before="top = orders.head(5)", cells=cells, cell_id="a", flow=flow, user_id=1, rendering=render(flow)
    )
    assert check("top = orders.head(9)").state == "ok"
    renamed = check("first = orders.head(5)")
    assert renamed.state == "problem" and "no longer works with this" in renamed.problem and "cities = top" in renamed.problem


# --- what the model sees -------------------------------------------------------------------------------------------


def test_hidden_values_come_back_exactly() -> None:
    code = (
        "# keep the big ones for Jansen\n"
        'big = df.filter((pl.col("city") == "Utrecht") & (pl.col("amount") > 1500.5))\n'
        'out = big.group_by("city").agg(pl.col("amount").sum()).join(other, on="city", how="left")'
    )
    hidden = data_rule.HiddenLiterals({"city", "amount"})
    shown = hidden.hide(code)
    assert "Jansen" not in shown and "Utrecht" not in shown and "1500" not in shown
    assert 'group_by("city")' in shown and 'how="left"' in shown
    assert hidden.restore(shown) == code
    assert not data_rule.left_hidden(hidden.restore(shown))
    assert data_rule.left_hidden(hidden.restore('x = "<value 99>"'))
    assert hidden.hide_in('no column "Utrecht"') == 'no column "<value 2>"'


def test_words_of_the_library_are_not_values() -> None:
    code = 'x = df.group_by_dynamic("d", every="1mo").agg({"a": "sum"}).with_columns(pl.col("d").dt.strftime("%Y-%m"))'
    shown = data_rule.HiddenLiterals({"d", "a"}).hide(code)
    assert shown == code
    assert "secret" not in data_rule.HiddenLiterals().hide('x = f("secret", 5)')


@pytest.mark.parametrize(
    ("code", "dialect", "secrets"),
    [
        ("SELECT a FROM t WHERE period = '2024-Q4' AND closed = 1 AND strategy = 'Acme'", "sql", ("2024", "Acme", "= 1")),
        ("SELECT a FROM t WHERE x = 'm' AND y > 1e6 AND z < .5 AND k = 'error' /* Ann */ AND q = 7", "sql",
         ("'m'", "1e6", ".5", "error", "Ann", "7")),
        ('x = df.filter((pl.col("sex") == "m") | (pl.col("k") > 100_000) | (pl.col("k") > 2.5e-3))', "python",
         ('"m"', "100", "2.5", "e-3")),
        ('x = df.filter(pl.col("k").is_in(["5d", "first", 0x1F4]))', "python", ("5d", "first", "1F4")),
        ('period = "2024"\nx = df.with_columns(pl.lit("last"), y="Jane", z=1.)', "python", ("2024", "last", "Jane", "1.")),
        ('x = """a long\nsecret"""; y = r"\\d+x"; z = f"{a} Jane"', "python", ("secret", "d+x", "Jane")),
        ("x = 'cut off Jane", "python", ("Jane",)),
    ],
)  # fmt: skip
def test_no_value_is_left_in_code_and_all_come_back(code: str, dialect: str, secrets: tuple[str, ...]) -> None:
    hidden = data_rule.HiddenLiterals({"sex", "k"})
    shown = hidden.hide(code, dialect)
    bare = re.sub(r"<value \d+>", "", shown)
    assert not [secret for secret in secrets if secret in bare], shown
    assert hidden.restore(shown) == code


@pytest.mark.parametrize(
    ("code", "dialect"),
    [
        ('note = "Jane owes 4500 \\\nand lives in Zwolle"\nx = df', "python"),
        ('note = "Jane owes 4500 \\\r\nand lives in Zwolle"\r\nx = df', "python"),
        ("x = df.filter(pl.col('city') == 'Jane of Zwolle\\", "python"),
        ('d = {"Jane": 1}\nnote = f"{d["Jane"]} for {d["Zwolle"]}"', "python"),
        ('x = f\'{a!r} "Jane"\' + rb"Zwolle" + u"Jane"', "python"),
        ("SELECT $$Jane$$ AS who, $t$Zwolle$t$ /* a /* b */ for Jane */ FROM input_1", "sql"),
    ],
)
def test_unusual_quotes_hide_too(code: str, dialect: str) -> None:
    hidden = data_rule.HiddenLiterals()
    shown = hidden.hide(code, dialect)
    assert "Jane" not in shown and "Zwolle" not in shown, shown
    assert hidden.restore(shown) == code


@pytest.mark.parametrize("kept", [{"value"}, {"1"}, {"value", "kept", "back", "2"}])
def test_a_kept_name_that_reads_like_a_mark_leaves_the_marks_whole(kept: set[str]) -> None:
    hidden = data_rule.HiddenLiterals({"city"}, kept)
    code = 'out = df.filter(pl.col("city") == "Zwolle").select("city", "value", x=1)'
    assert hidden.restore(hidden.hide(code)) == code


def test_code_inside_a_text_is_shown_without_its_values() -> None:
    code = """a = ff.sql("SELECT city FROM input_1 WHERE city = 'Jane' LIMIT 7", orders)
b = orders.polars_code("output_df = input_df.filter(pl.col('city') == 'Jane').head(7)")"""
    hidden = data_rule.HiddenLiterals()
    shown = hidden.hide(code)
    assert "SELECT city FROM input_1 WHERE city = " in shown and "input_df.filter(pl.col('city') ==" in shown
    assert "Jane" not in shown and "7" not in re.sub(r"<value \d+>", "", shown)
    compile(shown, "shown", "exec")
    assert hidden.restore(shown) == code


@pytest.mark.parametrize("name", ["Jane Doe of 12 Example Street, 8011 AB Zwolle, account 12", "Jane  Doe"])
def test_a_repair_message_quotes_no_value(ask, flow: FlowGraph, name: str) -> None:
    line = f'big = orders.filter((ff.col("city") == "{name}") and (ff.col("amount") > 1500))'
    cells = [{"id": known, "code": code} for known, code in [*_cells(flow), ("new", line)]]
    body = {"place": "flow_notebook", "flow_id": _FLOW_ID, "cells": cells, "cell_id": "new", "code": line}

    shown = data_rule.HiddenLiterals({"city", "ordered", "amount", "region"}).hide(line)
    _, model = ask({**body, "prompt": "sort it", "send_values": False}, _reply(shown + ".sort('amount')"))
    assert len(model.calls) == 2
    assert "Jane" not in model.sent and "1500" not in model.sent, model.calls[1][-1].content


def test_a_kept_back_name_is_never_shown_and_comes_back() -> None:
    hidden = data_rule.HiddenLiterals({"card", "city"}, {"card"})
    code = 'x = df.select(pl.col("card"), pl.col("city"), pl.col.card, card=1)  # card'
    shown = hidden.hide(code)
    assert "card" not in shown and 'pl.col("city")' in shown
    assert hidden.restore(shown) == code
    query = "SELECT card, city FROM input_1"
    hidden = data_rule.HiddenLiterals((), {"card"})
    assert hidden.hide(query, "sql") == "SELECT <kept back 1>, city FROM input_1"
    assert hidden.restore("SELECT <kept back 1> FROM input_1") == "SELECT card FROM input_1"
    assert data_rule.left_hidden("SELECT <kept back 9>")


def test_sql_values_are_hidden_too() -> None:
    hidden = data_rule.HiddenLiterals()
    query = "SELECT \"city\" FROM input_1 WHERE city = 'Delft' AND amount > 12 -- for Ann"
    shown = hidden.hide(query, "sql")
    assert "Delft" not in shown and "12" not in shown and "Ann" not in shown and '"city"' in shown
    assert hidden.restore(shown) == query


def test_a_reply_is_read_with_its_sentences_around_the_code() -> None:
    assert code_help.read_reply("One.\n\n```python\nx = 1\n```\n\nTwo.") == ("One.\n\n\nTwo.".replace("\n\n\n", "\n\n"), "x = 1")
    assert code_help.read_reply("No column holds that.") == ("No column holds that.", None)
    assert code_help.read_reply("Cut.\n```python\nx = (1")[1] == "x = (1"
    assert code_help.read_reply("Does it.\n```python\nx = 1\n``")[1] == "x = 1"


def test_a_column_name_that_is_not_plain_goes_in_quotes() -> None:
    frame = code_help.Frame("input_df", [("amount ", "Float64"), ("city", "String")])
    asked = code_help.Asked(place="polars_code", action="write", prompt="x", code="", frames=[frame])
    said = code_help.user_message(asked, None)
    assert '  - "amount " (Float64)' in said and "  - city (String)" in said
    assert 'Column names in "double quotes" are exact' in said


def test_code_that_does_not_parse_is_masked_like_code_that_is_hidden() -> None:
    masked = data_rule.mask_code('x = df.filter((pl.col("a") > 100_000) & (pl.col("b") < 1e6)\ny = "Jane', "python")
    assert "100" not in masked and "1e6" not in masked and "Jane" not in masked
    masked = data_rule.mask_code("SELECT a FROM t WHERE b = $$Jane$$ AND c = 'cut Jane", "sql")
    assert "Jane" not in masked


# --- the route -----------------------------------------------------------------------------------------------------


def test_written_code_comes_with_what_it_gives(ask) -> None:
    answer, model = ask(_polars("add the region", code="output_df = input_df_1"), _reply(_GOOD, "Adds the region."))
    assert answer["code"] == _GOOD and answer["explanation"] == "Adds the region."
    assert answer["checked"] == "ok" and answer["columns"][-1] == {"name": "region", "data_type": "String"}
    assert answer["record_id"] and answer["sent"]["level"] == "values"
    assert "`input_df_1`" in model.sent and "amount (Float64)" in model.sent and len(model.calls) == 1


def test_code_that_does_not_work_goes_back_once(ask) -> None:
    bad = 'def f(a, b):\n    return a.select("town")'
    answer, model = ask(_polars(), _reply(bad), _reply(_GOOD))
    assert answer["code"] == _GOOD and answer["checked"] == "ok"
    assert "town" in model.calls[1][-1].content
    answer, model = ask(_polars(), _reply(bad))
    assert len(model.calls) == 2
    assert answer["code"] == bad and answer["checked"] == "problem" and "town" in answer["problem"]


def test_an_answer_that_leaves_the_code_out_is_asked_about_once(ask) -> None:
    answer, model = ask(_polars(), "Adds the region.", _reply(_GOOD, "Adds the region."))
    assert answer["code"] == _GOOD and len(model.calls) == 2


def test_a_model_that_sends_no_code_or_the_same_code_says_why(ask) -> None:
    answer, model = ask(_polars(), "There is no price column.")
    assert len(model.calls) == 2
    assert answer["code"] is None and answer["reason"] == "no_code"
    assert answer["explanation"] == "There is no price column."
    answer, _ = ask(_polars(code=_GOOD), _reply(f"{_GOOD}\n", "It does this already."))
    assert answer["code"] is None and answer["reason"] == "unchanged"


def test_fix_sends_the_error_and_explain_gives_no_code(ask) -> None:
    answer, model = ask(_polars("", action="fix", code="output_df = x", error="NameError: x"), _reply(_GOOD))
    assert answer["code"] == _GOOD and "NameError: x" in model.sent
    answer, _ = ask(_polars("", action="explain", code=_GOOD), "It joins `orders` with `regions`.")
    assert answer["code"] is None and answer["reason"] is None and "joins" in answer["explanation"]


def test_with_values_off_no_value_of_the_code_or_the_error_goes(ask) -> None:
    code = 'def f(a, b):\n    # only Jansen\n    return a.filter(pl.col("city") == "Zwolle")'
    body = _polars("take the first 7 rows", code=code, error='ColumnNotFoundError: "Zwolle"', send_values=False)
    back = 'def f(a, b):\n    # <value 1>\n    return a.filter(pl.col("city") == "<value 2>").head(7)'
    answer, model = ask({**body, "action": "fix"}, _reply(back))
    assert "Zwolle" not in model.sent and "Jansen" not in model.sent and "Utrecht" not in model.sent
    assert answer["code"] == f"{code}.head(7)" and answer["checked"] == "ok"
    assert answer["sent"]["level"] == "structure"


def test_a_flow_notebook_cell_sees_the_frames_above(ask, flow: FlowGraph) -> None:
    cells = [{"id": known, "code": code} for known, code in [*_cells(flow), ("new", "")]]
    body = {"place": "flow_notebook", "flow_id": _FLOW_ID, "cells": cells, "cell_id": "new", "prompt": "total per city"}
    code = 'per_city = orders.group_by(["city"]).agg(ff.col("amount").sum().alias("total"))'
    answer, model = ask(body, _reply(code))
    assert answer["code"] == code and answer["checked"] == "ok"
    assert [column["name"] for column in answer["columns"]] == ["city", "total"]
    assert "- `orders`" in model.sent and "amount (Float64)" in model.sent


def test_a_catalog_notebook_cell_sees_the_frames_of_the_kernel(ask) -> None:
    body = {
        "place": "notebook",
        "cells": [{"id": "a", "code": "sales = load()"}, {"id": "b", "code": ""}],
        "cell_id": "b",
        "frames": [{"name": "sales", "columns": [["day", "Date"], ["amount", "Float64"]]}, {"name": "raw"}],
        "prompt": "revenue per month",
    }
    answer, model = ask(body, _reply("flowfile_ctx.display(sales)"))
    assert answer["code"] == "flowfile_ctx.display(sales)" and answer["checked"] == "not_checked"
    assert "sales = load()" in model.sent and "day (Date)" in model.sent
    assert "`raw`: its columns are not known" in model.sent


@pytest.mark.parametrize(
    "body",
    [
        _polars(""),
        {**_polars(), "action": "explain"},
        {**_polars(), "node_id": 99},
        {**_polars(), "place": "sql_query"},
        {**_polars(), "flow_id": 1234567},
        {"place": "notebook", "prompt": "x", "cells": [], "cell_id": "a"},
    ],
)
def test_a_request_with_nothing_to_do_is_refused(ask, body: dict[str, Any]) -> None:
    ask(body, "x", status=422)


# --- what the first review found -----------------------------------------------------------------------------------


def test_a_kernel_with_many_or_wide_frames_is_still_answered(ask) -> None:
    wide = [[f"c{i}", "Int64"] for i in range(code_help_routes.MAX_FRAME_COLUMNS + 1)]
    frames = [{"name": f"f{i}", "columns": wide} for i in range(code_help_routes.MAX_FRAMES + 1)]
    body = {"place": "notebook", "cells": [{"id": "a", "code": ""}], "cell_id": "a", "frames": frames, "prompt": "x"}
    answer, _ = ask(body, _reply("flowfile_ctx.display(f0)"))
    assert answer["code"] == "flowfile_ctx.display(f0)"


def test_a_frame_of_the_kernel_shows_no_column_kept_from_ai(ask, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(data_rule, "all_local_kept_names", lambda _db: (frozenset({"salary"}), True))
    body = {
        "place": "notebook",
        "cells": [{"id": "a", "code": ""}],
        "cell_id": "a",
        "frames": [{"name": "people", "columns": [["salary", "Float64"], ["day", "Date"]]}],
        "prompt": "count per day",
    }
    answer, model = ask(body, _reply("flowfile_ctx.display(people)"))
    assert "salary" not in model.sent and "day (Date)" in model.sent
    assert answer["sent"]["level"] == "structure"


def test_an_input_from_another_output_is_not_read_as_the_first(flow: FlowGraph) -> None:
    from flowfile_core.ai.tools.predictor import _resolve_upstream_schemas

    regions = _resolve_upstream_schemas(flow, [2])[0][2]
    node, source = flow.get_node(3), flow.get_node(1)
    node._input_output_handles[1] = "output-1"

    def context() -> code_help.Asked:
        asked = code_help.Asked(place="polars_code", action="write", prompt="", code="")
        return code_help.step_context(asked, flow=flow, node=node, user_id=1)

    unknown = context()
    assert unknown.frames[0].known is False and unknown.check(_GOOD).state == "not_checked"
    source._named_schemas = {"output-1": regions}
    assert context().frames[0].columns == [("city", "String"), ("region", "String")]


def test_a_cell_on_a_kernel_may_hold_a_function_of_its_own(flow: FlowGraph) -> None:
    helper = "def show(df):\n    print(df)\n\n\nshow(orders)"
    assert _check_cell(flow, helper, kernel=True).state == "not_checked"
    writes = "def save(df):\n    df.write_csv('/tmp/x.csv')\n\n\nsave(orders)"
    assert _check_cell(flow, writes, kernel=True).state == "problem"
    step = "def top(df):\n    return df.select(pl.col('town'))\n\n\nx = orders.polars_code(top)"
    assert _check_cell(flow, step, kernel=True).state == "problem"


def test_a_flow_parameter_in_polars_code_is_filled_in_before_the_check(flow: FlowGraph) -> None:
    from flowfile_core.flowfile.param_types import FlowParameter

    code = "def f(a, b):\n    return a.head(${limit})"
    assert _check_step(flow, code).state == "problem"
    flow.flow_settings.parameters = [FlowParameter(name="limit", default_value="5", type="integer")]
    assert _check_step(flow, code).state == "ok"
    assert _check_step(flow, "def f(a, b):\n    return a.head(${limit}).select(pl.col('nope'))").state == "problem"


def test_an_answer_cut_off_in_its_code_is_not_offered() -> None:
    class Ended(ScriptedProvider):
        how: str | None = "length"

        async def chat(self, messages, **kwargs):  # type: ignore[no-untyped-def]
            reply = await super().chat(messages, **kwargs)
            return reply.model_copy(update={"finish_reason": self.how})

    def answered(text: str, how: str | None) -> code_help.Answer:
        asked = code_help.Asked(place="notebook", action="write", prompt="x", code="a = 1")
        model = Ended([text])
        model.how = how
        return asyncio.run(code_help.help_with_code(asked, provider=model, user_id=1))

    open_block = "Adds b.\n```python\na = 1\nb = 2\n"
    for how in ("length", None):
        cut = answered(open_block, how)
        assert cut.code is None and cut.reason == "cut_off"
    assert answered(open_block, "stop").code == "a = 1\nb = 2"
    assert answered(_reply("a = 1\nb = 2"), "length").code == "a = 1\nb = 2"


def test_a_mark_in_the_sentences_comes_back_however_it_is_written() -> None:
    hidden = data_rule.HiddenLiterals({"status"})
    hidden.hide('x = df.filter(pl.col("status") == "paid").head(10)')
    said = hidden.restore_in("Keeps rows where `status` is `<value 1>` and takes <value 2> rows.")
    assert said == 'Keeps rows where `status` is `"paid"` and takes 10 rows.'
    assert hidden.restore_in("About <value 9>.") == "About <value 9>."


def test_the_record_names_the_catalog_tables_the_model_was_offered(ask, monkeypatch: pytest.MonkeyPatch) -> None:
    from flowfile_core.ai.context import catalog

    table = {
        "id": 7, "name": "customers", "qualified_name": "main.crm.customers", "schema": "main.crm",
        "columns": [["id", "Int64"]], "more": 0, "description": None, "rows_sampled": 3, "samples": {"id": ["1"]},
    }  # fmt: skip
    monkeypatch.setattr(catalog, "agent_menu", lambda *_a, **_k: SimpleNamespace(tables=[table]))
    body = {"place": "notebook", "cells": [{"id": "a", "code": ""}], "cell_id": "a", "prompt": "customers per day"}
    answer, model = ask(body, _reply("flowfile_ctx.display(1)"))
    assert 'flowfile_ctx.read_catalog_table("customers", schema="main.crm")' in model.sent
    [listed] = [entry for entry in answer["sent"]["sources"] if entry.get("offered")]
    assert listed["name"] == "main.crm.customers" and listed["rows_sampled"] == 3 and listed["id"] == 7
