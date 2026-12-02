"""After a Performance run every result is a deferred plan with no rows kept, so no editor read may execute one.

The run-end checks the designer makes (settings validation, placement, artifacts), the formula editor's first row
and the data grid all answer from what the run left, schemas only. A first row of a deferred plan is that whole plan
run on the backend: on a result below joins, every build side at full width for one row of a preview.
"""

import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.flowfile.execution.backends.worker import WorkerBackend
from flowfile_core.flowfile.extensions import get_formula_chain_instant_result, get_instant_func_results
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.schemas import input_schema, schemas, transform_schema
from tests.flowfile.conftest import add_test_manual_input
from tests.flowfile.execution.graph_helpers import add_filter_on, add_promise, connect

FLOW_ID = 8731
COMPUTING_CALLS = ("submit", "sample", "count", "run_op")
JOINED_COLUMNS = ["id", "price", "supp", "cust", "id_right"]


def add_formula_on(graph: FlowGraph, node_id: int, source_id: int, output_handle: str = "output-0") -> None:
    """Formula ``node_id`` on ``source_id``'s ``output_handle``: ``double`` and ``triple`` of ``price``."""
    add_promise(graph, node_id, "formula")
    add_connection(
        graph, input_schema.NodeConnection.create_from_simple_input(source_id, node_id, output_handle=output_handle)
    )
    graph.add_formula(
        input_schema.NodeFormula(
            flow_id=graph.flow_id,
            node_id=node_id,
            depending_on_id=source_id,
            functions=[
                transform_schema.FunctionInput(
                    field=transform_schema.FieldInput(name=name, data_type="Auto"), function=f"[price] * {factor}"
                )
                for name, factor in (("double", 2), ("triple", 3))
            ],
        )
    )


@pytest.fixture
def performance_run(running_worker, protocol_on) -> FlowGraph:
    """Manual inputs 1 and 2 → join 3 → split filter 4 → formula 5 (its pass side) → group_by 6, and formula 7 on the
    filter's fail side: a Performance flow on the worker, open in the handler and run once."""
    if flow_file_handler.get_flow(FLOW_ID) is not None:
        flow_file_handler.delete_flow(FLOW_ID)
    graph = flow_file_handler.register_flow(
        schemas.FlowSettings(
            flow_id=FLOW_ID,
            name="performance_run_reads",
            path=".",
            execution_mode="Performance",
            execution_location="remote",
        ),
        user_id=1,
    )
    add_test_manual_input(graph, [{"id": i, "price": i * 1.5, "supp": f"s{i % 3}"} for i in range(1, 40)], 1)
    add_test_manual_input(graph, [{"id": i, "cust": f"s{i % 4}"} for i in range(1, 40)], 2)
    add_promise(graph, 3, "join")
    graph.add_join(
        input_schema.NodeJoin(
            flow_id=FLOW_ID,
            node_id=3,
            depending_on_ids=[1, 2],
            join_input=transform_schema.JoinInput(
                join_mapping=[transform_schema.JoinMap("id", "id")], left_select=[], right_select=[]
            ),
        )
    )
    connect(graph, 1, 3)
    connect(graph, 2, 3, input_type="right")
    add_filter_on(graph, 4, 3, "[supp] != [cust]", split_mode=True)
    add_formula_on(graph, 5, 4)
    add_promise(graph, 6, "group_by")
    connect(graph, 5, 6)
    graph.add_group_by(
        input_schema.NodeGroupBy(
            flow_id=FLOW_ID,
            node_id=6,
            depending_on_id=5,
            groupby_input=transform_schema.GroupByInput(
                agg_cols=[
                    transform_schema.AggColl("supp", "groupby"),
                    transform_schema.AggColl("double", "sum", "total"),
                ]
            ),
        )
    )
    add_formula_on(graph, 7, 4, output_handle="output-1")
    try:
        run_info = graph.run_graph()
        assert run_info.success, [step.error for step in run_info.node_step_result if not step.success]
        yield graph
    finally:
        flow_file_handler.delete_flow(FLOW_ID)


@pytest.fixture
def computed(monkeypatch) -> list[str]:
    """The name of every call from here on that has the worker compute: a submit, a sample, a count, an operation."""
    calls: list[str] = []

    def recording(name: str):
        original = getattr(WorkerBackend, name)

        def call(self, *args, **kwargs):
            calls.append(name)
            return original(self, *args, **kwargs)

        return call

    for name in COMPUTING_CALLS:
        monkeypatch.setattr(WorkerBackend, name, recording(name))
    return calls


@pytest.fixture
def client() -> TestClient:
    with TestClient(main.app) as c:
        token = c.post("/auth/token").json()["access_token"]
    authed = TestClient(main.app)
    authed.headers = {"Authorization": f"Bearer {token}"}
    return authed


def test_the_run_keeps_every_schema_and_no_rows(performance_run):
    for node in performance_run.nodes:
        assert node.results.result_ref.state == "deferred", node.node_id
        assert node.results.example_data_generator is None, node.node_id
        assert node.node_schema.result_schema, node.node_id


@pytest.mark.parametrize("route", ["/flow/settings_validation", "/flow/placement", "/flow/artifacts"])
def test_a_run_end_check_computes_nothing(performance_run, computed, client, route):
    response = client.get(route, params={"flow_id": FLOW_ID})

    assert response.status_code == 200, response.text
    assert computed == []


def test_settings_validation_still_reads_the_schemas_the_run_left(performance_run, computed, client):
    performance_run.get_node(6).setting_input.groupby_input.agg_cols[1].old_name = "gone"

    nodes = client.get("/flow/settings_validation", params={"flow_id": FLOW_ID}).json()["nodes"]

    assert [(node["node_id"], node["issues"][0]["missing_columns"]) for node in nodes] == [(6, ["gone"])]
    assert computed == []


@pytest.mark.parametrize("node_id", [5, 7], ids=["pass-side", "fail-side"])
def test_the_formula_editor_previews_no_row_of_a_deferred_input(performance_run, computed, node_id):
    formula = performance_run.get_node(node_id)

    single = get_instant_func_results(formula, "[price] * 2")
    chained = get_formula_chain_instant_result(formula, formula.setting_input.entries, 1)

    assert (single.success, chained.success) == (None, None), "no row to show: the expression only resolved"
    assert computed == []


def test_the_formula_editor_still_reports_a_missing_column(performance_run, computed):
    result = get_instant_func_results(performance_run.get_node(5), "[nope] * 2")

    assert result.success is False and "nope" in result.result
    assert computed == []


@pytest.mark.parametrize("handle", ["output-0", "output-1"])
def test_the_grid_reads_no_rows_of_a_split_left_deferred(performance_run, computed, client, handle):
    response = client.get("/node/data", params={"flow_id": FLOW_ID, "node_id": 4, "output_handle": handle})

    example = response.json()
    assert response.status_code == 200, response.text
    assert (example["has_example_data"], example["data"], example["columns"]) == (False, [], JOINED_COLUMNS)
    assert computed == []


def test_fetched_rows_feed_the_grid_and_the_formula_editor(performance_run, client):
    """Fetch data is the one way to rows after a Performance run: asked for, so the plan runs once for its sample."""
    performance_run.trigger_fetch_node(4)

    grids = [
        client.get("/node/data", params={"flow_id": FLOW_ID, "node_id": 4, "output_handle": handle}).json()
        for handle in ("output-0", "output-1")
    ]
    previews = [get_instant_func_results(performance_run.get_node(node_id), "[supp]") for node_id in (5, 7)]

    assert [grid["has_example_data"] for grid in grids] == [True, True]
    assert all(row["supp"] != row["cust"] for row in grids[0]["data"]) and grids[0]["data"]
    assert all(row["supp"] == row["cust"] for row in grids[1]["data"]) and grids[1]["data"]
    assert [preview.success for preview in previews] == [True, True]
