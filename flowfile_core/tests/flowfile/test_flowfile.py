
import os
import tempfile
from copy import deepcopy
from pathlib import Path
from time import sleep
from typing import Literal

import datetime
import polars as pl
import pytest

from flowfile_core.configs.flow_logger import FlowLogger
from flowfile_core.database.connection import get_db_context
from flowfile_core.flowfile.analytics.analytics_processor import AnalyticsProcessor
from flowfile_core.flowfile.database_connection_manager.db_connections import (
    get_local_database_connection,
    store_database_connection,
)
from flowfile_core.flowfile.execution.context import use_context
from flowfile_core.flowfile.flow_data_engine.flow_data_engine import FlowDataEngine
from flowfile_core.flowfile.flow_data_engine.flow_file_column.main import FlowfileColumn
from flowfile_core.flowfile.flow_graph import FlowGraph, RunInformation, add_connection
from flowfile_core.flowfile.handler import FlowfileHandler
from flowfile_core.flowfile.schema_callbacks import pre_calculate_pivot_schema
from flowfile_core.schemas import cloud_storage_schemas as cloud_ss
from flowfile_core.schemas import input_schema, schemas, transform_schema
from flowfile_core.types import DataType


def find_parent_directory(target_dir_name,):
    """Navigate up directories until finding the target directory"""
    current_path = Path(__file__)

    while current_path != current_path.parent:
        if current_path.name == target_dir_name:
            return current_path
        if current_path.name == target_dir_name:
            return current_path
        current_path = current_path.parent

    raise FileNotFoundError(f"Directory '{target_dir_name}' not found")

try:
    from tests.flowfile_core_test_utils import ensure_password_is_available, is_docker_available
    from tests.utils import (
        ensure_adls_cloud_storage_connection_is_available_and_get_connection,
        ensure_cloud_storage_connection_is_available_and_get_connection,
        ensure_gcs_cloud_storage_connection_is_available_and_get_connection,
    )
except ModuleNotFoundError:
    import os
    import sys
    sys.path.append(os.path.dirname(os.path.abspath("flowfile_core/tests/flowfile_core_test_utils.py")))
    sys.path.append(os.path.dirname(os.path.abspath("flowfile_core/tests/utils.py")))
    # noinspection PyUnresolvedReferences
    from flowfile_core_test_utils import ensure_password_is_available, is_docker_available

    from tests.utils import (
        ensure_adls_cloud_storage_connection_is_available_and_get_connection,
        ensure_cloud_storage_connection_is_available_and_get_connection,
        ensure_gcs_cloud_storage_connection_is_available_and_get_connection,
    )


@pytest.fixture
def flow_logger() -> FlowLogger:
    return FlowLogger(1)


@pytest.fixture
def raw_data() -> list[dict]:
    return [{'name': 'John', 'city': 'New York'},
            {'name': 'Jane', 'city': 'Los Angeles'},
            {'name': 'Edward', 'city': 'Chicago'},
            {'name': 'Courtney', 'city': 'Chicago'}]


def handle_run_info(run_info: RunInformation):
    if not run_info.success:
        errors = 'errors:'
        for node_step in run_info.node_step_result:
            if not node_step.success:
                errors += f'\n node_id:{node_step.node_id}, error: {node_step.error}'
        raise ValueError(f'Graph should run successfully:\n{errors}')


def create_flowfile_handler():
    handler = FlowfileHandler()
    assert handler._flows == {}, 'Flow should be empty'
    return handler


def create_graph(flow_id: int = 1, execution_mode: Literal['Development', 'Performance'] = 'Development',
                 execution_location: Literal['local', 'remote'] | None = 'remote') -> FlowGraph:
    handler = create_flowfile_handler()
    handler.register_flow(schemas.FlowSettings(flow_id=flow_id, name='new_flow', path='.', execution_mode=execution_mode,
                                               execution_location=execution_location))
    graph = handler.get_flow(flow_id)
    return graph


def add_manual_input(graph: FlowGraph, data, node_id: int = 1):
    node_promise = input_schema.NodePromise(flow_id=1, node_id=node_id, node_type='manual_input')
    graph.add_node_promise(node_promise)
    input_file = input_schema.NodeManualInput(flow_id=1, node_id=node_id, raw_data_format=input_schema.RawData.from_pylist(data))
    graph.add_manual_input(input_file)
    return graph


def add_node_promise_for_manual_input(graph: FlowGraph, node_type: str = 'manual_input', node_id: int = 1,
                                      flow_id: int = 1):
    node_promise = input_schema.NodePromise(flow_id=flow_id, node_id=node_id, node_type=node_type)
    graph.add_node_promise(node_promise)
    return graph


def add_node_promise_on_type(graph: FlowGraph, node_type: str, node_id: int, flow_id: int = 1):
    node_promise = input_schema.NodePromise(flow_id=flow_id, node_id=node_id, node_type=node_type)
    graph.add_node_promise(node_promise)


def get_group_by_flow(execution_location: Literal['local', 'remote'] = 'remote'):
    graph = create_graph(execution_location=execution_location)
    # breakpoint()
    input_data = (FlowDataEngine.create_random(100).apply_flowfile_formula('random_int(0, 4)', 'groups')
                  .select_columns(['groups', 'Country', 'sales_data']))
    add_manual_input(graph, data=input_data.to_pylist())
    add_node_promise_on_type(graph, 'group_by', 2)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)
    group_by_input = transform_schema.GroupByInput([transform_schema.AggColl('groups', 'groupby'),
                                                    transform_schema.AggColl('sales_data', 'sum', 'sales_data_output')])
    # breakpoint()
    node_group_by = input_schema.NodeGroupBy(flow_id=1, node_id=2, groupby_input=group_by_input)
    graph.add_group_by(node_group_by)
    return graph

@pytest.fixture
def complex_graph():
    group_by_flow = get_group_by_flow()


def test_save_flow(complex_graph):
    ...


def test_create_flowfile_handler():
    handler = FlowfileHandler()
    assert handler._flows == {}, 'Flow should be empty'


def test_import_flow(execution_location):
    handler = create_flowfile_handler()
    flow_path = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/read_csv.flowfile"
    flow_id = handler.import_flow(flow_path)
    flow = handler.get_flow(flow_id)
    flow.flow_settings.execution_location = execution_location
    run_results = flow.run_graph()
    handle_run_info(run_results)


def test_create_graph():
    handler = create_flowfile_handler()
    handler.register_flow(schemas.FlowSettings(flow_id=1, name='new_flow', path='.'))
    graph = handler.get_flow(1)
    assert graph.flow_id == 1, 'Flow ID should be 1'
    assert graph.__name__ == 'new_flow', 'Flow name should be new_flow'


def test_create_graph_without_settings_is_standalone_and_local():
    graph = FlowGraph()
    assert graph.flow_id > 0
    assert graph.flow_settings.flow_id == graph.flow_id
    assert graph.flow_settings.name == f"Flow_{graph.flow_id}"
    assert graph.flow_settings.path == ""
    assert graph.flow_settings.track_history is False
    assert graph.execution_location == "local"
    assert FlowGraph().flow_id != graph.flow_id


def test_standalone_graph_adopts_the_file_stem_on_its_first_save(tmp_path):
    from flowfile_core.flowfile.manage.io_flowfile import open_flow

    graph = FlowGraph()
    assert graph.__name__ == graph.flow_settings.name == f"Flow_{graph.flow_id}"
    target = tmp_path / "my_pipeline.yaml"

    graph.save_flow(str(target))

    assert graph.__name__ == graph.flow_settings.name == "my_pipeline"
    assert graph.flow_settings.save_location == str(target.absolute())
    reopened = open_flow(target)
    assert reopened.__name__ == reopened.flow_settings.name == "my_pipeline"


def test_add_node_promise_for_manual_input():
    graph = create_graph()
    node_promise = input_schema.NodePromise(flow_id=1, node_id=1, node_type='manual_input')
    graph.add_node_promise(node_promise)
    assert len(graph.nodes) == 1, 'There should be 1 node in the graph'


def test_add_two_input_nodes(execution_location):
    graph = create_graph(execution_location=execution_location)
    add_manual_input(graph, data=[{'name': 'John', 'city': 'New York'}], node_id=1)
    add_manual_input(graph, data=[{'name': 'Jane', 'city': 'Los Angeles'}], node_id=2)
    run_info = graph.run_graph()
    handle_run_info(run_info)


def test_add_manual_input(raw_data):
    graph = create_graph()
    graph = add_node_promise_for_manual_input(graph)
    input_file = input_schema.NodeManualInput(flow_id=1, node_id=1,
                                              raw_data_format=input_schema.RawData.from_pylist(raw_data))
    graph.add_manual_input(input_file)
    assert len(graph.nodes) == 1, 'There should be 1 node in the graph'
    assert not graph.get_node(1).has_input, 'Node should not have input'


def test_update_manual_input(raw_data, execution_location):
    graph = create_graph(execution_location=execution_location)
    graph = add_node_promise_for_manual_input(graph)
    input_file = input_schema.NodeManualInput(flow_id=1, node_id=1,
                                              raw_data_format=input_schema.RawData.from_pylist(raw_data))
    graph.add_manual_input(input_file)
    assert graph.get_node(1).get_resulting_data().columns == ["name", "city"]
    new_data = (graph.get_node(1).get_resulting_data().apply_flowfile_formula(func='100', col_name='new').to_raw_data())
    existing_setting_inputs = graph.get_node(1).setting_input
    new_settings = deepcopy(existing_setting_inputs)
    new_settings.raw_data_format = new_data
    graph.add_manual_input(new_settings)
    assert graph.get_node(1).get_resulting_data().columns == ["name", "city", "new"]


def test_get_schema(raw_data):
    graph = create_graph()
    graph = add_manual_input(graph, data=raw_data)
    schema = graph.get_node(1).get_predicted_schema()
    node = graph.get_node(1)
    columns = [s.column_name for s in node.schema]
    assert len(schema) == 2, 'There should be 2 columns in the schema'
    assert ['name', 'city'] == columns, 'Columns should be name and city'


def test_run_graph(raw_data, execution_location):
    graph = create_graph(execution_location=execution_location)
    graph = add_manual_input(graph, data=raw_data)
    graph.run_graph()
    node = graph.get_node(1)
    assert node.node_stats.has_run_with_current_setup, 'Node should have run'
    assert node.results.resulting_data.collect().to_dicts() == node.setting_input.raw_data_format.to_pylist(), 'Data should be the same'


def test_execute_manual_node_externally(flow_logger: FlowLogger, raw_data):
    graph = create_graph()
    graph = add_manual_input(graph, data=raw_data)
    node = graph.get_node(1)
    with use_context(graph.execution_context):
        node.execute_node(node_logger=flow_logger.get_node_logger(1))
    assert node.get_resulting_data().collect().to_dicts() == node.setting_input.raw_data_format.to_pylist(), 'Data should be the same'


def test_add_unique(raw_data):
    graph = create_graph()
    graph = add_manual_input(graph, data=raw_data)
    node_promise = input_schema.NodePromise(flow_id=1, node_id=2, node_type='unique')
    graph.add_node_promise(node_promise)
    input_file = input_schema.NodeUnique(flow_id=1, node_id=2,
                                         unique_input=transform_schema.UniqueInput(columns=['city'])
                                         )
    graph.add_unique(input_file)
    assert len(graph.nodes) == 2, 'There should be 2 nodes in the graph'


def test_connect_node(raw_data):
    graph = create_graph()
    graph = add_manual_input(graph, data=raw_data)
    node_promise = input_schema.NodePromise(flow_id=1, node_id=2, node_type='unique')
    graph.add_node_promise(node_promise)
    input_file = input_schema.NodeUnique(flow_id=1, node_id=2,
                                         unique_input=transform_schema.UniqueInput(columns=['city'])
                                         )
    graph.add_unique(input_file)
    node_connection = input_schema.NodeConnection.create_from_simple_input(from_id=1, to_id=2)
    add_connection(graph, node_connection)
    assert graph.node_connections == [(1, 2)], 'Node connections should be [(1, 2)]'
    assert graph.get_node(1).leads_to_nodes[0] == graph.get_node(2), 'Node 1 should lead to node 2'
    assert graph.get_node(2).node_inputs.main_inputs[0] == graph.get_node(1), 'Node 2 should have node 1 as input'


def test_running_dynamic_rename_prefix(raw_data, execution_location):
    graph = create_graph(execution_location=execution_location)
    graph = add_manual_input(graph, data=raw_data)
    add_node_promise_on_type(graph, 'dynamic_rename', 2)
    settings = input_schema.NodeDynamicRename(
        flow_id=1,
        node_id=2,
        dynamic_rename_input=transform_schema.DynamicRenameInput(
            rename_mode='prefix',
            prefix='src_',
        ),
    )
    graph.add_dynamic_rename(settings)
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(from_id=1, to_id=2))
    run_info = graph.run_graph()
    handle_run_info(run_info)
    df = graph.get_node(2).results.resulting_data.collect()
    assert df.columns == ['src_name', 'src_city']


def test_running_dynamic_rename_formula(raw_data, execution_location):
    graph = create_graph(execution_location=execution_location)
    graph = add_manual_input(graph, data=raw_data)
    add_node_promise_on_type(graph, 'dynamic_rename', 2)
    settings = input_schema.NodeDynamicRename(
        flow_id=1,
        node_id=2,
        dynamic_rename_input=transform_schema.DynamicRenameInput(
            rename_mode='formula',
            formula='uppercase([column_name])',
        ),
    )
    graph.add_dynamic_rename(settings)
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(from_id=1, to_id=2))
    run_info = graph.run_graph()
    handle_run_info(run_info)
    df = graph.get_node(2).results.resulting_data.collect()
    assert df.columns == ['NAME', 'CITY']


def test_running_unique(raw_data, execution_location):
    graph = create_graph(execution_location=execution_location)
    graph = add_manual_input(graph, data=raw_data)
    node_promise = input_schema.NodePromise(flow_id=1, node_id=2, node_type='unique')
    graph.add_node_promise(node_promise)
    input_file = input_schema.NodeUnique(flow_id=1, node_id=2,
                                         unique_input=transform_schema.UniqueInput(columns=['city'])
                                         )
    graph.add_unique(input_file)
    node_connection = input_schema.NodeConnection.create_from_simple_input(from_id=1, to_id=2)
    add_connection(graph, node_connection)
    graph.run_graph()
    node = graph.get_node(2)
    assert node.node_stats.has_run_with_current_setup, 'Node should have run'
    df = node.results.resulting_data.collect()
    assert len(df) == 3, 'There should be 3 rows in the data'
    assert (set(df.select('city').to_series(0).to_list()) ==
            {'New York', 'Los Angeles', 'Chicago'}), 'Cities should be unique'


def test_opening_parquet_file(flow_logger: FlowLogger):
    graph = create_graph()
    add_node_promise_on_type(graph, 'read', 1, 1)
    path = str(find_parent_directory("Flowfile") / 'flowfile_core/tests/support_files/data/table.parquet')
    received_table = input_schema.ReceivedTable(file_type='parquet', name='table.parquet',
                                                path=path)
    node_read = input_schema.NodeRead(flow_id=1, node_id=1, cache_data=False, received_file=received_table)
    graph.add_read(node_read)
    self = graph.get_node(1)
    with use_context(graph.execution_context):
        self.execute_node(node_logger=flow_logger.get_node_logger(1))


@pytest.mark.parametrize("file_type,ext", [("ipc", "arrow"), ("ndjson", "ndjson"), ("avro", "avro"), ("ipc_stream", "arrows")])
def test_read_new_file_formats(file_type, ext, execution_location):
    """Round-trip read of the newly supported file connectors. IPC/NDJSON read
    lazily in-process (like parquet); avro offloads its eager read to the worker
    in remote mode."""
    import polars as pl
    with tempfile.TemporaryDirectory() as tmp_dir:
        path = os.path.join(tmp_dir, f"data.{ext}")
        getattr(pl.DataFrame({"id": [1, 2, 3], "name": ["a", "b", "c"]}), f"write_{file_type}")(path)

        graph = create_graph(execution_location=execution_location)
        add_node_promise_on_type(graph, 'read', 1, 1)
        received_table = input_schema.ReceivedTable(file_type=file_type, name=f"data.{ext}", path=path)
        node_read = input_schema.NodeRead(flow_id=1, node_id=1, cache_data=False, received_file=received_table)
        graph.add_read(node_read)
        run_info = graph.run_graph()
        handle_run_info(run_info)
        assert graph.get_node(1).get_resulting_data().count() == 3


@pytest.mark.parametrize("file_type,ext", [("csv", "csv.gz"), ("ndjson", "ndjson.gz")])
def test_read_gzipped_text_formats(file_type, ext, execution_location):
    """Polars decompresses gzip inside scan_csv/scan_ndjson, so a .gz file reads through the
    same lazy path as its plain counterpart with no settings change."""
    import gzip
    import polars as pl
    with tempfile.TemporaryDirectory() as tmp_dir:
        path = os.path.join(tmp_dir, f"data.{ext}")
        with gzip.open(path, "wb") as fh:
            getattr(pl.DataFrame({"id": [1, 2, 3], "name": ["a", "b", "c"]}), f"write_{file_type}")(fh)

        graph = create_graph(execution_location=execution_location)
        add_node_promise_on_type(graph, 'read', 1, 1)
        received_table = input_schema.ReceivedTable(file_type=file_type, name=f"data.{ext}", path=path)
        node_read = input_schema.NodeRead(flow_id=1, node_id=1, cache_data=False, received_file=received_table)
        graph.add_read(node_read)
        run_info = graph.run_graph()
        handle_run_info(run_info)
        result = graph.get_node(1).get_resulting_data()
        assert result.count() == 3
        assert result.columns == ["id", "name"]


@pytest.mark.parametrize("gzipped", [False, True], ids=["plain", "gzip"])
def test_read_csv_non_utf8_encoding(gzipped, execution_location):
    """A latin1 CSV must come back decoded, gzipped or not. Polars only gunzips on its utf8 path
    and used to hand the compressed bytes to the latin1 decoder, yielding a silent garbage frame;
    core's own non-utf8 path was a deprecated batched read that failed outright."""
    import gzip
    with tempfile.TemporaryDirectory() as tmp_dir:
        path = os.path.join(tmp_dir, "data.csv.gz" if gzipped else "data.csv")
        body = "id,name\n1,café\n2,naïve\n3,plain\n".encode("latin1")
        with (gzip.open(path, "wb") if gzipped else open(path, "wb")) as fh:
            fh.write(body)

        graph = create_graph(execution_location=execution_location)
        add_node_promise_on_type(graph, 'read', 1, 1)
        received_table = input_schema.ReceivedTable(
            file_type="csv", name=os.path.basename(path), path=path,
            table_settings=input_schema.InputCsvTable(encoding="latin1"),
        )
        node_read = input_schema.NodeRead(flow_id=1, node_id=1, cache_data=False, received_file=received_table)
        graph.add_read(node_read)
        run_info = graph.run_graph()
        handle_run_info(run_info)
        result = graph.get_node(1).get_resulting_data().collect()
        assert result.columns == ["id", "name"]
        assert result["name"].to_list() == ["café", "naïve", "plain"]


@pytest.mark.parametrize("file_type,ext", [("avro", "avro"), ("ipc_stream", "arrows")])
def test_eager_formats_predict_schema_before_run(file_type, ext):
    """avro and the IPC stream format cannot be scanned, so the read node probes the schema with a
    zero-row eager read (like the excel header probe) instead of leaving downstream nodes blind
    until the flow has run."""
    import polars as pl
    with tempfile.TemporaryDirectory() as tmp_dir:
        path = os.path.join(tmp_dir, f"data.{ext}")
        getattr(pl.DataFrame({"id": [1, 2, 3], "name": ["a", "b", "c"]}), f"write_{file_type}")(path)

        graph = create_graph()
        add_node_promise_on_type(graph, 'read', 1, 1)
        received_table = input_schema.ReceivedTable(file_type=file_type, name=f"data.{ext}", path=path)
        graph.add_read(input_schema.NodeRead(flow_id=1, node_id=1, cache_data=False, received_file=received_table))

        node = graph.get_node(1)
        assert not node.node_stats.has_run_with_current_setup
        assert [c.column_name for c in node.schema] == ["id", "name"]
        assert [c.data_type for c in node.schema] == ["Int64", "String"]


YXDB_NAMES = ["Amélie", "Bram", None, "Chiara Østergaard-Vandenberg"]


def _yxdb_read_graph(engine: str, execution_location: str = "remote"):
    path = find_parent_directory("Flowfile") / f"flowfile_core/tests/support_files/data/yxdb/synthetic_{engine}.yxdb"
    graph = create_graph(execution_location=execution_location)
    add_node_promise_on_type(graph, 'read', 1, 1)
    received_table = input_schema.ReceivedTable(file_type="yxdb", name=path.name, path=str(path))
    graph.add_read(input_schema.NodeRead(flow_id=1, node_id=1, cache_data=False, received_file=received_table))
    return graph


@pytest.mark.parametrize("engine", ["classic", "amp"])
def test_read_yxdb_from_either_engine(engine, execution_location):
    """An Alteryx .yxdb reads the same from the classic layout and from the AMP engine's."""
    graph = _yxdb_read_graph(engine, execution_location)
    run_info = graph.run_graph()
    handle_run_info(run_info)
    result = graph.get_node(1).get_resulting_data().collect()
    assert result["name"].to_list() == YXDB_NAMES
    assert result.schema["visits"] == pl.UInt8
    assert result.schema["amount"] == pl.Decimal(38, 2)


@pytest.mark.parametrize("engine", ["classic", "amp"])
def test_yxdb_schema_comes_from_the_header_before_run(engine):
    """The field list sits in the file's header, so the node knows its columns without a record read."""
    import flowfile_yxdb
    from unittest import mock

    with mock.patch.object(flowfile_yxdb, "read_yxdb", side_effect=AssertionError("a record was read")):
        node = _yxdb_read_graph(engine).get_node(1)
        assert not node.node_stats.has_run_with_current_setup
        assert [c.column_name for c in node.schema] == [
            "id", "name", "city", "visits", "level", "total", "ratio", "score", "active", "joined", "seen", "amount",
            "payload",
        ]  # fmt: skip
        assert [c.data_type for c in node.schema][:4] == ["Int32", "String", "String", "UInt8"]


YXDB_FIELD_LIST_END = {"classic": 1688, "amp": 673}


@pytest.mark.parametrize("engine", ["classic", "amp"])
def test_yxdb_schema_is_read_from_a_file_cut_off_after_its_field_list(engine, tmp_path):
    """A file that ends where its field list ends still gives its columns, and reading its records raises."""
    import flowfile_yxdb

    from flowfile_core.flowfile.flow_data_engine.create.funcs import probe_yxdb_schema

    source = find_parent_directory("Flowfile") / f"flowfile_core/tests/support_files/data/yxdb/synthetic_{engine}.yxdb"
    cut = tmp_path / f"cut_{engine}.yxdb"
    cut.write_bytes(source.read_bytes()[: YXDB_FIELD_LIST_END[engine]])
    received_table = input_schema.ReceivedTable(file_type="yxdb", name=cut.name, path=str(cut))

    assert probe_yxdb_schema(received_table) == flowfile_yxdb.polars_schema(source)
    with pytest.raises(flowfile_yxdb.DecodeError):
        flowfile_yxdb.read_yxdb(cut)


def _write_late_type_conflict_csv(path: str, n_rows: int = 2500, conflict_at: int = 1500) -> None:
    """CSV whose `val` column parses as integer for the first `conflict_at` rows and then hits a
    non-numeric token — a type conflict only visible past the default 1000-row inference window."""
    with open(path, "w") as fh:
        fh.write("id,val\n")
        for i in range(n_rows):
            token = "not_a_number" if i == conflict_at else str(i)
            fh.write(f"{i},{token}\n")


def test_csv_infer_schema_escalation():
    """A late-row type conflict that fails at infer_schema_length=1000 auto-escalates
    (1000 -> 10000) so the read succeeds, widening the column to String. The configured
    value is left untouched (escalation is transient)."""
    import polars as pl
    with tempfile.TemporaryDirectory() as tmp_dir:
        path = os.path.join(tmp_dir, "late_conflict.csv")
        _write_late_type_conflict_csv(path)

        graph = create_graph(execution_location='remote')
        add_node_promise_on_type(graph, 'read', 1, 1)
        received_table = input_schema.ReceivedTable(
            file_type='csv', name='late_conflict.csv', path=path,
            table_settings=input_schema.InputCsvTable(infer_schema_length=1000),
        )
        node_read = input_schema.NodeRead(flow_id=1, node_id=1, cache_data=False, received_file=received_table)
        graph.add_read(node_read)

        run_info = graph.run_graph()
        handle_run_info(run_info)

        node = graph.get_node(1)
        df = node.get_resulting_data().collect()
        assert len(df) == 2500
        assert df.schema['val'] == pl.String, 'Escalation should widen the column instead of failing'
        assert node.setting_input.received_file.table_settings.infer_schema_length == 1000, \
            'Escalation must be transient — the saved setting stays as configured'


def test_csv_no_type_inference():
    """infer_schema=False reads every column as text, regardless of content."""
    import polars as pl
    with tempfile.TemporaryDirectory() as tmp_dir:
        path = os.path.join(tmp_dir, "typed.csv")
        with open(path, "w") as fh:
            fh.write("id,amount\n")
            for i in range(50):
                fh.write(f"{i},{i * 10}\n")

        graph = create_graph(execution_location='local')
        add_node_promise_on_type(graph, 'read', 1, 1)
        received_table = input_schema.ReceivedTable(
            file_type='csv', name='typed.csv', path=path,
            table_settings=input_schema.InputCsvTable(infer_schema=False),
        )
        node_read = input_schema.NodeRead(flow_id=1, node_id=1, cache_data=False, received_file=received_table)
        graph.add_read(node_read)

        run_info = graph.run_graph()
        handle_run_info(run_info)

        schema = graph.get_node(1).get_resulting_data().collect().schema
        assert schema['id'] == pl.String
        assert schema['amount'] == pl.String


def test_infer_schema_error_detection_and_ladder():
    """The store-level escalation building blocks: only widen on a genuine type-parse error,
    and climb configured -> 10000 -> 100000."""
    from flowfile_core.flowfile.flow_node.flow_node import FlowNode
    assert FlowNode._is_type_inference_error("could not parse `null` as dtype `datetime[μs]`")
    assert FlowNode._is_type_inference_error("SchemaError: something")
    assert not FlowNode._is_type_inference_error("No such file or directory")
    assert not FlowNode._is_type_inference_error(None)
    assert FlowNode._next_infer_rung(1000) == 10000
    assert FlowNode._next_infer_rung(10000) == 100000
    assert FlowNode._next_infer_rung(50000) == 100000
    assert FlowNode._next_infer_rung(100000) is None


def test_json_read_node_is_not_infer_escalation_eligible():
    """create_from_path has no 'json' handler, so a json read (InputJsonTable subclasses
    InputCsvTable) must be ineligible for escalation — otherwise _escalated_read_frame would
    raise 'Cannot create from json' instead of surfacing the ladder-exhausted guidance."""
    graph = create_graph(execution_location='remote')
    add_node_promise_on_type(graph, 'read', 1, 1)
    received_table = input_schema.ReceivedTable(
        file_type='json', name='x.json', path='x.json',
        table_settings=input_schema.InputJsonTable(infer_schema_length=1000),
    )
    graph.add_read(input_schema.NodeRead(flow_id=1, node_id=1, cache_data=False, received_file=received_table))
    assert graph.get_node(1)._eligible_infer_length() is None

    graph2 = create_graph(execution_location='remote')
    add_node_promise_on_type(graph2, 'read', 1, 1)
    csv_table = input_schema.ReceivedTable(
        file_type='csv', name='x.csv', path='x.csv',
        table_settings=input_schema.InputCsvTable(infer_schema_length=1000),
    )
    graph2.add_read(input_schema.NodeRead(flow_id=1, node_id=1, cache_data=False, received_file=csv_table))
    assert graph2.get_node(1)._eligible_infer_length() == 1000


# Remote-only: Performance vs Development timing differential is only meaningful
# when work is offloaded to the worker. In local mode both paths run in-process.
def test_running_performance_mode():
    graph = create_graph(execution_location='remote')  # Ensure remote execution
    from flowfile_core.configs.settings import FLOWFILE_COMPUTE_PROTOCOL, OFFLOAD_TO_WORKER
    add_node_promise_on_type(graph, 'read', 1, 1)
    from flowfile_core.configs.flow_logger import main_logger
    received_table = input_schema.ReceivedTable(
        file_type='parquet', name='table.parquet',
        path=str(find_parent_directory("Flowfile")/'flowfile_core/tests/support_files/data/table.parquet'))
    node_read = input_schema.NodeRead(flow_id=1, node_id=1, cache_data=False, received_file=received_table)
    graph.add_read(node_read)
    main_logger.warning(str(graph))
    main_logger.warning(OFFLOAD_TO_WORKER)
    add_node_promise_on_type(graph, 'record_count', 2)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)
    node_number_of_records = input_schema.NodeRecordCount(flow_id=1, node_id=2)
    graph.add_record_count(node_number_of_records)
    graph.flow_settings.execution_mode = 'Performance'
    fast = graph.run_graph()
    graph.reset()
    graph.flow_settings.execution_mode = 'Development'
    slow = graph.run_graph()

    # With the protocol on both modes answer node 2 from one warm pooled child, so their order is noise.
    if not FLOWFILE_COMPUTE_PROTOCOL:
        assert slow.node_step_result[1].run_time_ms > fast.node_step_result[1].run_time_ms, 'Performance mode should be faster'
    # Units check: run_time_ms must match the second-based timestamps on the same
    # result, so a regression to storing seconds fails regardless of how fast the run is.
    result = slow.node_step_result[1]
    expected_ms = int((result.end_timestamp - result.start_timestamp) * 1000)
    assert abs(result.run_time_ms - expected_ms) <= 1, 'run_time_ms should be milliseconds derived from the timestamps'


def test_remote_run_skips_count_roundtrip(monkeypatch):
    """A remote node gets its row count from the store ride-along, not a second
    ``calculate_number_of_records`` worker round-trip."""
    from flowfile_core.flowfile.execution.backends import worker as worker_module

    real_fetcher = worker_module.ExternalDfFetcher
    constructed_ops = []

    class RecordingFetcher(real_fetcher):
        def __init__(self, *args, **kwargs):
            constructed_ops.append(kwargs.get('operation_type', 'store'))
            super().__init__(*args, **kwargs)

    monkeypatch.setattr(worker_module, 'ExternalDfFetcher', RecordingFetcher)

    graph = create_graph(execution_location='remote')
    add_manual_input(graph, data=[{'g': 'a', 'v': 1}, {'g': 'a', 'v': 2}, {'g': 'b', 'v': 3}])
    add_node_promise_on_type(graph, 'group_by', 2)  # wide transform: the worker stores it
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))
    group_by_input = transform_schema.GroupByInput(
        [transform_schema.AggColl('g', 'groupby'),
         transform_schema.AggColl('v', 'sum', 'v_sum')]
    )
    graph.add_group_by(input_schema.NodeGroupBy(flow_id=1, node_id=2, groupby_input=group_by_input))

    run_info = graph.run_graph()
    handle_run_info(run_info)

    assert 'calculate_number_of_records' not in constructed_ops, constructed_ops
    node = graph.get_node(2)
    assert node.results.resulting_data.number_of_records == 2, 'row count must ride along, not fall back to -1'


def test_adding_graph_solver(execution_location):
    graph = create_graph(execution_location=execution_location)
    input_data = [{'from': 'a', 'to': 'b'}, {'from': 'b', 'to': 'c'}, {'from': 'g', 'to': 'd'}]
    add_manual_input(graph, data=input_data)
    add_node_promise_on_type(graph, 'graph_solver', 2)
    node_connection = input_schema.NodeConnection.create_from_simple_input(from_id=1, to_id=2)
    add_connection(graph, node_connection)
    graph_solver_input = transform_schema.GraphSolverInput(col_from='from', col_to='to', output_column_name='g')
    graph.add_graph_solver(input_schema.NodeGraphSolver(flow_id=1, node_id=2, graph_solver_input=graph_solver_input))
    graph.run_graph()
    output_data = graph.get_node(2).get_resulting_data()
    input_data = graph.get_node(1).get_resulting_data()
    expected_data = input_data.add_new_values([1, 1, 2], 'g')
    output_data.assert_equal(expected_data)


def test_add_formula_no_type(execution_location):
    graph = create_graph(execution_location=execution_location)
    input_data = [{'name': 'eduward'},
                  {'name': 'edward'},
                  {'name': 'courtney'}]
    add_manual_input(graph, data=input_data)
    add_node_promise_on_type(graph, "formula", 2)
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))
    formula_input = input_schema.NodeFormula(
        flow_id=graph.flow_id,
        node_id=2,
        function=transform_schema.FunctionInput(field=transform_schema.FieldInput(name="output_field"),
                                                function="'name = ' + [name]")
    )
    valid, result = graph.add_formula(formula_input)
    assert valid
    assert result == ""
    assert graph.get_node(2).setting_input.function.field.data_type == "Auto"
    graph.run_graph()
    resulting_data = graph.get_node(2).get_resulting_data()
    expected_data = FlowDataEngine({
                'name': ['eduward', 'edward', 'courtney'],
                'output_field': ['name = eduward', 'name = edward', 'name = courtney']
             })
    resulting_data.assert_equal(expected_data)


def test_add_formula_with_type(execution_location):
    graph = create_graph(execution_location=execution_location)
    input_data = [{'val': 2},
                  {'val': 4},
                  {'val': 1}]
    add_manual_input(graph, data=input_data)
    add_node_promise_on_type(graph, "formula", 2)
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))
    formula_input = input_schema.NodeFormula(
        flow_id=graph.flow_id,
        node_id=2,
        function=transform_schema.FunctionInput(field=transform_schema.FieldInput(name="output_field", data_type=
                                                                                  str(DataType.Float64)),
                                                function="1 + [val]")
    )
    valid, result = graph.add_formula(formula_input)
    assert valid
    assert result == ""
    assert graph.get_node(2).setting_input.function.field.data_type == DataType.Float64
    graph.run_graph()
    resulting_data = graph.get_node(2).get_resulting_data()
    resulting_data.to_dict()
    expected_data = FlowDataEngine({'val': [2, 4, 1], 'output_field': [3.0, 5.0, 2.0]})
    resulting_data.assert_equal(expected_data)


def test_add_fuzzy_match(execution_location):
    graph = create_graph(execution_location=execution_location)
    input_data = [{'name': 'eduward'},
                  {'name': 'edward'},
                  {'name': 'courtney'}]
    add_manual_input(graph, data=input_data)
    add_node_promise_on_type(graph, 'fuzzy_match', 2)
    left_connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    right_connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    right_connection.input_connection.connection_class = 'input-1'
    add_connection(graph, left_connection)
    add_connection(graph, right_connection)
    data = {'flow_id': 1, 'node_id': 2, 'cache_results': False, 'join_input':
        {'join_mapping': [{'left_col': 'name', 'right_col': 'name', 'threshold_score': 75, 'fuzzy_type': 'levenshtein',
                           'valid': True}],
         'left_select': {'renames': [{'old_name': 'name', 'new_name': 'name', 'join_key': True, }]},
         'right_select': {'renames': [{'old_name': 'name', 'new_name': 'name', 'join_key': True, }]},
         'how': 'inner'}, 'auto_keep_all': True, 'auto_keep_right': True, 'auto_keep_left': True}
    graph.add_fuzzy_match(input_schema.NodeFuzzyMatch(**data))
    run_info = graph.run_graph()
    handle_run_info(run_info)
    output_data = graph.get_node(2).get_resulting_data()
    output_data.to_dict()
    expected_data = FlowDataEngine({
        'name': ['edward', 'eduward', 'courtney', 'edward', 'eduward'],
        'name_right': ['edward', 'edward', 'courtney', 'eduward', 'eduward'],
        'name_vs_name_right_levenshtein': [1.0, 0.8571428571428572, 1.0, 0.8571428571428572, 1.0]}
    )
    output_data.assert_equal(expected_data)


def test_add_fuzzy_match_lcoal():
    graph = create_graph()
    graph.flow_settings.execution_location = "local"
    input_data = [{'name': 'eduward'},
                  {'name': 'edward'},
                  {'name': 'courtney'}]
    add_manual_input(graph, data=input_data)
    add_node_promise_on_type(graph, 'fuzzy_match', 2)
    left_connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    right_connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    right_connection.input_connection.connection_class = 'input-1'
    add_connection(graph, left_connection)
    add_connection(graph, right_connection)
    data = {'flow_id': 1, 'node_id': 2, 'cache_results': False, 'join_input':
        {'join_mapping': [{'left_col': 'name', 'right_col': 'name', 'threshold_score': 75, 'fuzzy_type': 'levenshtein',
                           'valid': True}],
         'left_select': {'renames': [{'old_name': 'name', 'new_name': 'name', 'join_key': True, }]},
         'right_select': {'renames': [{'old_name': 'name', 'new_name': 'name', 'join_key': True, }]},
         'how': 'inner'}, 'auto_keep_all': True, 'auto_keep_right': True, 'auto_keep_left': True}
    graph.add_fuzzy_match(input_schema.NodeFuzzyMatch(**data))
    run_info = graph.run_graph()
    handle_run_info(run_info)
    output_data = graph.get_node(2).get_resulting_data()
    expected_data = FlowDataEngine({
        'name': ['edward', 'eduward', 'courtney', 'edward', 'eduward'],
        'name_right': ['edward', 'edward', 'courtney', 'eduward', 'eduward'],
        'name_vs_name_right_levenshtein': [1.0, 0.8571428571428572, 1.0, 0.8571428571428572, 1.0]}
    )
    output_data.assert_equal(expected_data)


def test_add_record_count(execution_location):
    graph = create_graph(execution_location=execution_location)
    input_data = [{'name': 'eduward'},
                  {'name': 'edward'},
                  {'name': 'courtney'}]
    add_manual_input(graph, data=input_data)
    add_node_promise_on_type(graph, 'record_count', 2)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)
    node_number_of_records = input_schema.NodeRecordCount(flow_id=1, node_id=2)
    graph.add_record_count(node_number_of_records)
    run_info = graph.run_graph()
    handle_run_info(run_info)
    expected_data = FlowDataEngine(raw_data=[3], schema=['number_of_records'])
    d = graph.get_node(2).get_resulting_data()
    d.assert_equal(expected_data)


def test_add_read_excel():
    settings = {
        'flow_id': 1,
        'node_id': 1,
        'cache_results': True,
        'pos_x': 234.37272727272727,
        'pos_y': 271.5272727272727,
        'is_setup': True,
        'description': '',
        'received_file': {
            'id': None,
            'name': 'fake_data.xlsx',
            'path': 'flowfile_core/tests/support_files/data/fake_data.xlsx',
            'directory': None,
            'analysis_file_available': False,
            'status': None,
            'file_type': 'excel',
            'fields': [],
            'table_settings': {
                'file_type': 'excel',
                'sheet_name': 'Sheet1',
                'start_row': 0,
                'start_column': 0,
                'end_row': 0,
                'end_column': 0,
                'has_headers': True,
                'type_inference': False
            }
        }
    }
    graph = create_graph()
    add_node_promise_on_type(graph, node_type='read', node_id=1)
    graph.add_read(input_file=input_schema.NodeRead(**settings))

def get_dependency_example(execution_location: Literal['local', 'remote'] = 'remote'):
    graph = create_graph(execution_location=execution_location)
    graph = add_manual_input(graph, data=[{'name': 'John', 'city': 'New York'},
            {'name': 'Jane', 'city': 'Los Angeles'},
            {'name': 'Edward', 'city': 'Chicago'},
            {'name': 'Courtney', 'city': 'Chicago'}]
)
    node_promise = input_schema.NodePromise(flow_id=1, node_id=2, node_type='unique')
    graph.add_node_promise(node_promise)

    node_connection = input_schema.NodeConnection.create_from_simple_input(from_id=1, to_id=2)
    add_connection(graph, node_connection)
    input_file = input_schema.NodeUnique(flow_id=1, node_id=2,
                                         unique_input=transform_schema.UniqueInput(columns=['city'])
                                         )
    graph.add_unique(input_file)
    return graph


def ensure_excel_is_read_from_arrow_object():
    settings = {'flow_id': 1, 'node_id': 1, 'cache_results': True, 'pos_x': 234.37272727272727,
                'pos_y': 271.5272727272727, 'is_setup': True, 'description': '',
                'received_file': {'id': None, 'name': 'fake_data.xlsx',
                                  'path': 'flowfile_core/tests/support_files/data/fake_data.xlsx',
                                  'directory': None, 'analysis_file_available': False, 'status': None,
                                  'file_type': 'excel', 'fields': [], 'reference': '', 'starting_from_line': 0,
                                  'delimiter': ',', 'has_headers': True, 'encoding': 'utf-8', 'parquet_ref': None,
                                  'row_delimiter': '\n', 'quote_char': '"', 'infer_schema_length': 1000,
                                  'truncate_ragged_lines': False, 'ignore_errors': False, 'sheet_name': 'Sheet1',
                                  'start_row': 0, 'start_column': 0, 'end_row': 0, 'end_column': 0,
                                  'type_inference': False}}
    graph = create_graph()
    add_node_promise_on_type(graph, node_type='read', node_id=1)
    graph.add_read(input_file=input_schema.NodeRead(**settings))
    graph.get_node(1).get_resulting_data()


def test_add_record_id(execution_location):
    graph = create_graph(execution_location=execution_location)
    input_data = [{'name': 'eduward'},
                  {'name': 'edward'},
                  {'name': 'courtney'}]
    add_manual_input(graph, data=input_data)
    add_node_promise_on_type(graph, 'record_id', 2)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)

    node_record_id = input_schema.NodeRecordId(flow_id=1, node_id=2, record_id_input=transform_schema.RecordIdInput())
    graph.add_record_id(node_record_id)
    run_info = graph.run_graph()
    handle_run_info(run_info)
    output_data = graph.get_node(2).get_resulting_data()
    expected_data = FlowDataEngine([{'record_id': 1, 'name': 'eduward'},
                                   {'record_id': 2, 'name': 'edward'},
                                   {'record_id': 3, 'name': 'courtney'}]
                                  )
    output_data.assert_equal(expected_data)


def test_copy_add_record_id(execution_location):
    graph = create_graph(execution_location=execution_location)
    input_data = [{'name': 'eduward'},
                  {'name': 'edward'},
                  {'name': 'courtney'}]
    add_manual_input(graph, data=input_data)
    add_node_promise_on_type(graph, 'record_id', 2)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)

    node_record_id = input_schema.NodeRecordId(flow_id=1, node_id=2, record_id_input=transform_schema.RecordIdInput())
    graph.add_record_id(node_record_id)
    copied_info = input_schema.NodePromise(node_type= 'record_id', node_id=3, flow_id=1)
    node_to_copy = graph.get_node(2)
    graph.copy_node(new_node_settings=copied_info, existing_setting_input=node_to_copy.setting_input, node_type=node_to_copy.node_type)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 3)
    add_connection(graph, connection)
    graph.run_graph()
    output_data = graph.get_node(3).get_resulting_data()
    expected_data = FlowDataEngine([{'record_id': 1, 'name': 'eduward'},
                                   {'record_id': 2, 'name': 'edward'},
                                   {'record_id': 3, 'name': 'courtney'}]
                                  )
    output_data.assert_equal(expected_data)


def test_copy_from_other_flow(execution_location):
    FLOW_ID_TO_COPY = 1
    NODE_ID_TO_COPY = 1
    NEW_FLOW_ID = 2
    NEW_NODE_ID = 44


    flow_1 = create_graph(FLOW_ID_TO_COPY, execution_location=execution_location)

    input_data = [{'name': 'eduward'},
                  {'name': 'edward'},
                  {'name': 'courtney'}]
    add_manual_input(flow_1, data=input_data, node_id=NODE_ID_TO_COPY)
    flow_2 = create_graph(flow_id=NEW_FLOW_ID, execution_location=execution_location)
    copied_info = input_schema.NodePromise(node_type= 'manual_input', node_id=NEW_NODE_ID, flow_id=2)
    node_to_copy = flow_1.get_node(NODE_ID_TO_COPY)
    flow_2.copy_node(new_node_settings=copied_info,
                     existing_setting_input=node_to_copy.setting_input,
                     node_type=node_to_copy.node_type)
    copied_node = flow_2.get_node(NEW_NODE_ID)
    assert copied_node is not None, 'Node should be copied'
    assert copied_node.node_id == NEW_NODE_ID, f"Node ID should be {NEW_NODE_ID}"
    assert copied_node.setting_input.flow_id == NEW_FLOW_ID, f"Node flow ID should be {flow_2.flow_id}"
    # Assert that they are not coupled.
    assert flow_2.get_node(NEW_NODE_ID).needs_run(False), 'Node should need to run'
    flow_1.run_graph()
    assert flow_2.get_node(NEW_NODE_ID).needs_run(False), 'Node should still need to run'
    # Assert that the data is the same.
    flow_2.get_node(NEW_NODE_ID).get_resulting_data().assert_equal(node_to_copy.get_resulting_data())


def test_add_and_run_group_by(execution_location):
    graph = get_group_by_flow(execution_location=execution_location)
    predicted_df = graph.get_node(2).get_predicted_resulting_data()
    assert set(predicted_df.columns) == {'groups',
                                         'sales_data_output'}, 'Columns should be groups, Country, sales_data_sum'
    assert {'numeric'} == set(
        p.generic_datatype() for p in predicted_df.schema), 'Data types should be the same'
    run_info = graph.run_graph()
    handle_run_info(run_info)


def test_add_and_run_group_by_string(execution_location):
    graph = create_graph(execution_location=execution_location)
    input_data = (FlowDataEngine.create_random(100)
                  .apply_flowfile_formula('to_string(random_int(0, 40))', 'groups')
                  .apply_flowfile_formula('to_string(random_int(0, 10))', 'vals')
                  .select_columns(['groups', 'vals']))
    add_manual_input(graph, data=input_data.to_pylist())
    add_node_promise_on_type(graph, 'group_by', 2)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)
    group_by_input = transform_schema.GroupByInput([transform_schema.AggColl('groups', 'groupby'),
                                                    transform_schema.AggColl('vals', 'concat', 'vals_output')])
    node_group_by = input_schema.NodeGroupBy(flow_id=1, node_id=2, groupby_input=group_by_input)
    graph.add_group_by(node_group_by)
    predicted_df = graph.get_node(2).get_predicted_resulting_data()
    assert set(predicted_df.columns) == {'groups', 'vals_output'}, 'Columns should be groups, Country, sales_data_sum'
    assert {'str'} == set(p.generic_datatype() for p in predicted_df.schema), 'Data types should be the same'
    run_info = graph.run_graph()
    handle_run_info(run_info)


def test_add_pivot(execution_location):
    graph = create_graph(execution_location=execution_location)
    input_data = (FlowDataEngine.create_random(10000).apply_flowfile_formula('random_int(0, 4)', 'groups')
                  .select_columns(['groups', 'Country', 'sales_data']))
    add_manual_input(graph, data=input_data.to_pylist())
    add_node_promise_on_type(graph, 'pivot', 2)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)
    pivot_input = transform_schema.PivotInput(pivot_column='groups', value_col='sales_data', index_columns=['Country'],
                                              aggregations=['sum'])
    pivot_settings = input_schema.NodePivot(flow_id=1, node_id=2, pivot_input=pivot_input)
    graph.add_pivot(pivot_settings)
    predicted_df = graph.get_node(2).get_predicted_resulting_data()
    assert set(predicted_df.columns) == {'Country', '0', '3', '2', '1'}, 'Columns should be Country, 0, 3, 2, 1'
    assert {'str', 'numeric'} == set(
        p.generic_datatype() for p in predicted_df.schema), 'Data types should be the same'
    run_info = graph.run_graph()
    handle_run_info(run_info)


@pytest.mark.parametrize('aggregation, expected_null_bucket', [('sum', [2, 0]), ('first', [2, None])])
def test_add_pivot_null_pivot_value(aggregation, expected_null_bucket):
    graph = create_graph()
    add_manual_input(graph, data=[{'g': 'a', 'p': 'x', 'v': 1}, {'g': 'a', 'p': None, 'v': 2},
                                  {'g': 'b', 'p': 'x', 'v': 3}])
    add_node_promise_on_type(graph, 'pivot', 2)
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))
    pivot_input = transform_schema.PivotInput(pivot_column='p', value_col='v', index_columns=['g'],
                                              aggregations=[aggregation])
    graph.add_pivot(input_schema.NodePivot(flow_id=1, node_id=2, pivot_input=pivot_input))

    predicted_df = graph.get_node(2).get_predicted_resulting_data()
    assert set(predicted_df.columns) == {'g', 'x', 'null'}
    handle_run_info(graph.run_graph())
    result = graph.get_node(2).get_resulting_data().data_frame.collect().sort('g')
    assert set(result.columns) == set(predicted_df.columns)
    assert result['null'].to_list() == expected_null_bucket


def test_pivot_null_bucket_excludes_truncated_literal_null():
    keys = [None, *(f'k{i:03}' for i in range(199)), 'null']
    data = FlowDataEngine(pl.DataFrame({'g': ['a'] * 200 + ['b'], 'p': keys, 'v': [1] * 201}).lazy())
    pivot = transform_schema.PivotInput(index_columns=['g'], pivot_column='p', value_col='v', aggregations=['sum'])
    result = data.do_pivot(pivot).data_frame.collect().sort('g')
    assert result['null'].to_list() == [1, 0]


def test_pivot_schema_callback():
    graph = create_graph()
    input_data = (FlowDataEngine.create_random(10000).apply_flowfile_formula('random_int(0, 4)', 'groups')
                  .select_columns(['groups', 'Country', 'sales_data']))
    add_manual_input(graph, data=input_data.to_pylist())
    add_node_promise_on_type(graph, 'pivot', 2)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)
    pivot_input = transform_schema.PivotInput(pivot_column='groups', value_col='sales_data', index_columns=['Country'],
                                              aggregations=['sum'])
    pivot_settings = input_schema.NodePivot(flow_id=1, node_id=2, pivot_input=pivot_input)
    graph.add_pivot(pivot_settings)


def test_schema_callback_in_graph():
    pivot_input = transform_schema.PivotInput(index_columns=['Country'], pivot_column='groups',
                                              value_col='sales_data', aggregations=['sum'])

    data = (FlowDataEngine.create_random(10000)
            .apply_flowfile_formula('random_int(0, 4)', 'groups')
            .select_columns(['groups', 'Country', 'Work', 'sales_data']))
    node_input_schema = data.schema
    input_lf = data.data_frame
    result_schema = pre_calculate_pivot_schema(node_input_schema=node_input_schema,
                                               pivot_input=pivot_input,
                                               input_lf=input_lf,)
    result_data = FlowDataEngine.create_from_schema(result_schema)
    expected_schema = [input_schema.MinimalFieldInfo(name="Country", data_type="String"),
                       input_schema.MinimalFieldInfo(name='0', data_type='Float64'),
                       input_schema.MinimalFieldInfo(name='1', data_type='Float64'),
                       input_schema.MinimalFieldInfo(name='2', data_type='Float64'),
                       input_schema.MinimalFieldInfo(name='3', data_type='Float64')]
    expected_data = FlowDataEngine.create_from_schema([FlowfileColumn.create_from_minimal_field_info(mfi)
                                                       for mfi in expected_schema])
    result_data.assert_equal(expected_data)


def test_add_pivot_string_count(execution_location):
    graph = create_graph(execution_location=execution_location)
    input_data = (FlowDataEngine.create_random(10000)
                  .apply_flowfile_formula('random_int(0, 4)', 'groups')
                  .select_columns(['groups', 'Country', 'Work']))
    add_manual_input(graph, data=input_data.to_pylist())
    add_node_promise_on_type(graph, 'pivot', 2)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)
    pivot_input = transform_schema.PivotInput(pivot_column='groups', value_col='Work', index_columns=['Country'],
                                              aggregations=['count'])
    pivot_settings = input_schema.NodePivot(flow_id=1, node_id=2, pivot_input=pivot_input)
    graph.add_pivot(pivot_settings)
    predicted_df = graph.get_node(2).get_predicted_resulting_data()
    assert set(predicted_df.columns) == {'Country', '0', '3', '2',
                                         '1'}, 'Columns should be Country, 0, 3, 2, 1'
    assert {'str', 'numeric'} == set(
        p.generic_datatype() for p in predicted_df.schema), 'Data types should be the same'
    run_info = graph.run_graph()
    handle_run_info(run_info)


def test_add_pivot_string_concat(execution_location):
    graph = create_graph(execution_location=execution_location)
    input_data = (FlowDataEngine.create_random(10000)
                  .apply_flowfile_formula('random_int(0, 4)', 'groups')
                  .select_columns(['groups', 'Country', 'Work']))
    add_manual_input(graph, data=input_data.to_pylist())
    add_node_promise_on_type(graph, 'pivot', 2)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)
    pivot_input = transform_schema.PivotInput(pivot_column='groups', value_col='Work', index_columns=['Country'],
                                              aggregations=['concat'])
    pivot_settings = input_schema.NodePivot(flow_id=1, node_id=2, pivot_input=pivot_input)
    graph.add_pivot(pivot_settings)
    predicted_df = graph.get_node(2).get_predicted_resulting_data()
    assert set(predicted_df.columns) == {'Country', '0', '3', '2',
                                         '1'}, 'Columns should be Country, 0, 3, 2, 1'
    assert {'str'} == set(p.generic_datatype() for p in predicted_df.schema), 'Data types should be the same'
    run_info = graph.run_graph()
    handle_run_info(run_info)


def test_try_add_to_big_pivot(execution_location):
    graph = create_graph(execution_location=execution_location)
    graph.execution_mode = 'Performance'
    input_data = (FlowDataEngine.create_random(10000)
                  .add_record_id(record_id_settings=transform_schema.RecordIdInput(output_column_name='groups'))
                  .select_columns(['groups', 'Country', 'sales_data']))
    add_manual_input(graph, data=input_data.to_pylist())
    add_node_promise_on_type(graph, 'pivot', 2)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)
    pivot_input = transform_schema.PivotInput(pivot_column='groups', value_col='sales_data', index_columns=['Country'],
                                              aggregations=['sum'])
    pivot_settings = input_schema.NodePivot(flow_id=1, node_id=2, pivot_input=pivot_input)
    graph.add_pivot(pivot_settings)
    predicted_df = graph.get_node(2).get_predicted_resulting_data()
    expected_columns = ['Country'] + [f'{i + 1}' for i in range(200)]
    assert set(predicted_df.columns) == set(expected_columns), 'Should not have calculated the columns'
    run_info = graph.run_graph()
    handle_run_info(run_info)
    error_line = None
    with open(graph.flow_logger.log_file_path) as file:
        for line in file:
            if "WARNING" in line and "Pivot column has too many unique values" in line and 'Node ID: 2' in line:
                error_line = line
    if error_line is None:
        raise ValueError('There should be a warning')


def test_add_cross_join(execution_location):
    graph = create_graph(execution_location=execution_location)
    input_data = [{'name': 'eduward'}]
    add_manual_input(graph, data=input_data)
    add_node_promise_on_type(graph, 'cross_join', 2)
    left_connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    right_connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    right_connection.input_connection.connection_class = 'input-1'
    add_connection(graph, left_connection)
    add_connection(graph, right_connection)
    try:
        _ = graph.get_node_data(2)
    except:
        raise ValueError('Node data should be available')
    data = {'flow_id': 1, 'node_id': 2, 'cache_results': False, 'pos_x': 632.8727272727273, 'pos_y': 298.4,
            'is_setup': True, 'description': '', 'depending_on_ids': [], 'auto_generate_selection': True,
            'verify_integrity': True, 'cross_join_input': {'left_select': {'renames': [
            {'old_name': 'name', 'new_name': 'name', 'keep': True, 'data_type': None, 'data_type_change': False,
             'join_key': False, 'is_altered': False, 'position': None, 'is_available': True}]}, 'right_select': {
            'renames': [{'old_name': 'name', 'new_name': 'right_name', 'keep': True, 'data_type': None,
                         'data_type_change': False, 'join_key': False, 'is_altered': False, 'position': None,
                         'is_available': True}]}}, 'auto_keep_all': True, 'auto_keep_right': True,
            'auto_keep_left': True}
    graph.add_cross_join(input_schema.NodeCrossJoin(**data))
    graph.run_graph()
    output_data = graph.get_node(2).get_resulting_data()
    expected_data = FlowDataEngine([{'name': 'eduward', 'right_name': 'eduward'}]
                                  )
    output_data.assert_equal(expected_data)


def test_read_excel(execution_location):
    settings = {
        'flow_id': 1,
        'node_id': 1,
        'cache_results': True,
        'pos_x': 234.37272727272727,
        'pos_y': 271.5272727272727,
        'is_setup': True,
        'description': '',
        'received_file': {
            'id': None,
            'name': 'fake_data.xlsx',
            'path': 'flowfile_core/tests/support_files/data/fake_data.xlsx',
            'directory': None,
            'analysis_file_available': False,
            'status': None,
            'file_type': 'excel',
            'fields': [],
            'table_settings': {
                'file_type': 'excel',
                'sheet_name': 'Sheet1',
                'start_row': 0,
                'start_column': 0,
                'end_row': 0,
                'end_column': 0,
                'has_headers': True,
                'type_inference': False
            }
        }
    }
    graph = create_graph(execution_location=execution_location)
    add_node_promise_on_type(graph, 'read', 1)
    input_file = input_schema.NodeRead(**settings)
    graph.add_read(input_file)
    run_info = graph.run_graph()
    handle_run_info(run_info)
    assert graph.get_node(1).get_resulting_data().count() == 1000, 'There should be 1000 records'


def test_read_csv(execution_location):
    settings = {
        'flow_id': 1,
        'node_id': 1,
        'cache_results': True,
        'pos_x': 304.8727272727273,
        'pos_y': 549.5272727272727,
        'is_setup': True,
        'description': 'Test csv',
        'received_file': {
            'id': None,
            'name': 'fake_data.csv',
            'path': 'flowfile_core/tests/support_files/data/fake_data.csv',
            'directory': None,
            'analysis_file_available': False,
            'status': None,
            'file_type': 'csv',
            'fields': [],
            'table_settings': {
                'file_type': 'csv',
                'reference': '',
                'starting_from_line': 0,
                'delimiter': ',',
                'has_headers': True,
                'encoding': 'utf-8',
                'parquet_ref': None,
                'row_delimiter': '',
                'quote_char': '',
                'infer_schema_length': 20000,
                'truncate_ragged_lines': False,
                'ignore_errors': False
            }
        }
    }
    graph = create_graph(execution_location=execution_location)
    add_node_promise_on_type(graph, 'read', 1)
    input_file = input_schema.NodeRead(**settings)
    graph.add_read(input_file)
    run_info = graph.run_graph()
    handle_run_info(run_info)
    assert graph.get_node(1).get_resulting_data().count() == 1000, 'There should be 1000 records'


def test_read_parquet(execution_location):
    settings = {'flow_id': 1, 'node_id': 1, 'cache_results': False, 'pos_x': 421.8727272727273,
                'pos_y': 224.52727272727273, 'is_setup': True, 'description': '', 'node_type': 'read',
                'received_file': {'name': 'fake_data.parquet',
                                  'path': 'flowfile_core/tests/support_files/data/fake_data.parquet',
                                  'file_type': 'parquet'}}
    graph = create_graph(execution_location=execution_location)
    add_node_promise_on_type(graph, 'read', 1)
    input_file = input_schema.NodeRead(**settings)
    graph.add_read(input_file)
    run_info = graph.run_graph()
    handle_run_info(run_info)
    assert graph.get_node(1).get_resulting_data().count() == 1000, 'There should be 1000 records'


def test_read_handle_complex_data_types():
    complex_flow_path = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/data/complex_types.parquet"
    settings = {'flow_id': 1, 'node_id': 1, 'cache_results': False, 'pos_x': 421.8727272727273,
                'pos_y': 224.52727272727273, 'is_setup': True, 'description': '', 'node_type': 'read',
                'received_file': {'name': 'complex_types.parquet',
                                  'path': str(complex_flow_path),
                                  'file_type': 'parquet'}}
    graph = create_graph(execution_location='local')
    add_node_promise_on_type(graph, 'read', 1)
    input_file = input_schema.NodeRead(**settings)
    graph.add_read(input_file)
    select_inputs = [
        transform_schema.SelectInput(
            old_name=col.column_name,
            new_name=col.column_name,
            data_type=col.data_type,  # This is where pl.Decimal(10, 2) etc. comes in
            keep=True
        )
        for col in graph.get_node(1).schema
    ]

    select_settings = input_schema.NodeSelect(
        flow_id=1,
        node_id=2,
        select_input=select_inputs,
        keep_missing=False
    )
    graph.add_select(select_settings)
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))
    run_info = graph.run_graph()
    handle_run_info(run_info)


def test_filter(execution_location):
    settings = {'flow_id': 1, 'node_id': 2, 'cache_results': False, 'pos_x': 864.533596836909,
                'pos_y': 592.7749104575811, 'is_setup': True, 'description': '', 'depending_on_id': -1,
                'filter_input': {'advanced_filter': "[ID] = '50000'",
                                 'basic_filter': {'field': '', 'filter_type': '', 'filter_value': ''},
                                 'filter_type': 'advanced'}}
    graph = create_graph(execution_location=execution_location)
    add_manual_input(graph, data=[{'ID': 'eduward'}, {'ID': 'edward'}, {'ID': 'courtney'}])
    add_node_promise_on_type(graph, 'filter', 2)
    filter_settings = input_schema.NodeFilter(**settings)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)
    graph.add_filter(filter_settings)
    graph.run_graph()


def test_analytics_processor(raw_data):
    graph = create_graph()
    graph = add_manual_input(graph, raw_data)
    add_node_promise_on_type(graph, 'explore_data', 2, 1)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)
    node = graph.get_node(2)
    try:
        AnalyticsProcessor.create_graphic_walker_input(node)
    except Exception as e:
        raise ValueError(f'Error in get_graphic_walker_input: {str(e)}')


def test_analytics_processor_after_run(raw_data, execution_location):
    graph = create_graph(execution_location=execution_location)
    graph = add_manual_input(graph, raw_data)
    add_node_promise_on_type(graph, 'explore_data', 2, 1)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)
    node = graph.get_node(2)
    graph.run_graph()
    try:
        AnalyticsProcessor.create_graphic_walker_input(node)
    except Exception as e:
        raise ValueError(f'Error in get_graphic_walker_input: {str(e)}')


def test_text_to_rows(execution_location):
    handler = create_flowfile_handler()
    graph_id = handler.import_flow(find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/text_to_rows.flowfile")
    graph = handler.get_flow(graph_id)
    graph.flow_settings.execution_location = execution_location
    run_info = graph.run_graph()
    handle_run_info(run_info)


def test_polars_code(execution_location):
    graph = create_graph(execution_location=execution_location)
    file_path = str(find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/data/fake_data.parquet")
    read_node = input_schema.NodeRead(
        flow_id=graph.flow_id,
        node_id=1,
        received_file=input_schema.ReceivedTable.create_from_path(
            file_path
            ,
            file_type='parquet'
        )
    )
    graph.add_read(read_node)

    polars_node = input_schema.NodePolarsCode(
        flow_id=graph.flow_id,
        node_id=2,
        polars_code_input=transform_schema.PolarsCodeInput(
            polars_code='output_df = input_df.with_columns(pl.col("Email").str.to_uppercase())'
        ),
        depending_on_ids=[1]
    )
    graph.add_polars_code(polars_node)

    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))

    run_info = graph.run_graph()
    handle_run_info(run_info)

    result = graph.get_node(2).get_resulting_data()
    assert result is not None
    emails = result.to_dict()["Email"]
    assert all(email == email.upper() for email in emails if email)


def get_join_data(how: str = 'inner'):
    return {'flow_id': 1, 'node_id': 3, 'cache_results': False, 'pos_x': 788.8727272727273, 'pos_y': 186.4,
            'is_setup': True, 'description': '', 'depending_on_ids': [], 'auto_generate_selection': True,
            'verify_integrity': True, 'join_input': {'join_mapping': [{'left_col': 'name', 'right_col': 'name'}],
                                                     'left_select': {'renames': [
                                                         {'old_name': 'name', 'new_name': 'name', 'data_type': None,
                                                          'data_type_change': False, 'join_key': False,
                                                          'is_altered': False, 'position': None, 'is_available': True,
                                                          'keep': True}]}, 'right_select': {'renames': [
                {'old_name': 'name', 'new_name': 'right_name', 'data_type': None, 'data_type_change': False,
                 'join_key': False, 'is_altered': False, 'position': None, 'is_available': True, 'keep': True}]},
                                                     'how': how}, 'auto_keep_all': True, 'auto_keep_right': True,
            'auto_keep_left': True}


def test_join_schema_auto_pass_through_after_upstream_rename(execution_location):
    """Upstream changes must flow through a join without the user re-opening the join node.

    Scenario:
      manual_input(left) -> select(identity) -> join <- manual_input(right)

    The join's stored left_select only references the join key. With the auto
    pass-through behaviour, upstream columns absent from left_select should
    still appear in both the predicted schema and the actual output.

    Then we modify the select to rename a column (name -> customer_name) and
    verify that the rename propagates all the way through the join without
    touching the join settings.
    """
    graph = create_graph(execution_location=execution_location)
    add_manual_input(graph, data=[{'id': 1, 'name': 'alice'}, {'id': 2, 'name': 'bob'}], node_id=1)
    add_manual_input(graph, data=[{'id': 1, 'city': 'NY'}, {'id': 2, 'city': 'LA'}], node_id=2)

    identity_select = [
        transform_schema.SelectInput(old_name='id', new_name='id', keep=True),
        transform_schema.SelectInput(old_name='name', new_name='name', keep=True),
    ]
    add_node_promise_on_type(graph, 'select', 3)
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 3))
    graph.add_select(input_schema.NodeSelect(flow_id=1, node_id=3, select_input=identity_select, keep_missing=False))

    add_node_promise_on_type(graph, 'join', 4)
    left_connection = input_schema.NodeConnection.create_from_simple_input(3, 4)
    right_connection = input_schema.NodeConnection.create_from_simple_input(2, 4)
    right_connection.input_connection.connection_class = 'input-1'
    add_connection(graph, left_connection)
    add_connection(graph, right_connection)

    # Stored join config intentionally omits `name` — it must still pass through.
    graph.add_join(input_schema.NodeJoin(
        flow_id=1,
        node_id=4,
        join_input=transform_schema.JoinInput(
            join_mapping=[transform_schema.JoinMap(left_col='id', right_col='id')],
            left_select=[transform_schema.SelectInput(old_name='id', new_name='id', keep=True, join_key=True)],
            right_select=[
                transform_schema.SelectInput(old_name='id', new_name='id', keep=False, join_key=True),
                transform_schema.SelectInput(old_name='city', new_name='city', keep=True),
            ],
            how='inner',
        ),
        auto_generate_selection=True,
        depending_on_ids=[3, 2],
    ))

    join_node = graph.get_node(4)
    predicted = join_node.get_predicted_schema(force=True)
    predicted_cols = [c.name for c in predicted]
    assert set(predicted_cols) == {'id', 'name', 'city'}, (
        f"Expected `name` to pass through to the join predicted schema, got {predicted_cols}"
    )

    handle_run_info(graph.run_graph())
    actual_cols = join_node.get_resulting_data().columns
    assert set(actual_cols) == {'id', 'name', 'city'}, (
        f"Expected `name` to pass through to the join output, got {actual_cols}"
    )

    # Now rename `name -> customer_name` on the select node. The join config is untouched.
    graph.reset()
    graph.add_select(input_schema.NodeSelect(
        flow_id=1,
        node_id=3,
        select_input=[
            transform_schema.SelectInput(old_name='id', new_name='id', keep=True),
            transform_schema.SelectInput(old_name='name', new_name='customer_name', keep=True),
        ],
        keep_missing=False,
    ))

    join_node = graph.get_node(4)
    predicted_after = join_node.get_predicted_schema(force=True)
    predicted_cols_after = [c.name for c in predicted_after]
    assert set(predicted_cols_after) == {'id', 'customer_name', 'city'}, (
        f"Rename on select did not propagate to join predicted schema: {predicted_cols_after}"
    )

    handle_run_info(graph.run_graph())
    actual_cols_after = graph.get_node(4).get_resulting_data().columns
    assert set(actual_cols_after) == {'id', 'customer_name', 'city'}, (
        f"Rename on select did not propagate to join output: {actual_cols_after}"
    )


def _build_join_flow(graph, left_data, right_data, join_input: transform_schema.JoinInput):
    """manual_input(left) -> select(identity) -> join <- manual_input(right)."""
    add_manual_input(graph, data=left_data, node_id=1)
    add_manual_input(graph, data=right_data, node_id=2)

    identity = [transform_schema.SelectInput(old_name=c, new_name=c, keep=True) for c in left_data[0]]
    add_node_promise_on_type(graph, 'select', 3)
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 3))
    graph.add_select(input_schema.NodeSelect(flow_id=1, node_id=3, select_input=identity, keep_missing=False))

    add_node_promise_on_type(graph, 'join', 4)
    left_connection = input_schema.NodeConnection.create_from_simple_input(3, 4)
    right_connection = input_schema.NodeConnection.create_from_simple_input(2, 4)
    right_connection.input_connection.connection_class = 'input-1'
    add_connection(graph, left_connection)
    add_connection(graph, right_connection)

    graph.add_join(input_schema.NodeJoin(
        flow_id=1, node_id=4, join_input=join_input, auto_generate_selection=True, depending_on_ids=[3, 2],
    ))


def _reselect(graph, select_input):
    """Re-configure the upstream select node (node 3) to change the join's incoming schema."""
    graph.reset()
    graph.add_select(input_schema.NodeSelect(
        flow_id=1, node_id=3, select_input=select_input, keep_missing=False,
    ))


def test_join_drops_removed_non_key_column(execution_location):
    """A kept non-join-key column removed upstream is dropped gracefully at run time
    (no ColumnNotFoundError), matching the Select node's behaviour."""
    graph = create_graph(execution_location=execution_location)
    _build_join_flow(
        graph,
        left_data=[{'id': 1, 'name': 'alice'}, {'id': 2, 'name': 'bob'}],
        right_data=[{'id': 1, 'city': 'NY'}, {'id': 2, 'city': 'LA'}],
        join_input=transform_schema.JoinInput(
            join_mapping=[transform_schema.JoinMap(left_col='id', right_col='id')],
            left_select=[
                transform_schema.SelectInput(old_name='id', new_name='id', keep=True, join_key=True),
                transform_schema.SelectInput(old_name='name', new_name='name', keep=True),
            ],
            right_select=[
                transform_schema.SelectInput(old_name='id', new_name='id', keep=False, join_key=True),
                transform_schema.SelectInput(old_name='city', new_name='city', keep=True),
            ],
            how='inner',
        ),
    )

    handle_run_info(graph.run_graph())
    assert set(graph.get_node(4).get_resulting_data().columns) == {'id', 'name', 'city'}

    # Drop `name` upstream; the join still references it in left_select but it no longer exists.
    _reselect(graph, [transform_schema.SelectInput(old_name='id', new_name='id', keep=True)])
    handle_run_info(graph.run_graph())  # must NOT raise (previously a ColumnNotFoundError)
    assert set(graph.get_node(4).get_resulting_data().columns) == {'id', 'city'}


def test_semi_join_passes_left_through_ignoring_left_select(execution_location):
    """Semi joins push the full left input downstream unchanged: left_select renames/drops are
    ignored, and a column removed upstream no longer errors."""
    graph = create_graph(execution_location=execution_location)
    _build_join_flow(
        graph,
        left_data=[{'id': 1, 'name': 'alice', 'extra': 9}, {'id': 2, 'name': 'bob', 'extra': 8}],
        right_data=[{'id': 1}],
        join_input=transform_schema.JoinInput(
            join_mapping=[transform_schema.JoinMap(left_col='id', right_col='id')],
            # A rename and a drop that must both be IGNORED for semi joins.
            left_select=[
                transform_schema.SelectInput(old_name='id', new_name='id', keep=True, join_key=True),
                transform_schema.SelectInput(old_name='name', new_name='renamed_name', keep=True),
                transform_schema.SelectInput(old_name='extra', new_name='extra', keep=False),
            ],
            right_select=[
                transform_schema.SelectInput(old_name='id', new_name='id', keep=False, join_key=True),
            ],
            how='semi',
        ),
    )

    join_node = graph.get_node(4)
    predicted = [c.name for c in join_node.get_predicted_schema(force=True)]
    assert set(predicted) == {'id', 'name', 'extra'}  # unchanged left names — rename/drop ignored

    handle_run_info(graph.run_graph())
    assert set(join_node.get_resulting_data().columns) == {'id', 'name', 'extra'}

    # Remove `extra` upstream: semi still runs, output = the current left columns, unchanged.
    _reselect(graph, [
        transform_schema.SelectInput(old_name='id', new_name='id', keep=True),
        transform_schema.SelectInput(old_name='name', new_name='name', keep=True),
    ])
    handle_run_info(graph.run_graph())
    assert set(graph.get_node(4).get_resulting_data().columns) == {'id', 'name'}


def test_join_missing_key_raises_named_error(execution_location):
    """Removing a join-key column upstream fails the run with an error that names the column."""
    graph = create_graph(execution_location=execution_location)
    _build_join_flow(
        graph,
        left_data=[{'id': 1, 'name': 'alice'}, {'id': 2, 'name': 'bob'}],
        right_data=[{'id': 1, 'city': 'NY'}],
        join_input=transform_schema.JoinInput(
            join_mapping=[transform_schema.JoinMap(left_col='id', right_col='id')],
            left_select=[
                transform_schema.SelectInput(old_name='id', new_name='id', keep=True, join_key=True),
                transform_schema.SelectInput(old_name='name', new_name='name', keep=True),
            ],
            right_select=[
                transform_schema.SelectInput(old_name='id', new_name='id', keep=False, join_key=True),
                transform_schema.SelectInput(old_name='city', new_name='city', keep=True),
            ],
            how='inner',
        ),
    )

    # Rename the left join key away so `id` no longer exists on the left input.
    _reselect(graph, [
        transform_schema.SelectInput(old_name='id', new_name='id2', keep=True),
        transform_schema.SelectInput(old_name='name', new_name='name', keep=True),
    ])

    run_info = graph.run_graph()
    assert not run_info.success
    join_steps = [s for s in run_info.node_step_result if s.node_id == 4 and not s.success]
    assert join_steps, 'Expected the join node to fail'
    join_error = join_steps[0].error or ''
    assert 'id' in join_error and 'not valid' in join_error.lower(), join_error


def test_add_join(execution_location):
    graph = create_graph(execution_location=execution_location)
    # graph.flow_settings.execution_mode = 'Performance'
    left_data = [{"name": "eduward"},
                 {"name": "edward"},
                 {"name": "courtney"}]
    add_manual_input(graph, data=left_data)
    right_data = left_data[:1]
    add_manual_input(graph, data=right_data, node_id=2)
    add_node_promise_on_type(graph, 'join', 3)
    left_connection = input_schema.NodeConnection.create_from_simple_input(1, 3)
    right_connection = input_schema.NodeConnection.create_from_simple_input(2, 3)
    right_connection.input_connection.connection_class = 'input-1'
    add_connection(graph, left_connection)
    add_connection(graph, right_connection)
    data = get_join_data(how='inner')
    graph.add_join(input_schema.NodeJoin(**data))
    run_info = graph.run_graph()
    handle_run_info(run_info)


def test_join_with_excel_right_input(execution_location):
    """A local Excel read is eager under the hood; joining it as the right input must still work."""
    graph = create_graph(execution_location=execution_location)
    excel_names = pl.read_excel('flowfile_core/tests/support_files/data/fake_data.xlsx')['Name'].head(2).to_list()
    add_manual_input(graph, data=[{'name': n} for n in excel_names] + [{'name': 'nobody'}])
    add_node_promise_on_type(graph, 'read', 2)
    graph.add_read(input_schema.NodeRead(
        flow_id=1, node_id=2, received_file=input_schema.ReceivedTable(
            name='fake_data.xlsx', path='flowfile_core/tests/support_files/data/fake_data.xlsx', file_type='excel',
            table_settings=input_schema.InputExcelTable(sheet_name='Sheet1'))))
    for node_id, how in ((3, 'inner'), (4, 'anti')):
        add_node_promise_on_type(graph, 'join', node_id)
        left_connection = input_schema.NodeConnection.create_from_simple_input(1, node_id)
        right_connection = input_schema.NodeConnection.create_from_simple_input(2, node_id)
        right_connection.input_connection.connection_class = 'input-1'
        add_connection(graph, left_connection)
        add_connection(graph, right_connection)
        data = get_join_data(how=how)
        data['node_id'] = node_id
        data['join_input']['join_mapping'] = [{'left_col': 'name', 'right_col': 'Name'}]
        data['join_input']['right_select']['renames'][0]['old_name'] = 'Name'
        graph.add_join(input_schema.NodeJoin(**data))
    run_info = graph.run_graph()
    handle_run_info(run_info)
    assert graph.get_node(3).get_resulting_data().count() == 2
    assert graph.get_node(4).get_resulting_data().to_pylist() == [{'name': 'nobody'}]


@pytest.mark.skipif(not is_docker_available(), reason="Docker is not available or not running so database reader cannot be tested")
def test_add_database_reader(execution_location):

    ensure_password_is_available()
    graph = create_graph(execution_location=execution_location)
    add_node_promise_on_type(graph, 'database_reader', 1)
    database_connection = input_schema.DatabaseConnection(database_type='postgresql',
                                                          username='testuser',
                                                          password_ref='test_database_pw',
                                                          host='localhost',
                                                          port=5433,
                                                          database='testdb')
    database_settings = input_schema.DatabaseSettings(database_connection=database_connection,
                                                      schema_name='public', table_name='movies')
    node_database_reader = input_schema.NodeDatabaseReader(database_settings=database_settings, node_id=1,
                                                           flow_id=1,
                                                           user_id=1)
    graph.add_database_reader(node_database_reader)
    node = graph.get_node(1)
    assert node.name == 'database_reader', 'Node name should be database_reader'
    predicted_schema = node.get_predicted_schema()
    assert len(predicted_schema) == 20, 'Expected 20 columns in the schema'
    predicted_lf = node.get_predicted_resulting_data()
    assert len(predicted_lf.collect()) == 0, 'Should be able to predict data frame without actually getting any data'
    run_info = graph.run_graph()
    assert run_info.success, 'Run should be successful'
    lf = node.get_resulting_data()
    assert lf.count() > 0, 'Should be able to get data frame after running'


def test_add_database_reader_sqllite(sqlite_db, execution_location):
    graph = create_graph(execution_location=execution_location)
    add_node_promise_on_type(graph, 'database_reader', 1)
    conn_str = f"sqlite:///{sqlite_db}"
    database_connection = input_schema.DatabaseConnection(database_type='sqlite',
                                                          password_ref="",
                                                          database=conn_str)
    database_settings = input_schema.DatabaseSettings(database_connection=database_connection,
                                                      table_name='movies')
    node_database_reader = input_schema.NodeDatabaseReader(database_settings=database_settings, node_id=1,
                                                           flow_id=1,
                                                           user_id=1)
    graph.add_database_reader(node_database_reader)
    node = graph.get_node(1)
    assert node.name == 'database_reader', 'Node name should be database_reader'
    predicted_schema = node.get_predicted_schema()
    assert len(predicted_schema) == 6, f'Expected 6 columns in the schema, got {len(predicted_schema)}'
    predicted_lf = node.get_predicted_resulting_data()
    assert len(predicted_lf.collect()) == 0, 'Should be able to predict data frame without actually getting any data'
    run_info = graph.run_graph()
    assert run_info.success, 'Run should be successful'
    lf = node.get_resulting_data()
    assert lf.count() > 0, 'Should be able to get data frame after running'


def test_add_database_writer_sqlite(sqlite_db, execution_location):
    graph = create_graph(execution_location=execution_location)
    add_manual_input(graph, data=[{'name': 'eduward'}, {'name': 'edward'}, {'name': 'courtney'}])
    add_node_promise_on_type(graph, 'database_writer', 2)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)

    conn_str = f"sqlite:///{sqlite_db}"
    database_connection = input_schema.DatabaseConnection(database_type='sqlite',
                                                          password_ref="",
                                                          database=conn_str)
    database_write_settings = input_schema.DatabaseWriteSettings(
        database_connection=database_connection,
        table_name='test_write_table',
        connection_mode='inline',
        if_exists='replace',
    )

    node_database_writer = input_schema.NodeDatabaseWriter(database_write_settings=database_write_settings, node_id=2,
                                                           flow_id=1,
                                                           user_id=1)
    graph.add_database_writer(node_database_writer)
    node = graph.get_node(2)
    assert node.name == 'database_writer', 'Node name should be database_writer'
    _ = node.schema
    assert node.schema == graph.get_node(1).schema, 'Schema should be the same as the input'
    run_info = graph.run_graph()
    assert run_info.success, 'Run should be successful'
    lf = node.get_resulting_data()
    assert lf.count() > 0, 'Should be able to get data frame after running'

    import polars as pl
    written_df = pl.read_database_uri("SELECT * FROM test_write_table", conn_str)
    assert len(written_df) == 3, f'Expected 3 rows written, got {len(written_df)}'
    assert 'name' in written_df.columns, 'Written table should have a name column'


def test_database_writer_sqlite_local_runs_without_worker(sqlite_db, monkeypatch):
    """Local execution must write in-process and never offload to the worker (scheduled/CLI path)."""
    from flowfile_core.flowfile.execution.backends.worker import WorkerBackend

    def _no_worker(*args, **kwargs):
        raise AssertionError("local database write must not call the worker")

    monkeypatch.setattr(WorkerBackend, "run_op", _no_worker)

    graph = create_graph(execution_location="local")
    add_manual_input(graph, data=[{'name': 'eduward'}, {'name': 'edward'}, {'name': 'courtney'}])
    add_node_promise_on_type(graph, 'database_writer', 2)
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))

    conn_str = f"sqlite:///{sqlite_db}"
    database_connection = input_schema.DatabaseConnection(database_type='sqlite', password_ref="", database=conn_str)
    database_write_settings = input_schema.DatabaseWriteSettings(
        database_connection=database_connection,
        table_name='local_write_table',
        connection_mode='inline',
        if_exists='replace',
    )
    graph.add_database_writer(input_schema.NodeDatabaseWriter(
        database_write_settings=database_write_settings, node_id=2, flow_id=1, user_id=1))

    run_info = graph.run_graph()
    assert run_info.success, 'Local database write should succeed without a worker'
    import polars as pl
    written_df = pl.read_database_uri("SELECT * FROM local_write_table", conn_str)
    assert len(written_df) == 3, f'Expected 3 rows written, got {len(written_df)}'


def test_add_database_reader_duckdb(duckdb_db, execution_location):
    graph = create_graph(execution_location=execution_location)
    add_node_promise_on_type(graph, 'database_reader', 1)
    database_connection = input_schema.DatabaseConnection(database_type='duckdb',
                                                          password_ref="",
                                                          database=duckdb_db)
    database_settings = input_schema.DatabaseSettings(database_connection=database_connection,
                                                      table_name='movies')
    node_database_reader = input_schema.NodeDatabaseReader(database_settings=database_settings, node_id=1,
                                                           flow_id=1,
                                                           user_id=1)
    graph.add_database_reader(node_database_reader)
    node = graph.get_node(1)
    assert node.name == 'database_reader', 'Node name should be database_reader'
    predicted_schema = node.get_predicted_schema()
    assert len(predicted_schema) == 6, f'Expected 6 columns in the schema, got {len(predicted_schema)}'
    schema_by_name = {c.column_name: c.data_type for c in predicted_schema}
    assert schema_by_name['rating'] != 'String', 'DuckDB fast schema must predict real types before any run'
    predicted_lf = node.get_predicted_resulting_data()
    assert len(predicted_lf.collect()) == 0, 'Should be able to predict data frame without actually getting any data'
    run_info = graph.run_graph()
    assert run_info.success, 'Run should be successful'
    lf = node.get_resulting_data()
    assert lf.count() > 0, 'Should be able to get data frame after running'


def test_add_database_writer_duckdb(duckdb_db, execution_location):
    graph = create_graph(execution_location=execution_location)
    add_manual_input(graph, data=[{'name': 'eduward'}, {'name': 'edward'}, {'name': 'courtney'}])
    add_node_promise_on_type(graph, 'database_writer', 2)
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))

    database_connection = input_schema.DatabaseConnection(database_type='duckdb',
                                                          password_ref="",
                                                          database=duckdb_db)
    database_write_settings = input_schema.DatabaseWriteSettings(
        database_connection=database_connection,
        table_name='test_write_table',
        connection_mode='inline',
        if_exists='replace',
    )
    graph.add_database_writer(input_schema.NodeDatabaseWriter(
        database_write_settings=database_write_settings, node_id=2, flow_id=1, user_id=1))
    node = graph.get_node(2)
    assert node.name == 'database_writer', 'Node name should be database_writer'
    run_info = graph.run_graph()
    assert run_info.success, 'Run should be successful'

    import duckdb
    con = duckdb.connect(duckdb_db, read_only=True)
    try:
        written_df = con.execute("SELECT * FROM test_write_table").pl()
    finally:
        con.close()
    assert len(written_df) == 3, f'Expected 3 rows written, got {len(written_df)}'
    assert 'name' in written_df.columns, 'Written table should have a name column'


def test_database_writer_duckdb_local_runs_without_worker(duckdb_db, monkeypatch):
    """Local execution must write in-process and never offload to the worker (scheduled/CLI path)."""
    from flowfile_core.flowfile.execution.backends.worker import WorkerBackend

    def _no_worker(*args, **kwargs):
        raise AssertionError("local database write must not call the worker")

    monkeypatch.setattr(WorkerBackend, "run_op", _no_worker)

    graph = create_graph(execution_location="local")
    add_manual_input(graph, data=[{'name': 'eduward'}, {'name': 'edward'}, {'name': 'courtney'}])
    add_node_promise_on_type(graph, 'database_writer', 2)
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))

    database_connection = input_schema.DatabaseConnection(database_type='duckdb', password_ref="",
                                                          database=duckdb_db)
    database_write_settings = input_schema.DatabaseWriteSettings(
        database_connection=database_connection,
        table_name='local_write_table',
        connection_mode='inline',
        if_exists='replace',
    )
    graph.add_database_writer(input_schema.NodeDatabaseWriter(
        database_write_settings=database_write_settings, node_id=2, flow_id=1, user_id=1))

    run_info = graph.run_graph()
    assert run_info.success, 'Local duckdb write should succeed without a worker'
    import duckdb
    con = duckdb.connect(duckdb_db, read_only=True)
    try:
        written_df = con.execute("SELECT * FROM local_write_table").pl()
    finally:
        con.close()
    assert len(written_df) == 3, f'Expected 3 rows written, got {len(written_df)}'



@pytest.mark.skipif(not is_docker_available(), reason="Docker is not available or not running so database reader cannot be tested")
def test_add_database_reader_from_stored_database(execution_location):
    ensure_password_is_available()
    graph = create_graph(execution_location=execution_location)
    add_node_promise_on_type(graph, 'database_reader', 1)
    # Ensure the database connection is stored
    database_connection = input_schema.FullDatabaseConnection(database_type='postgresql',
                                                              username='testuser',
                                                              password_ref='test_database_pw',
                                                              host='localhost',
                                                              port=5433,
                                                              database='testdb',
                                                              password='testpass',
                                                              connection_name="database_test_connection")

    database_settings = input_schema.DatabaseSettings(database_connection_name='database_test_connection',
                                                      schema_name='public', table_name='movies',
                                                      connection_mode='reference')
    db_connection = get_local_database_connection('database_test_connection', 1)
    if db_connection is None:
        with get_db_context() as db:
            store_database_connection(db, connection=database_connection, user_id=1)
    # End of ensuring the database connection is stored

    node_database_reader = input_schema.NodeDatabaseReader(database_settings=database_settings, node_id=1,
                                                           flow_id=1,
                                                           user_id=1)
    graph.add_database_reader(node_database_reader)
    node = graph.get_node(1)
    assert node.name == 'database_reader', 'Node name should be database_reader'
    predicted_schema = node.get_predicted_schema()
    assert len(predicted_schema) == 20, 'Expected 20 columns in the schema'
    predicted_lf = node.get_predicted_resulting_data()
    assert len(predicted_lf.collect()) == 0, 'Should be able to predict data frame without actually getting any data'
    run_info = graph.run_graph()
    assert run_info.success, 'Run should be successful'
    lf = node.get_resulting_data()
    assert lf.count() > 0, 'Should be able to get data frame after running'


@pytest.mark.skipif(not is_docker_available(), reason="Docker is not available or not running so database reader cannot be tested")
def test_add_database_writer(execution_location):
    ensure_password_is_available()
    graph = create_graph(execution_location=execution_location)
    add_manual_input(graph, data=[{'name': 'eduward'}, {'name': 'edward'}, {'name': 'courtney'}])
    add_node_promise_on_type(graph, 'database_writer', 2)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)
    # Ensure the database connection is stored
    database_connection = input_schema.FullDatabaseConnection(database_type='postgresql',
                                                              username='testuser',
                                                              password_ref='test_database_pw',
                                                              host='localhost',
                                                              port=5433,
                                                              database='testdb',
                                                              password='testpass',
                                                              connection_name="database_test_connection")
    db_connection = get_local_database_connection('database_test_connection', 1)
    if db_connection is None:
        with get_db_context() as db:
            store_database_connection(db, connection=database_connection, user_id=1)

    database_write_settings = input_schema.DatabaseWriteSettings(database_connection_name='database_test_connection',
                                                           schema_name='public', table_name='test_table',
                                                           connection_mode='reference',
                                                           if_exists='replace'
                                                           )

    node_database_writer = input_schema.NodeDatabaseWriter(database_write_settings=database_write_settings, node_id=2,
                                                           flow_id=1,
                                                           user_id=1)
    graph.add_database_writer(node_database_writer)
    node = graph.get_node(2)
    assert node.name == 'database_writer', 'Node name should be database_reader'
    run_info = graph.run_graph()
    assert run_info.success, 'Run should be successful'
    lf = node.get_resulting_data()
    assert lf.count() > 0, 'Should be able to get data frame after running'


@pytest.mark.skipif(not is_docker_available(), reason="Docker is not available or not running so database reader cannot be tested")
def test_add_database_no_schema_writer(execution_location):
    ensure_password_is_available()
    graph = create_graph(execution_location=execution_location)
    add_manual_input(graph, data=[{'name': 'eduward'}, {'name': 'edward'}, {'name': 'courtney'}])
    add_node_promise_on_type(graph, 'database_writer', 2)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)
    # Ensure the database connection is stored
    database_connection = input_schema.FullDatabaseConnection(database_type='postgresql',
                                                              username='testuser',
                                                              password_ref='test_database_pw',
                                                              host='localhost',
                                                              port=5433,
                                                              database='testdb',
                                                              password='testpass',
                                                              connection_name="database_test_connection")
    db_connection = get_local_database_connection('database_test_connection', 1)
    if db_connection is None:
        with get_db_context() as db:
            store_database_connection(db, connection=database_connection, user_id=1)

    database_write_settings = input_schema.DatabaseWriteSettings(database_connection_name='database_test_connection',
                                                                 table_name='test_table',
                                                                 connection_mode='reference', if_exists='replace'
                                                                 )

    node_database_writer = input_schema.NodeDatabaseWriter(database_write_settings=database_write_settings, node_id=2,
                                                           flow_id=1,
                                                           user_id=1)
    graph.add_database_writer(node_database_writer)
    node = graph.get_node(2)
    assert node.name == 'database_writer', 'Node name should be database_reader'
    _ = node.schema
    assert node.schema == graph.get_node(1).schema, 'Schema should be the same as the input'
    run_info = graph.run_graph()
    assert run_info.success, 'Run should be successful'
    lf = node.get_resulting_data()
    assert lf.count() > 0, 'Should be able to get data frame after running'


def test_empty_manual_input_should_run(execution_location):
    graph = get_group_by_flow(execution_location=execution_location) # create a random graph with working stuff in it
    r = graph.run_graph()
    if not r.success:
        raise 'Cannot start the test'
    add_node_promise_for_manual_input(graph, node_id=44)
    try:
        r = graph.run_graph()
        assert r.success, 'Should be able to run even with empty manual input'
    except:
        raise ValueError('Should be able to run empty manual input')


@pytest.mark.skipif(not is_docker_available(), reason="Docker is not available or not running so cloud reader cannot be tested")
def test_cloud_reader(flow_logger):
    conn = ensure_cloud_storage_connection_is_available_and_get_connection()
    read_settings = cloud_ss.CloudStorageReadSettings(
        resource_path="s3://test-bucket/single-file-parquet/data.parquet",
        file_format="parquet",
        scan_mode="single_file",
        connection_name=conn.connection_name
    )
    graph = create_graph()
    node_settings = input_schema.NodeCloudStorageReader(flow_id=graph.flow_id, node_id=1, user_id=1,
                                                        cloud_storage_settings=read_settings)
    graph.add_cloud_storage_reader(node_settings)
    assert graph.get_node(1) is not None, 'Node should be added to the graph'
    node = graph.get_node(1)
    try:
        with use_context(graph.execution_context):
            node.execute_node(node_logger=flow_logger.get_node_logger(1))
    except Exception as e:
        flow_logger.error(f"Error executing cloud storage read node: {str(e)}")
        raise ValueError(f"Error executing cloud storage read node: {str(e)}")
    assert not node.needs_run(False), 'Node should not need to run after execution'
    assert node.get_resulting_data().number_of_records == 100_000, 'Should have read 100000 records from the cloud storage'
    assert len(node.schema) == 4, 'Should have 4 columns in the schema'


@pytest.mark.skipif(not is_docker_available(), reason="Docker is not available or not running so cloud writer cannot be tested")
def test_schema_callback_cloud_read(flow_logger):
    # Validate that when the node is added, the schema is being calculated in a separate thread, so that the user has
    # the least amount of waiting time.

    conn = ensure_cloud_storage_connection_is_available_and_get_connection()  # Just store it so you can
    read_settings = cloud_ss.CloudStorageReadSettings(
        resource_path="s3://test-bucket/single-file-parquet/data.parquet",
        file_format="parquet",
        scan_mode="single_file",
        connection_name=conn.connection_name
    )
    graph = create_graph()
    node_settings = input_schema.NodeCloudStorageReader(flow_id=graph.flow_id, node_id=1, user_id=1,
                                                        cloud_storage_settings=read_settings)
    graph.add_cloud_storage_reader(node_settings)
    node = graph.get_node(1)
    assert node.schema_callback._future is not None, 'Schema callback future should be set'
    assert len(node.schema_callback()) == 4, 'Schema should have 4 columns'
    original_schema_callback = id(node.schema_callback)
    graph.add_cloud_storage_reader(node_settings)
    new_schema_callback = id(node.schema_callback)
    assert new_schema_callback == original_schema_callback, 'Schema callback future should not be set again'
    node.get_table_example(True)


@pytest.mark.skipif(not is_docker_available(), reason="Docker is not available or not running so cloud reader cannot be tested")
def test_schema_callback_cloud_read_adls(flow_logger):
    # Validate schema callback with ADLS (Azurite) cloud storage reader
    conn = ensure_adls_cloud_storage_connection_is_available_and_get_connection()
    read_settings = cloud_ss.CloudStorageReadSettings(
        resource_path="az://test-container/single-file-parquet/data.parquet",
        file_format="parquet",
        scan_mode="single_file",
        connection_name=conn.connection_name
    )
    graph = create_graph()
    node_settings = input_schema.NodeCloudStorageReader(flow_id=graph.flow_id, node_id=1, user_id=1,
                                                        cloud_storage_settings=read_settings)
    graph.add_cloud_storage_reader(node_settings)
    node = graph.get_node(1)
    assert node.schema_callback._future is not None, 'Schema callback future should be set'
    assert len(node.schema_callback()) == 4, 'Schema should have 4 columns'
    original_schema_callback = id(node.schema_callback)
    graph.add_cloud_storage_reader(node_settings)
    new_schema_callback = id(node.schema_callback)
    assert new_schema_callback == original_schema_callback, 'Schema callback future should not be set again'
    node.get_table_example(True)


@pytest.mark.skipif(not is_docker_available(), reason="Docker is not available or not running so cloud reader cannot be tested")
def test_schema_callback_cloud_read_gcs(flow_logger):
    # Validate schema callback with GCS (fake-gcs-server) cloud storage reader
    conn = ensure_gcs_cloud_storage_connection_is_available_and_get_connection()
    read_settings = cloud_ss.CloudStorageReadSettings(
        resource_path="gs://test-bucket/single-file-parquet/data.parquet",
        file_format="parquet",
        scan_mode="single_file",
        connection_name=conn.connection_name
    )
    graph = create_graph()
    node_settings = input_schema.NodeCloudStorageReader(flow_id=graph.flow_id, node_id=1, user_id=1,
                                                        cloud_storage_settings=read_settings)
    graph.add_cloud_storage_reader(node_settings)
    node = graph.get_node(1)
    assert node.schema_callback._future is not None, 'Schema callback future should be set'
    assert len(node.schema_callback()) == 4, 'Schema should have 4 columns'
    original_schema_callback = id(node.schema_callback)
    graph.add_cloud_storage_reader(node_settings)
    new_schema_callback = id(node.schema_callback)
    assert new_schema_callback == original_schema_callback, 'Schema callback future should not be set again'
    node.get_table_example(True)


@pytest.mark.skipif(not is_docker_available(), reason="Docker is not available or not running so cloud writer cannot be tested")
def test_add_cloud_writer(flow_logger, execution_location):
    conn = ensure_cloud_storage_connection_is_available_and_get_connection()  # Just store it so you can
    read_settings = cloud_ss.CloudStorageWriteSettings(
        resource_path="s3://flowfile-test/flow_graph_data.parquet",
        file_format="parquet",
        connection_name=conn.connection_name
    )
    graph = create_graph(execution_location=execution_location)
    add_manual_input(graph, data=[{'name': 'eduward', 'city': "a"},
                                  {'name': 'edward', 'city': "a"},
                                  {'name': 'courtney', 'city': "a"}])
    node_settings = input_schema.NodeCloudStorageWriter(flow_id=graph.flow_id, node_id=2, user_id=1,
                                                        cloud_storage_settings=read_settings,)
    graph.add_cloud_storage_writer(node_settings)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)
    node = graph.get_node(2)
    original_method = node._predicted_data_getter

    call_count = {'count': 0}
    def tracking_method(*args, **kwargs):
        call_count['count'] += 1
        return original_method(*args, **kwargs)

    node._predicted_data_getter = tracking_method

    predicted_schema = node.schema
    assert len(predicted_schema) == 2, 'Should have 2 columns in the schema'
    assert call_count['count'] == 0, 'Predicted data getter should not be called when getting schema'

    result = graph.run_graph()
    handle_run_info(result)


@pytest.mark.skipif(not is_docker_available(), reason="Docker is not available or not running so cloud writer cannot be tested")
def test_add_cloud_writer_adls(flow_logger, execution_location):
    conn = ensure_adls_cloud_storage_connection_is_available_and_get_connection()
    write_settings = cloud_ss.CloudStorageWriteSettings(
        resource_path="az://flowfile-test/flow_graph_data.parquet",
        file_format="parquet",
        connection_name=conn.connection_name,
    )
    graph = create_graph(execution_location=execution_location)
    add_manual_input(graph, data=[{"name": "eduward", "city": "a"},
                                  {"name": "edward", "city": "a"},
                                  {"name": "courtney", "city": "a"}])
    node_settings = input_schema.NodeCloudStorageWriter(flow_id=graph.flow_id, node_id=2, user_id=1,
                                                        cloud_storage_settings=write_settings)
    graph.add_cloud_storage_writer(node_settings)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)
    result = graph.run_graph()
    handle_run_info(result)


@pytest.mark.skipif(not is_docker_available(), reason="Docker is not available or not running so cloud writer cannot be tested")
def test_add_cloud_writer_gcs(flow_logger, execution_location):
    conn = ensure_gcs_cloud_storage_connection_is_available_and_get_connection()
    write_settings = cloud_ss.CloudStorageWriteSettings(
        resource_path="gs://flowfile-test/flow_graph_data.parquet",
        file_format="parquet",
        connection_name=conn.connection_name,
    )
    graph = create_graph(execution_location=execution_location)
    add_manual_input(graph, data=[{"name": "eduward", "city": "a"},
                                  {"name": "edward", "city": "a"},
                                  {"name": "courtney", "city": "a"}])
    node_settings = input_schema.NodeCloudStorageWriter(flow_id=graph.flow_id, node_id=2, user_id=1,
                                                        cloud_storage_settings=write_settings)
    graph.add_cloud_storage_writer(node_settings)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    add_connection(graph, connection)
    result = graph.run_graph()
    handle_run_info(result)


@pytest.mark.skipif(not is_docker_available(), reason="Docker is not available or not running so database reader cannot be tested")
def test_complex_cloud_write_scenario(execution_location):
    from uuid import uuid4

    from test_utils.s3.fixtures import get_minio_client

    ensure_cloud_storage_connection_is_available_and_get_connection()
    handler = FlowfileHandler()
    flow_id = handler.import_flow(find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/test_cloud_local.flowfile")
    graph = handler.get_flow(flow_id)
    graph.flow_settings.execution_location = execution_location
    # The fixture's writer targets s3://sample-data/output.parquet, which is shared seed data: write elsewhere.
    prefix = f"complex_cloud_write_{uuid4().hex[:8]}"
    writer = next(node for node in graph.nodes if node.node_type == "cloud_storage_writer")
    writer_settings = writer.setting_input.model_copy(deep=True)
    writer_settings.cloud_storage_settings.resource_path = f"s3://flowfile-test/{prefix}/output.parquet"
    graph.add_cloud_storage_writer(writer_settings)
    s3_client = get_minio_client()
    try:
        node = graph.get_node(3)
        example_data = node.get_table_example(True)
        assert example_data.number_of_columns == 4
        run_info = graph.run_graph()
        handle_run_info(run_info)
        assert s3_client.head_object(Bucket="flowfile-test", Key=f"{prefix}/output.parquet")["ContentLength"] > 0
    finally:
        listed = s3_client.list_objects_v2(Bucket="flowfile-test", Prefix=f"{prefix}/")
        keys = [{"Key": obj["Key"]} for obj in listed.get("Contents", [])]
        if keys:
            s3_client.delete_objects(Bucket="flowfile-test", Delete={"Objects": keys})


def test_no_re_calculate_example_data_after_change_no_run():
    graph = get_dependency_example()
    graph.flow_settings.execution_location = "local"
    graph.run_graph()
    graph.add_formula(
        input_schema.NodeFormula(
            flow_id=1,
            node_id=3,
            function=transform_schema.FunctionInput(transform_schema.FieldInput(name="titleCity"),
                                                    function="titlecase([city])"),
        )
    )
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(from_id=1, to_id=3))
    graph.run_graph()

    first_data = [row["titleCity"] for row in graph.get_node_data(3, True).main_output.data]
    assert len(first_data) > 0, 'Data should be present'
    graph.add_formula(
        input_schema.NodeFormula(
            flow_id=1,
            node_id=3,
            function=transform_schema.FunctionInput(transform_schema.FieldInput(name="titleCity"),
                                                    function="lowercase([city])"),
        )
    )
    after_change_data_before_run = [row["titleCity"] for row in graph.get_node_data(3, True).main_output.data]

    assert after_change_data_before_run == first_data, 'Data should be the same after change without run'
    assert not graph.get_node(3).node_stats.has_run_with_current_setup
    assert graph.get_node(3).node_stats.has_completed_last_run
    graph.run_graph()
    assert graph.get_node(3).node_stats.has_run_with_current_setup
    after_change_data_after_run = [row["titleCity"] for row in graph.get_node_data(3, True).main_output.data]

    assert after_change_data_after_run != first_data, 'Data should be different after run'


def test_add_fuzzy_match_only_local():
    graph = create_graph()
    graph.flow_settings.execution_location = "local"
    input_data = [{'name': 'eduward'},
                  {'name': 'edward'},
                  {'name': 'courtney'}]
    add_manual_input(graph, data=input_data)
    add_node_promise_on_type(graph, 'fuzzy_match', 2)
    left_connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    right_connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    right_connection.input_connection.connection_class = 'input-1'
    add_connection(graph, left_connection)
    add_connection(graph, right_connection)
    data = {'flow_id': 1, 'node_id': 2, 'cache_results': False, 'join_input':
        {'join_mapping': [{'left_col': 'name', 'right_col': 'name', 'threshold_score': 75, 'fuzzy_type': 'levenshtein',
                           'valid': True}],
         'left_select': {'renames': [{'old_name': 'name', 'new_name': 'name', 'join_key': True, }]},
         'right_select': {'renames': [{'old_name': 'name', 'new_name': 'name', 'join_key': True, }]},
         'how': 'inner'}, 'auto_keep_all': True, 'auto_keep_right': True, 'auto_keep_left': True}
    graph.add_fuzzy_match(input_schema.NodeFuzzyMatch(**data))
    run_info = graph.run_graph()
    handle_run_info(run_info)
    output_data = graph.get_node(2).get_resulting_data()
    expected_data = FlowDataEngine(
        {'name': ['courtney', 'eduward', 'edward', 'eduward', 'edward'],
         'name_right': ['courtney', 'edward', 'edward', 'eduward', 'eduward'],
         'name_vs_name_right_levenshtein': [1.0, 0.8571428571428572, 1.0, 1.0, 0.8571428571428572]}
    )
    output_data.assert_equal(expected_data)


def test_changes_execution_mode(flow_logger):
    settings = {
        'flow_id': 1,
        'node_id': 1,
        'cache_results': True,
        'pos_x': 304.8727272727273,
        'pos_y': 549.5272727272727,
        'is_setup': True,
        'description': 'Test csv',
        'received_file': {
            'id': None,
            'name': 'fake_data.csv',
            'path': 'flowfile_core/tests/support_files/data/fake_data.csv',
            'directory': None,
            'analysis_file_available': False,
            'status': None,
            'file_type': 'csv',
            'fields': [],
            'table_settings': {
                'file_type': 'csv',
                'reference': '',
                'starting_from_line': 0,
                'delimiter': ',',
                'has_headers': True,
                'encoding': 'utf-8',
                'parquet_ref': None,
                'row_delimiter': '',
                'quote_char': '',
                'infer_schema_length': 20000,
                'truncate_ragged_lines': False,
                'ignore_errors': False
            }
        }
    }
    graph = create_graph(execution_location='remote')
    flow_logger.warning(str(graph))
    add_node_promise_on_type(graph, 'read', 1)
    input_file = input_schema.NodeRead(**settings)
    graph.add_read(input_file)
    run_info = graph.run_graph()
    handle_run_info(run_info)
    graph.add_select(select_settings=input_schema.NodeSelect(flow_id=1, node_id=2,
                                                             select_input=[transform_schema.SelectInput("City")],
                                                             keep_missing=True))
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))
    explain_node_2 = graph.get_node(2).get_resulting_data().data_frame.explain()
    assert "flowfile_core/tests/support_files/data/fake_data.csv" not in explain_node_2
    graph.execution_location = "local"

    explain_node_2 = graph.get_node(2).get_resulting_data().data_frame.explain()
    # now it should read from the actual source, since we do not cache the data with the external worker

    assert "flowfile_core/tests/support_files/data/fake_data.csv" in explain_node_2


def test_fuzzy_match_schema_predict(flow_logger, execution_location):
    graph = create_graph(execution_location=execution_location)
    input_data = [{'name': 'eduward'},
                  {'name': 'edward'},
                  {'name': 'courtney'}]
    add_manual_input(graph, data=input_data)
    add_node_promise_on_type(graph, 'fuzzy_match', 2)
    left_connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    right_connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    right_connection.input_connection.connection_class = 'input-1'
    add_connection(graph, left_connection)
    add_connection(graph, right_connection)
    data = {'flow_id': 1, 'node_id': 2, 'cache_results': False, 'join_input':
        {'join_mapping': [{'left_col': 'name', 'right_col': 'name', 'threshold_score': 75, 'fuzzy_type': 'levenshtein',
                           'valid': True}],
         'left_select': {'renames': [{'old_name': 'name', 'new_name': 'name', 'join_key': True, }]},
         'right_select': {'renames': [{'old_name': 'name', 'new_name': 'name', 'join_key': True, }]},
         'how': 'inner'}, 'auto_keep_all': True, 'auto_keep_right': True, 'auto_keep_left': True}
    graph.add_fuzzy_match(input_schema.NodeFuzzyMatch(**data))
    node = graph.get_node(2)
    org_func = node._function

    def test_func(*args, **kwargs):
        raise ValueError('This is a test error')
    node._function = test_func
    predicted_data = node.get_predicted_resulting_data()
    assert predicted_data.columns == ['name', 'name_right', 'name_vs_name_right_levenshtein']
    input_data = [{'name': 'eduward', 'other_field': 'test'},
                  {'name': 'edward'},
                  {'name': 'courtney'}]
    add_manual_input(graph, data=input_data)
    sleep(0.1)
    predicted_data = node.get_predicted_resulting_data()  # Gives none because the schema predict is programmed to run only once.
    flow_logger.info("This is the test")
    flow_logger.info(str(len(predicted_data.columns)))
    flow_logger.warning(str(predicted_data.collect()))
    assert len(predicted_data.columns) == 5
    node._function = org_func
    result = node.get_resulting_data()
    assert result.columns == predicted_data.columns


def test_fuzzy_match_schema_predict_no_selection(flow_logger, execution_location):
    graph = create_graph(execution_location=execution_location)
    input_data = [{'name': 'eduward'},
                  {'name': 'edward'},
                  {'name': 'courtney'}]
    add_manual_input(graph, data=input_data)
    add_node_promise_on_type(graph, 'fuzzy_match', 2)
    left_connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    right_connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    right_connection.input_connection.connection_class = 'input-1'
    add_connection(graph, left_connection)
    add_connection(graph, right_connection)
    data = {'flow_id': 1, 'node_id': 2, 'cache_results': False, 'join_input':
        {'join_mapping': [{'left_col': 'name', 'right_col': 'name', 'threshold_score': 75, 'fuzzy_type': 'levenshtein',
                           'valid': True}],
         'left_select': {'renames': [{'old_name': 'name', 'new_name': 'name', 'join_key': True, 'keep': False }]},
         'right_select': {'renames': [{'old_name': 'name', 'new_name': 'name', 'join_key': True, 'keep': False }]},
         'how': 'inner'}, 'auto_keep_all': True, 'auto_keep_right': True, 'auto_keep_left': True}
    graph.add_fuzzy_match(input_schema.NodeFuzzyMatch(**data))
    node = graph.get_node(2)

    predicted_data = node.get_predicted_resulting_data()

    result = node.get_resulting_data()
    assert result.columns == predicted_data.columns


# Local-only: the assertions about Performance mode "no data available" and
# "no run with current setup" rely on how Performance mode caches data
# in-process. In remote mode the formula node runs as LOCAL_WITH_SAMPLING
# which populates has_run_with_current_setup, invalidating the test's
# assertions. (Before parameterization this test was hardcoded to local.)
def test_no_data_available_performance_with_cache():

    graph = get_dependency_example(execution_location="local")
    graph.flow_settings.execution_mode = "Performance"
    graph.run_graph()
    graph.add_formula(
        input_schema.NodeFormula(
            flow_id=1,
            node_id=3,
            function=transform_schema.FunctionInput(transform_schema.FieldInput(name="titleCity"),
                                                    function="titlecase([city])"),
        )
    )
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(from_id=1, to_id=3))

    node = graph.get_node(3)
    first_table_example = node.get_table_example(True)
    assert len(first_table_example.data) == 0, 'Since running in performance mode there is no data expected'
    assert not first_table_example.has_example_data, \
        'Since performance mode does not trigger explicit run of the example data, it should not have example data'
    assert not first_table_example.has_run_with_current_setup, "There should be no run with current setup"

    data=graph.trigger_fetch_node(3)
    graph.get_run_info()
    after_fetch_table_example = node.get_table_example(True)
    assert len(after_fetch_table_example.data) > 0, "There should be data after fetch operation"
    assert after_fetch_table_example.has_example_data, "There should be example data after fetch operation"
    assert after_fetch_table_example.has_run_with_current_setup, "There should be a run with current setup after fetch operation"
    after_fetch_data = [row["titleCity"] for row in after_fetch_table_example.data]

    graph.add_formula(
        input_schema.NodeFormula(
            flow_id=1,
            node_id=3,
            function=transform_schema.FunctionInput(transform_schema.FieldInput(name="titleCity"),
                                                    function="lowercase([city])"),
        )
    )

    after_change_before_run_table_example = node.get_table_example(True)
    assert len(after_change_before_run_table_example.data) > 0, "There should be data after fetch operation"
    assert after_change_before_run_table_example.has_example_data, "There should be example data after fetch operation"
    assert not after_change_before_run_table_example.has_run_with_current_setup, "After change there should be no run with current setup"
    after_fetch_after_change_data = [row["titleCity"] for row in after_change_before_run_table_example.data]
    assert after_fetch_data == after_fetch_after_change_data, 'Data should be the same after change without run'
    graph.run_graph()
    after_change_after_run_table_example = node.get_table_example(True)
    assert len(after_change_after_run_table_example.data) == 0, 'Since running in performance mode there is no data expected'
    assert not after_change_after_run_table_example.has_example_data, \
        'Since performance mode does not trigger explicit run of the example data, it should not have example data'
    assert after_change_after_run_table_example.has_run_with_current_setup, \
        "A Performance run marks the node as run with its current setup, in both execution locations"

    graph.trigger_fetch_node(3)
    after_change_and_fetch_table_example = node.get_table_example(True)
    assert len(after_change_and_fetch_table_example.data) > 0, "There should be data after fetch operation"
    assert after_change_and_fetch_table_example.has_example_data, "There should be example data after fetch operation"
    assert after_change_and_fetch_table_example.has_run_with_current_setup, \
        "There should be a run with current setup after fetch operation"
    after_second_fetch_data = [row["titleCity"] for row in after_change_and_fetch_table_example.data]

    assert after_second_fetch_data != after_fetch_data, 'Data should be different after run'

    graph.run_graph()

    graph.trigger_fetch_node(3)


def test_fetch_after_run_performance(execution_location):
    graph = get_dependency_example(execution_location=execution_location)
    graph.flow_settings.execution_mode = "Performance"
    graph.add_formula(
        input_schema.NodeFormula(
            flow_id=1,
            node_id=3,
            function=transform_schema.FunctionInput(transform_schema.FieldInput(name="titleCity"),
                                                    function="titlecase([city])"),
        )
    )
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(from_id=1, to_id=3))
    graph.run_graph()
    graph.trigger_fetch_node(3)

    node = graph.get_node(3)
    example_data = node.get_table_example(True)
    assert len(example_data.data) > 0, "There should be data after fetch operation"


def test_fetch_before_run_debug(execution_location):
    """
    Test scenario in which the graph is set to debug mode, and a node is fetched before run, and afterwards,
    without changes to the node, the graph is run. The data should still be available after the run.
    """
    graph = get_dependency_example(execution_location=execution_location)
    graph.flow_settings.execution_mode = "Development"
    graph.add_formula(
        input_schema.NodeFormula(
            flow_id=1,
            node_id=3,
            function=transform_schema.FunctionInput(transform_schema.FieldInput(name="titleCity"),
                                                    function="titlecase([city])"),
        )
    )
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(from_id=1, to_id=3))

    graph.trigger_fetch_node(3)
    node = graph.get_node(3)
    example_data_before_run = node.get_table_example(True)

    assert len(example_data_before_run.data) > 0, "There should be data after fetch operation"
    graph.run_graph()
    example_data_after_run = node.get_table_example(True).data

    assert len(example_data_after_run) > 0, "There should be data after fetch operation"


# FlowGraph — ArtifactContext integration


class TestFlowGraphArtifactContext:
    """Tests for ArtifactContext integration on FlowGraph."""

    def test_flowgraph_has_artifact_context(self):
        """FlowGraph initializes with an ArtifactContext."""
        from flowfile_core.flowfile.artifacts import ArtifactContext

        graph = create_graph()
        assert hasattr(graph, "artifact_context")
        assert isinstance(graph.artifact_context, ArtifactContext)

    def test_get_upstream_node_ids_direct(self):
        """Returns direct upstream dependencies."""
        data = [{"a": 1}]
        graph = create_graph()
        add_manual_input(graph, data, node_id=1)
        node_promise = input_schema.NodePromise(flow_id=1, node_id=2, node_type="sample")
        graph.add_node_promise(node_promise)
        graph.add_sample(input_schema.NodeSample(flow_id=1, node_id=2, depending_on_id=1))
        add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))

        upstream = graph._get_upstream_node_ids(2)
        assert 1 in upstream

    def test_get_upstream_node_ids_transitive(self):
        """Returns transitive upstream dependencies (1 -> 2 -> 3)."""
        data = [{"a": 1}]
        graph = create_graph()
        add_manual_input(graph, data, node_id=1)

        node_promise_2 = input_schema.NodePromise(flow_id=1, node_id=2, node_type="sample")
        graph.add_node_promise(node_promise_2)
        graph.add_sample(input_schema.NodeSample(flow_id=1, node_id=2, depending_on_id=1))
        add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))

        node_promise_3 = input_schema.NodePromise(flow_id=1, node_id=3, node_type="sample")
        graph.add_node_promise(node_promise_3)
        graph.add_sample(input_schema.NodeSample(flow_id=1, node_id=3, depending_on_id=2))
        add_connection(graph, input_schema.NodeConnection.create_from_simple_input(2, 3))

        upstream = graph._get_upstream_node_ids(3)
        assert 1 in upstream
        assert 2 in upstream

    def test_get_upstream_node_ids_unknown_returns_empty(self):
        """Unknown node returns empty list."""
        graph = create_graph()
        assert graph._get_upstream_node_ids(999) == []

    def test_get_required_kernel_ids_no_python_nodes(self):
        """Returns empty set when no python_script nodes exist."""
        data = [{"a": 1}]
        graph = create_graph()
        add_manual_input(graph, data, node_id=1)
        assert graph._get_required_kernel_ids() == set()

    def test_get_required_kernel_ids_with_python_nodes(self):
        """Returns kernel IDs from python_script nodes."""
        data = [{"a": 1}]
        graph = create_graph()
        add_manual_input(graph, data, node_id=1)

        node_promise = input_schema.NodePromise(flow_id=1, node_id=2, node_type="python_script")
        graph.add_node_promise(node_promise)
        graph.add_python_script(
            input_schema.NodePythonScript(
                flow_id=1,
                node_id=2,
                depending_on_id=1,
                python_script_input=input_schema.PythonScriptInput(
                    code='print("hi")',
                    kernel_id="ml_kernel",
                ),
            )
        )
        add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))

        assert "ml_kernel" in graph._get_required_kernel_ids()

    def test_run_graph_clears_artifact_context(self):
        """Artifact context is cleared at flow start."""
        data = [{"a": 1}]
        graph = create_graph()
        add_manual_input(graph, data, node_id=1)

        graph.artifact_context.record_published(99, "test", [{"name": "old"}])
        assert len(graph.artifact_context.get_published_by_node(99)) == 1

        graph.run_graph()

        assert graph.artifact_context.get_published_by_node(99) == []


# Parametrized local/remote execution tests


@pytest.mark.skipif(
    not is_docker_available(),
    reason="Docker is not available or not running so database reader cannot be tested",
)
class TestDatabaseReaderExecution:
    """Test database_reader in both local and remote execution modes."""

    def test_database_reader(self, execution_location):
        ensure_password_is_available()
        graph = create_graph(execution_location=execution_location)
        add_node_promise_on_type(graph, "database_reader", 1)
        database_connection = input_schema.DatabaseConnection(
            database_type="postgresql",
            username="testuser",
            password_ref="test_database_pw",
            host="localhost",
            port=5433,
            database="testdb",
        )
        database_settings = input_schema.DatabaseSettings(
            database_connection=database_connection,
            schema_name="public",
            table_name="movies",
        )
        node_database_reader = input_schema.NodeDatabaseReader(
            database_settings=database_settings,
            node_id=1,
            flow_id=1,
            user_id=1,
        )
        graph.add_database_reader(node_database_reader)
        node = graph.get_node(1)
        assert node.name == "database_reader"
        predicted_schema = node.get_predicted_schema()
        assert len(predicted_schema) == 20
        run_info = graph.run_graph()
        handle_run_info(run_info)
        lf = node.get_resulting_data()
        assert lf.count() > 0


class TestOutputExecution:
    """Test output node (CSV/Excel/Parquet write) in both local and remote execution modes."""

    @staticmethod
    def _build_output_graph(tmp_dir: str, file_name: str, file_type: str,
                            execution_location: str, write_mode: str = "overwrite",
                            sheet_name: str | None = None, compression: str | None = None):
        table_settings = {
            "file_type": file_type,
            "delimiter": ",",
            "encoding": "utf-8",
        }
        if file_type == "excel":
            table_settings["sheet_name"] = sheet_name or "Sheet1"
        if compression is not None:
            table_settings["compression"] = compression
        settings = {
            "flow_id": 1,
            "node_id": 2,
            "cache_results": False,
            "pos_x": 0,
            "pos_y": 0,
            "is_setup": True,
            "description": "",
            "output_settings": {
                "name": file_name,
                "directory": tmp_dir,
                "file_type": file_type,
                "fields": [],
                "write_mode": write_mode,
                "table_settings": table_settings,
            },
        }
        graph = create_graph(execution_location=execution_location)
        add_manual_input(
            graph, data=[{"name": "eduward"}, {"name": "edward"}, {"name": "courtney"}]
        )
        add_node_promise_on_type(graph, "output", 2)
        output_file = input_schema.NodeOutput(**settings)
        connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
        add_connection(graph, connection)
        graph.add_output(output_file)
        return graph

    def test_write_csv(self, execution_location):
        with tempfile.TemporaryDirectory() as tmp_dir:
            graph = self._build_output_graph(
                tmp_dir, "output_data.csv", "csv", execution_location
            )
            run_info = graph.run_graph()
            handle_run_info(run_info)
            output_path = os.path.join(tmp_dir, "output_data.csv")
            assert os.path.exists(output_path), f"Output file not created at {output_path}"

    def test_write_csv_with_eager_dataframe(self, execution_location):
        """Force the output node's input data to be an eager DataFrame (not lazy)
        so the csv write falls back to `DataFrame.write_csv` instead of `sink_csv`.

        This exercises the fallback path in `local_write_output`, which hits a
        different Polars API than the sink_csv path."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            graph = self._build_output_graph(
                tmp_dir, "output_eager.csv", "csv", execution_location
            )
            # Run the upstream chain first so node 1 has resulting data, then
            # force it from lazy → eager so the output node receives a
            # DataFrame rather than a LazyFrame.
            upstream = graph.get_node(1)
            upstream_data = upstream.get_resulting_data()
            upstream_data.lazy = False
            assert not upstream_data.lazy, (
                "precondition: upstream must be eager to exercise the write_csv fallback"
            )
            run_info = graph.run_graph()
            handle_run_info(run_info)
            output_path = os.path.join(tmp_dir, "output_eager.csv")
            assert os.path.exists(output_path), f"Output file not created at {output_path}"

    def test_write_parquet(self, execution_location):
        with tempfile.TemporaryDirectory() as tmp_dir:
            graph = self._build_output_graph(
                tmp_dir, "output_data.parquet", "parquet", execution_location
            )
            run_info = graph.run_graph()
            handle_run_info(run_info)
            output_path = os.path.join(tmp_dir, "output_data.parquet")
            assert os.path.exists(output_path), f"Output file not created at {output_path}"

    def test_write_excel(self, execution_location):
        """Excel has no sink_excel method so local_write_output always falls
        back to collecting into a DataFrame and calling `write_excel`."""
        import fastexcel
        with tempfile.TemporaryDirectory() as tmp_dir:
            graph = self._build_output_graph(
                tmp_dir, "output_data.xlsx", "excel", execution_location,
                sheet_name="Sheet1",
            )
            run_info = graph.run_graph()
            handle_run_info(run_info)
            output_path = os.path.join(tmp_dir, "output_data.xlsx")
            assert os.path.exists(output_path), f"Output file not created at {output_path}"
            assert fastexcel.read_excel(output_path).sheet_names == ["Sheet1"]

    def test_write_excel_update_preserves_existing_sheet(self, execution_location):
        """update must add the target sheet to an existing workbook in both execution modes."""
        import fastexcel
        import polars as pl
        with tempfile.TemporaryDirectory() as tmp_dir:
            output_path = os.path.join(tmp_dir, "book.xlsx")
            pl.DataFrame({"keep": ["a"]}).write_excel(output_path, worksheet="Existing")
            graph = self._build_output_graph(
                tmp_dir, "book.xlsx", "excel", execution_location,
                write_mode="update", sheet_name="New",
            )
            run_info = graph.run_graph()
            handle_run_info(run_info)
            assert fastexcel.read_excel(output_path).sheet_names == ["Existing", "New"]
            assert pl.read_excel(output_path, sheet_name="Existing").to_dicts() == [{"keep": "a"}]
            assert pl.read_excel(output_path, sheet_name="New").shape == (3, 1)

    def test_write_ipc(self, execution_location):
        with tempfile.TemporaryDirectory() as tmp_dir:
            graph = self._build_output_graph(
                tmp_dir, "output_data.arrow", "ipc", execution_location
            )
            run_info = graph.run_graph()
            handle_run_info(run_info)
            output_path = os.path.join(tmp_dir, "output_data.arrow")
            assert os.path.exists(output_path), f"Output file not created at {output_path}"

    def test_write_ndjson(self, execution_location):
        with tempfile.TemporaryDirectory() as tmp_dir:
            graph = self._build_output_graph(
                tmp_dir, "output_data.ndjson", "ndjson", execution_location
            )
            run_info = graph.run_graph()
            handle_run_info(run_info)
            output_path = os.path.join(tmp_dir, "output_data.ndjson")
            assert os.path.exists(output_path), f"Output file not created at {output_path}"

    def test_write_avro(self, execution_location):
        """Avro has no sink_avro method so the write always collects into a
        DataFrame and calls `write_avro` (in the worker when offloaded)."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            graph = self._build_output_graph(
                tmp_dir, "output_data.avro", "avro", execution_location
            )
            run_info = graph.run_graph()
            handle_run_info(run_info)
            output_path = os.path.join(tmp_dir, "output_data.avro")
            assert os.path.exists(output_path), f"Output file not created at {output_path}"

    @pytest.mark.parametrize("file_type,ext,compression", [
        ("parquet", "parquet", "snappy"),
        ("ipc", "arrow", "zstd"),
        ("ndjson", "ndjson", "gzip"),
        ("avro", "avro", "deflate"),
    ])
    def test_write_with_compression(self, file_type, ext, compression, execution_location):
        """Non-default compression must reach the writer (locally and through the
        worker-offload POST) and produce a readable file."""
        import polars as pl
        with tempfile.TemporaryDirectory() as tmp_dir:
            graph = self._build_output_graph(
                tmp_dir, f"compressed.{ext}", file_type, execution_location, compression=compression
            )
            run_info = graph.run_graph()
            handle_run_info(run_info)
            output_path = os.path.join(tmp_dir, f"compressed.{ext}")
            assert os.path.exists(output_path), f"Output file not created at {output_path}"
            assert getattr(pl, f"read_{file_type}")(output_path).shape[0] == 3


class TestLocalWriteOutputUnit:
    """Direct unit tests for `local_write_output` — exercises every branch of
    the write path (sink_* vs fallback to collect().write_*) so that regressions
    in either branch are caught regardless of flow-level data-laziness
    heuristics.

    These tests are local-only by construction: `local_write_output` is the
    local code path, and there's no remote equivalent to parametrize against.
    """

    @pytest.mark.parametrize("shape", ["lazy", "eager"])
    def test_csv(self, shape: str):
        from flowfile_core.flowfile.flow_data_engine import utils
        import polars as pl
        df = pl.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
        data = df.lazy() if shape == "lazy" else df
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = os.path.join(tmp_dir, f"out_{shape}.csv")
            utils.local_write_output(
                data, data_type="csv", path=path, write_mode="overwrite", delimiter=","
            )
            assert os.path.exists(path), f"csv not written for shape={shape}"
            reloaded = pl.read_csv(path)
            assert reloaded.shape == (3, 2)

    @pytest.mark.parametrize("shape", ["lazy", "eager"])
    def test_parquet(self, shape: str):
        from flowfile_core.flowfile.flow_data_engine import utils
        import polars as pl
        df = pl.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
        data = df.lazy() if shape == "lazy" else df
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = os.path.join(tmp_dir, f"out_{shape}.parquet")
            utils.local_write_output(
                data, data_type="parquet", path=path, write_mode="overwrite"
            )
            assert os.path.exists(path), f"parquet not written for shape={shape}"
            reloaded = pl.read_parquet(path)
            assert reloaded.shape == (3, 2)

    @pytest.mark.parametrize("shape", ["lazy", "eager"])
    def test_excel(self, shape: str):
        from flowfile_core.flowfile.flow_data_engine import utils
        import polars as pl
        df = pl.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
        data = df.lazy() if shape == "lazy" else df
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = os.path.join(tmp_dir, f"out_{shape}.xlsx")
            utils.local_write_output(
                data, data_type="excel", path=path, write_mode="overwrite", sheet_name="Sheet1"
            )
            assert os.path.exists(path), f"excel not written for shape={shape}"

    @pytest.mark.parametrize("shape", ["lazy", "eager"])
    def test_excel_update_preserves_other_sheets(self, shape: str):
        """update replaces only the target sheet, leaving every other sheet in the workbook readable."""
        from flowfile_core.flowfile.flow_data_engine import utils
        import fastexcel
        import polars as pl
        df = pl.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
        data = df.lazy() if shape == "lazy" else df
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = os.path.join(tmp_dir, f"book_{shape}.xlsx")
            pl.DataFrame({"keep": ["a"]}).write_excel(path, worksheet="A")
            utils.local_write_output(
                data, data_type="excel", path=path, write_mode="update", sheet_name="B"
            )
            assert fastexcel.read_excel(path).sheet_names == ["A", "B"], f"sheets lost for shape={shape}"
            assert pl.read_excel(path, sheet_name="A").to_dicts() == [{"keep": "a"}]
            assert pl.read_excel(path, sheet_name="B").shape == (3, 2)

    def test_excel_create_raises_when_file_exists(self):
        """create over an existing workbook raises instead of silently no-opping, and touches no byte."""
        from flowfile_core.flowfile.flow_data_engine import utils
        import polars as pl
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = os.path.join(tmp_dir, "book.xlsx")
            pl.DataFrame({"keep": ["a"]}).write_excel(path, worksheet="A")
            before = Path(path).read_bytes()
            with pytest.raises(FileExistsError):
                utils.local_write_output(
                    pl.DataFrame({"a": [1]}), data_type="excel", path=path,
                    write_mode="create", sheet_name="B",
                )
            assert Path(path).read_bytes() == before

    @pytest.mark.parametrize("shape", ["lazy", "eager"])
    def test_ipc(self, shape: str):
        from flowfile_core.flowfile.flow_data_engine import utils
        import polars as pl
        df = pl.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
        data = df.lazy() if shape == "lazy" else df
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = os.path.join(tmp_dir, f"out_{shape}.arrow")
            utils.local_write_output(data, data_type="ipc", path=path, write_mode="overwrite")
            assert os.path.exists(path), f"ipc not written for shape={shape}"
            assert pl.read_ipc(path).shape == (3, 2)

    @pytest.mark.parametrize("shape", ["lazy", "eager"])
    def test_ndjson(self, shape: str):
        from flowfile_core.flowfile.flow_data_engine import utils
        import polars as pl
        df = pl.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
        data = df.lazy() if shape == "lazy" else df
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = os.path.join(tmp_dir, f"out_{shape}.ndjson")
            utils.local_write_output(data, data_type="ndjson", path=path, write_mode="overwrite")
            assert os.path.exists(path), f"ndjson not written for shape={shape}"
            assert pl.read_ndjson(path).shape == (3, 2)

    @pytest.mark.parametrize("shape", ["lazy", "eager"])
    def test_avro(self, shape: str):
        from flowfile_core.flowfile.flow_data_engine import utils
        import polars as pl
        df = pl.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
        data = df.lazy() if shape == "lazy" else df
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = os.path.join(tmp_dir, f"out_{shape}.avro")
            utils.local_write_output(data, data_type="avro", path=path, write_mode="overwrite")
            assert os.path.exists(path), f"avro not written for shape={shape}"
            assert pl.read_avro(path).shape == (3, 2)


# Multi-output framework + random_split node


def _add_random_split_to_graph(
    graph: FlowGraph,
    splits: list[input_schema.RandomSplitGroup],
    seed: int | None = 42,
    node_id: int = 2,
) -> None:
    """Helper: attach a random_split node to node 1 with the given splits."""
    add_node_promise_on_type(graph, "random_split", node_id)
    add_connection(
        graph,
        input_schema.NodeConnection.create_from_simple_input(1, node_id),
    )
    graph.add_random_split(
        input_schema.NodeRandomSplit(
            flow_id=graph.flow_id,
            node_id=node_id,
            depending_on_id=1,
            splits=splits,
            seed=seed,
        )
    )


def test_random_split_two_groups_exact_counts():
    """80/20 split on a 1000-row input yields 800/200 outputs, accessible by handle."""
    graph = create_graph(execution_location="local")
    add_manual_input(graph, [{"id": i} for i in range(1000)], node_id=1)
    _add_random_split_to_graph(
        graph,
        [
            input_schema.RandomSplitGroup(name="train", percentage=80.0),
            input_schema.RandomSplitGroup(name="test", percentage=20.0),
        ],
    )
    graph.run_graph()
    node = graph.get_node(2)
    train = node.get_output("output-0").collect()
    test = node.get_output("output-1").collect()
    assert len(train) == 800
    assert len(test) == 200
    # Default (handle-less) consumers see the first output.
    assert len(node.get_resulting_data().collect()) == 800


def test_random_split_three_groups():
    """70/15/15 with `validate` partitions cover the full input without overlap."""
    graph = create_graph(execution_location="local")
    add_manual_input(graph, [{"id": i} for i in range(100)], node_id=1)
    _add_random_split_to_graph(
        graph,
        [
            input_schema.RandomSplitGroup(name="train", percentage=70.0),
            input_schema.RandomSplitGroup(name="test", percentage=15.0),
            input_schema.RandomSplitGroup(name="validate", percentage=15.0),
        ],
    )
    graph.run_graph()
    node = graph.get_node(2)
    train = node.get_output("output-0").collect()
    test = node.get_output("output-1").collect()
    validate = node.get_output("output-2").collect()
    assert len(train) + len(test) + len(validate) == 100
    assert len(train) == 70
    # Combined ids cover the input exactly once.
    seen = set(train["id"].to_list()) | set(test["id"].to_list()) | set(validate["id"].to_list())
    assert seen == set(range(100))


def test_random_split_seed_reproducible():
    """Same seed → identical partitions across runs."""
    rows = [{"id": i} for i in range(200)]
    seed = 12345

    def _run() -> list[list[int]]:
        graph = create_graph(execution_location="local")
        add_manual_input(graph, rows, node_id=1)
        _add_random_split_to_graph(
            graph,
            [
                input_schema.RandomSplitGroup(name="a", percentage=50.0),
                input_schema.RandomSplitGroup(name="b", percentage=50.0),
            ],
            seed=seed,
        )
        graph.run_graph()
        node = graph.get_node(2)
        return [
            sorted(node.get_output("output-0").collect()["id"].to_list()),
            sorted(node.get_output("output-1").collect()["id"].to_list()),
        ]

    first = _run()
    second = _run()
    assert first == second


def test_random_split_validation_rejects_bad_percentages():
    """Percentages summing to 99 should fail Pydantic validation."""
    with pytest.raises(Exception):
        input_schema.NodeRandomSplit(
            flow_id=1,
            node_id=2,
            splits=[
                input_schema.RandomSplitGroup(name="train", percentage=80.0),
                input_schema.RandomSplitGroup(name="test", percentage=19.0),
            ],
        )


def test_random_split_validation_rejects_duplicate_names():
    with pytest.raises(Exception):
        input_schema.NodeRandomSplit(
            flow_id=1,
            node_id=2,
            splits=[
                input_schema.RandomSplitGroup(name="x", percentage=50.0),
                input_schema.RandomSplitGroup(name="x", percentage=50.0),
            ],
        )


def test_random_split_downstream_routing():
    """A downstream node connected to output-1 sees only the second partition."""
    graph = create_graph(execution_location="local")
    add_manual_input(graph, [{"id": i} for i in range(100)], node_id=1)
    _add_random_split_to_graph(
        graph,
        [
            input_schema.RandomSplitGroup(name="big", percentage=80.0),
            input_schema.RandomSplitGroup(name="small", percentage=20.0),
        ],
        node_id=2,
    )
    add_node_promise_on_type(graph, "sample", 3)
    # Connect the downstream sample node to output-1 (the "small" partition) of the split node.
    explicit_conn = input_schema.NodeConnection(
        input_connection=input_schema.NodeInputConnection(node_id=3, connection_class="input-0"),
        output_connection=input_schema.NodeOutputConnection(node_id=2, connection_class="output-1"),
    )
    add_connection(graph, explicit_conn)
    graph.add_sample(input_schema.NodeSample(flow_id=1, node_id=3, depending_on_id=2, sample_size=1000))
    graph.run_graph()
    sample_node = graph.get_node(3)
    assert sample_node._input_output_handles[2] == "output-1"
    sampled = sample_node.get_resulting_data().collect()
    # The sample node sees only the small partition (20 rows), not the full input.
    assert len(sampled) == 20


def test_random_split_table_example_per_handle():
    """get_table_example(output_handle=...) returns the sample for that named output."""
    graph = create_graph(execution_location="local")
    add_manual_input(graph, [{"id": i} for i in range(40)], node_id=1)
    _add_random_split_to_graph(
        graph,
        [
            input_schema.RandomSplitGroup(name="big", percentage=75.0),
            input_schema.RandomSplitGroup(name="small", percentage=25.0),
        ],
    )
    graph.run_graph()
    node = graph.get_node(2)
    big_preview = node.get_table_example(True, output_handle="output-0")
    small_preview = node.get_table_example(True, output_handle="output-1")
    big_ids = {row["id"] for row in big_preview.data}
    small_ids = {row["id"] for row in small_preview.data}
    assert len(big_ids) == 30
    assert len(small_ids) == 10
    assert big_ids.isdisjoint(small_ids)


def test_join_result_row_count_is_unknown_not_zero():
    """join() used to stamp number_of_records=0 as a placeholder — the preview
    then reported '0 rows' for every local join result. Unknown must be -1/None."""
    graph = create_graph(execution_location="local")
    add_manual_input(graph, [{"id": i, "name": f"n{i}"} for i in range(5)], node_id=1)
    add_manual_input(graph, [{"id": i, "city": f"c{i}"} for i in range(5)], node_id=2)
    add_node_promise_on_type(graph, "join", 3)
    left_connection = input_schema.NodeConnection.create_from_simple_input(1, 3)
    right_connection = input_schema.NodeConnection.create_from_simple_input(2, 3)
    right_connection.input_connection.connection_class = "input-1"
    add_connection(graph, left_connection)
    add_connection(graph, right_connection)
    graph.add_join(input_schema.NodeJoin(
        flow_id=1,
        node_id=3,
        join_input=transform_schema.JoinInput(
            join_mapping=[transform_schema.JoinMap(left_col="id", right_col="id")],
            left_select=[
                transform_schema.SelectInput(old_name="id", new_name="id", keep=True, join_key=True),
                transform_schema.SelectInput(old_name="name", new_name="name", keep=True),
            ],
            right_select=[
                transform_schema.SelectInput(old_name="id", new_name="id", keep=False, join_key=True),
                transform_schema.SelectInput(old_name="city", new_name="city", keep=True),
            ],
            how="inner",
        ),
        auto_generate_selection=True,
        depending_on_ids=[1, 2],
    ))
    handle_run_info(graph.run_graph())

    node = graph.get_node(3)
    engine = node.results.resulting_data
    assert engine.number_of_records != 0, "0 is a real count, not an unknown placeholder"

    preview = node.get_table_example(include_data=True)
    assert preview.number_of_records in (None, 5), "either honestly unknown or exact"

    stats = node.get_column_stats("id")
    assert stats.number_of_empty_values + stats.number_of_filled_values == 5


def test_random_split_table_example_row_count_per_handle():
    """Small partitions report their exact per-handle count — not the old 999."""
    graph = create_graph(execution_location="local")
    add_manual_input(graph, [{"id": i} for i in range(40)], node_id=1)
    _add_random_split_to_graph(
        graph,
        [
            input_schema.RandomSplitGroup(name="big", percentage=75.0),
            input_schema.RandomSplitGroup(name="small", percentage=25.0),
        ],
    )
    graph.run_graph()
    node = graph.get_node(2)
    assert node.get_table_example(True, output_handle="output-0").number_of_records == 30
    assert node.get_table_example(True, output_handle="output-1").number_of_records == 10


def test_random_split_table_example_row_count_never_sample_capped():
    """A >100-row partition must not report the 100-row preview sample as its total."""
    graph = create_graph(execution_location="local")
    add_manual_input(graph, [{"id": i} for i in range(1000)], node_id=1)
    _add_random_split_to_graph(
        graph,
        [
            input_schema.RandomSplitGroup(name="train", percentage=80.0),
            input_schema.RandomSplitGroup(name="test", percentage=20.0),
        ],
    )
    graph.run_graph()
    preview = graph.get_node(2).get_table_example(True, output_handle="output-0")
    assert preview.number_of_records in (None, 800), "either honestly unknown or exact"
    assert preview.number_of_records not in (100, 999)


def test_random_split_returns_named_outputs():
    """FlowDataEngine.random_split must return a NamedOutputs, not a dict."""
    from flowfile_core.flowfile.flow_node.multi_output import NamedOutputs

    engine = FlowDataEngine([{"id": i} for i in range(20)])
    result = engine.random_split([("train", 50.0), ("test", 50.0)], seed=1)
    assert isinstance(result, NamedOutputs)
    assert result.labels == ["train", "test"]


def test_random_split_remote_offloads_to_worker():
    """A remote flow splits on the worker backend, a local one in core; both give the same counts for a seed."""
    rows = [{"id": i} for i in range(500)]
    seed = 7

    def _run(loc: Literal["local", "remote"]) -> tuple[int, int]:
        graph = create_graph(execution_location=loc)
        add_manual_input(graph, rows, node_id=1)
        _add_random_split_to_graph(
            graph,
            [
                input_schema.RandomSplitGroup(name="train", percentage=70.0),
                input_schema.RandomSplitGroup(name="test", percentage=30.0),
            ],
            seed=seed,
        )
        graph.run_graph()
        node = graph.get_node(2)
        return (
            len(node.get_output("output-0").collect()),
            len(node.get_output("output-1").collect()),
        )

    assert _run("local") == (350, 150)
    assert _run("remote") == (350, 150)


def _install_heterogeneous_multi_output(node):
    """Replace a node's function with one that returns two different schemas per handle.

    Returns the reusable zero-arg callable for schema-callback wiring.
    """
    from flowfile_core.flowfile.flow_data_engine.flow_data_engine import FlowDataEngine
    from flowfile_core.flowfile.flow_node.multi_output import NamedOutputs

    def _multi_fn(_table):
        return NamedOutputs(
            {
                "nums": FlowDataEngine([{"num_col": 1}]),
                "names": FlowDataEngine([{"name_col": "a"}]),
            }
        )

    node._function = _multi_fn
    # reset the cached schema callback so the test reinstalls a fresh one
    node._schema_callback = None
    return lambda: _multi_fn(None)


def test_schema_callback_caches_per_handle_schemas():
    """For a multi-output node function, one schema_callback invocation
    captures every handle's schema on the node."""
    graph = create_graph(execution_location="local")
    add_manual_input(graph, [{"id": 1}], node_id=1)
    _add_random_split_to_graph(
        graph,
        [
            input_schema.RandomSplitGroup(name="a", percentage=50.0),
            input_schema.RandomSplitGroup(name="b", percentage=50.0),
        ],
    )
    node = graph.get_node(2)
    zero_arg = _install_heterogeneous_multi_output(node)

    callback = node.create_schema_callback_from_function(zero_arg)
    default_schema = callback()

    assert set(node._named_schemas.keys()) == {"output-0", "output-1"}
    assert [c.name for c in node._named_schemas["output-0"]] == ["num_col"]
    assert [c.name for c in node._named_schemas["output-1"]] == ["name_col"]
    # The callback's own return still honors the old contract: default handle schema.
    assert [c.name for c in default_schema] == ["num_col"]


def test_schema_for_handle_falls_back_to_default_schema():
    """Single-output nodes have no _named_schemas; schema_for_handle still works."""
    graph = create_graph(execution_location="local")
    add_manual_input(graph, [{"id": 1, "val": "a"}], node_id=1)
    graph.run_graph()
    node = graph.get_node(1)
    # Unknown handle → default schema (the one and only output).
    assert node.schema_for_handle("output-0") == node.schema
    assert node.schema_for_handle("output-42") == node.schema


def test_get_predicted_resulting_data_routes_by_handle():
    """Without full execution, the predicted FlowDataEngine for a handle
    must reflect that handle's schema, not the default one."""
    graph = create_graph(execution_location="local")
    add_manual_input(graph, [{"id": 1}], node_id=1)
    _add_random_split_to_graph(
        graph,
        [
            input_schema.RandomSplitGroup(name="a", percentage=50.0),
            input_schema.RandomSplitGroup(name="b", percentage=50.0),
        ],
    )
    node = graph.get_node(2)
    zero_arg = _install_heterogeneous_multi_output(node)
    node.schema_callback = node.create_schema_callback_from_function(zero_arg)

    default = node.get_predicted_resulting_data("output-0")
    alt = node.get_predicted_resulting_data("output-1")

    assert [c.name for c in default.schema] == ["num_col"]
    assert [c.name for c in alt.schema] == ["name_col"]


def test_downstream_predicted_data_uses_correct_upstream_handle():
    """A downstream node wired to output-1 must predict *its own* resulting
    data from output-1's schema, not output-0's."""
    from flowfile_core.flowfile.flow_data_engine.flow_data_engine import FlowDataEngine
    from flowfile_core.flowfile.flow_node.multi_output import NamedOutputs

    graph = create_graph(execution_location="local")
    add_manual_input(graph, [{"id": 1}], node_id=1)
    _add_random_split_to_graph(
        graph,
        [
            input_schema.RandomSplitGroup(name="a", percentage=50.0),
            input_schema.RandomSplitGroup(name="b", percentage=50.0),
        ],
    )

    # Wire a sample downstream specifically to output-1 (handle routing).
    add_node_promise_on_type(graph, "sample", 3)
    explicit_conn = input_schema.NodeConnection(
        input_connection=input_schema.NodeInputConnection(node_id=3, connection_class="input-0"),
        output_connection=input_schema.NodeOutputConnection(node_id=2, connection_class="output-1"),
    )
    add_connection(graph, explicit_conn)
    graph.add_sample(
        input_schema.NodeSample(flow_id=graph.flow_id, node_id=3, depending_on_id=2, sample_size=10)
    )

    # Swap the random_split node's function for one with heterogeneous output schemas,
    # so output-0 and output-1 have distinguishable schemas.
    upstream = graph.get_node(2)

    def _multi_fn(_table):
        return NamedOutputs(
            {
                "nums": FlowDataEngine([{"num_col": 1}]),
                "names": FlowDataEngine([{"name_col": "a"}]),
            }
        )

    upstream._function = _multi_fn
    upstream._schema_callback = None
    upstream.schema_callback = upstream.create_schema_callback_from_function(lambda: _multi_fn(None))

    downstream = graph.get_node(3)
    predicted = downstream._predicted_data_getter()
    assert predicted is not None
    # Sample is a passthrough on schema — the downstream sees output-1's columns.
    assert [c.name for c in predicted.schema] == ["name_col"]


# Filter node: split_mode (dual pass/fail outputs)


def _add_filter_to_graph(
    graph: FlowGraph,
    advanced_filter: str,
    *,
    split_mode: bool = False,
    node_id: int = 2,
    depends_on: int = 1,
) -> None:
    """Helper: attach a filter node to ``depends_on`` with an advanced predicate."""
    add_node_promise_on_type(graph, "filter", node_id)
    add_connection(
        graph,
        input_schema.NodeConnection.create_from_simple_input(depends_on, node_id),
    )
    graph.add_filter(
        input_schema.NodeFilter(
            flow_id=graph.flow_id,
            node_id=node_id,
            depending_on_id=depends_on,
            filter_input=transform_schema.FilterInput(
                advanced_filter=advanced_filter,
                filter_type="advanced",
            ),
            split_mode=split_mode,
        )
    )


def test_filter_split_mode_partitions_rows():
    """With split_mode on, output-0 has matching rows and output-1 has the rest."""
    graph = create_graph(execution_location="local")
    add_manual_input(graph, [{"id": i} for i in range(10)], node_id=1)
    _add_filter_to_graph(graph, 'pl.col("id") >= 5', split_mode=True)
    graph.run_graph()

    node = graph.get_node(2)
    pass_rows = node.get_output("output-0").collect()
    fail_rows = node.get_output("output-1").collect()
    assert pass_rows["id"].to_list() == [5, 6, 7, 8, 9]
    assert fail_rows["id"].to_list() == [0, 1, 2, 3, 4]
    # Default (handle-less) consumers see the first output (backwards-compat).
    assert node.get_resulting_data().collect()["id"].to_list() == [5, 6, 7, 8, 9]


def test_filter_split_mode_off_is_backwards_compatible():
    """With split_mode off, the filter node behaves as before: single output."""
    graph = create_graph(execution_location="local")
    add_manual_input(graph, [{"id": i} for i in range(10)], node_id=1)
    _add_filter_to_graph(graph, 'pl.col("id") >= 5', split_mode=False)
    graph.run_graph()

    node = graph.get_node(2)
    assert node.get_resulting_data().collect()["id"].to_list() == [5, 6, 7, 8, 9]
    # No named outputs populated on the single-output path.
    assert node._named_outputs == {}


def test_filter_split_mode_toggled_off_drops_stale_named_outputs():
    """Leaving split mode must not keep serving the split-mode outputs to previews/exports."""
    graph = create_graph(execution_location="local")
    add_manual_input(graph, [{"id": i} for i in range(10)], node_id=1)
    _add_filter_to_graph(graph, 'pl.col("id") < 3', split_mode=True)
    graph.run_graph()
    graph.add_filter(
        input_schema.NodeFilter(
            flow_id=graph.flow_id,
            node_id=2,
            depending_on_id=1,
            filter_input=transform_schema.FilterInput(advanced_filter='pl.col("id") > 7', filter_type="advanced"),
            split_mode=False,
        )
    )
    graph.run_graph()

    node = graph.get_node(2)
    assert node._named_outputs == {}
    assert node.get_cached_result().collect()["id"].to_list() == [8, 9]


def test_filter_split_mode_default_is_false():
    """NodeFilter constructed without split_mode defaults to single-output."""
    settings = input_schema.NodeFilter(
        flow_id=1,
        node_id=2,
        filter_input=transform_schema.FilterInput(
            advanced_filter='pl.col("id") > 0', filter_type="advanced"
        ),
    )
    assert settings.split_mode is False


class TestGetCloudConnectionSettings:
    """Resolution contract for get_cloud_connection_settings (no Docker required)."""

    def test_auto_without_connection_falls_back_to_env_vars(self):
        from flowfile_core.flowfile.flow_graph import get_cloud_connection_settings

        conn = get_cloud_connection_settings(connection_name=None, user_id=1, auth_mode="auto")
        assert conn.auth_method == "env_vars"

    def test_env_vars_without_connection_falls_back_to_env_vars(self):
        from flowfile_core.flowfile.flow_graph import get_cloud_connection_settings

        conn = get_cloud_connection_settings(connection_name="", user_id=1, auth_mode="env_vars")
        assert conn.auth_method == "env_vars"

    def test_aws_cli_without_connection_falls_back_to_aws_cli(self):
        from flowfile_core.flowfile.flow_graph import get_cloud_connection_settings

        conn = get_cloud_connection_settings(connection_name=None, user_id=1, auth_mode="aws-cli")
        assert conn.auth_method == "aws-cli"

    def test_missing_named_connection_raises_instead_of_masking(self):
        """A referenced-but-missing connection must error, not silently degrade to env auth."""
        from fastapi import HTTPException

        from flowfile_core.flowfile.flow_graph import get_cloud_connection_settings

        with pytest.raises(HTTPException) as exc_info:
            get_cloud_connection_settings(
                connection_name="does-not-exist-xyz", user_id=1, auth_mode="auto"
            )
        assert exc_info.value.status_code == 400


def _add_basic_filter_to_graph(graph: FlowGraph, field: str, operator: str, value: str, value2: str | None = None):
    add_node_promise_on_type(graph, "filter", 2)
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))
    graph.add_filter(
        input_schema.NodeFilter(
            flow_id=graph.flow_id,
            node_id=2,
            depending_on_id=1,
            filter_input=transform_schema.FilterInput(
                filter_type="basic",
                basic_filter=transform_schema.BasicFilter(field=field, operator=operator, value=value, value2=value2),
            ),
        )
    )


_TEMPORAL_ROWS = [
    {"d": datetime.date(2024, 1, 1), "ts": datetime.datetime(2024, 1, 1, 10, 0, 0)},
    {"d": datetime.date(2024, 6, 1), "ts": datetime.datetime(2024, 6, 1, 12, 0, 0)},
    {"d": datetime.date(2024, 9, 1), "ts": datetime.datetime(2024, 9, 1, 0, 0, 0)},
]


@pytest.mark.parametrize(
    "field,operator,value,value2,expected",
    [
        ("d", "greater_than", "2024-03-01", None, [datetime.date(2024, 6, 1), datetime.date(2024, 9, 1)]),
        ("d", "equals", "2024-06-01", None, [datetime.date(2024, 6, 1)]),
        ("d", "between", "2024-01-01", "2024-06-01", [datetime.date(2024, 1, 1), datetime.date(2024, 6, 1)]),
        ("d", "in", "2024-01-01, 2024-09-01", None, [datetime.date(2024, 1, 1), datetime.date(2024, 9, 1)]),
        ("ts", "greater_than_or_equals", "2024-06-01 12:00:00", None, [datetime.date(2024, 6, 1), datetime.date(2024, 9, 1)]),
        ("ts", "less_than", "2024-06-01", None, [datetime.date(2024, 1, 1)]),
    ],
)
def test_basic_filter_on_temporal_column(field, operator, value, value2, expected):
    """A basic filter on a Date or (parametrized) Datetime column runs instead of raising
    polars' string-vs-temporal comparison error; the value is what the date picker emits."""
    graph = create_graph(execution_location="local")
    add_manual_input(graph, _TEMPORAL_ROWS, node_id=1)
    _add_basic_filter_to_graph(graph, field, operator, value, value2)
    graph.run_graph()
    node = graph.get_node(2)
    assert node.get_resulting_data().collect()["d"].to_list() == expected


def _record_count_and_csv_writer(tmp_dir: str) -> FlowGraph:
    """Manual input (1) feeding a record count (2) and, on a second branch, a csv writer (3)."""
    graph = create_graph(execution_location="local")
    add_manual_input(graph, data=[{"name": "a"}, {"name": "b"}])
    add_node_promise_on_type(graph, "record_count", 2)
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))
    graph.add_record_count(input_schema.NodeRecordCount(flow_id=1, node_id=2))
    add_node_promise_on_type(graph, "output", 3)
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 3))
    output_settings = input_schema.OutputSettings(
        name="out.csv", directory=tmp_dir, file_type="csv", table_settings=input_schema.OutputCsvTable()
    )
    graph.add_output(input_schema.NodeOutput(flow_id=1, node_id=3, output_settings=output_settings))
    return graph


def test_run_graph_restricted_to_node_ids(tmp_path):
    graph = _record_count_and_csv_writer(str(tmp_path))
    source_callbacks = []
    graph.get_node(1)._on_flow_complete = source_callbacks.append

    run_info = graph.run_graph(node_ids=[1, 2])

    handle_run_info(run_info)
    assert (run_info.number_of_nodes, run_info.nodes_completed) == (2, 2)
    assert sorted(result.node_id for result in run_info.node_step_result) == [1, 2]
    assert graph.get_node(2).get_resulting_data().collect()["number_of_records"].to_list() == [2]
    assert not (tmp_path / "out.csv").exists()
    assert source_callbacks == []  # its writer did not run: the callback waits for a run that reaches it

    run_info = graph.run_graph()

    handle_run_info(run_info)
    assert run_info.number_of_nodes == 3
    assert (tmp_path / "out.csv").exists()
    assert source_callbacks == [True]


def test_run_graph_restricted_to_node_ids_fires_callbacks_whose_downstream_ran(tmp_path):
    graph = _record_count_and_csv_writer(str(tmp_path))
    record_count_callbacks, writer_callbacks = [], []
    graph.get_node(2)._on_flow_complete = record_count_callbacks.append
    graph.get_node(3)._on_flow_complete = writer_callbacks.append

    handle_run_info(graph.run_graph(node_ids={1, 2}))

    assert record_count_callbacks == [True]
    assert writer_callbacks == []
    assert graph.get_node(3)._on_flow_complete is not None



def test_run_graph_without_commit_sources_keeps_callbacks_for_the_next_run(tmp_path):
    graph = _record_count_and_csv_writer(str(tmp_path))
    source_callbacks = []
    graph.get_node(1)._on_flow_complete = source_callbacks.append

    handle_run_info(graph.run_graph(commit_sources=False))

    assert (tmp_path / "out.csv").exists()
    assert source_callbacks == []
    assert graph.get_node(1)._on_flow_complete is not None

    handle_run_info(graph.run_graph())

    assert source_callbacks == [True]


def test_run_graph_without_commit_sources_carries_into_a_subflow(monkeypatch):
    """A child flow a ``run_flow`` node runs commits its sources only when the run around it does."""
    from uuid import uuid4

    import flowfile as ff

    catalog = ff.CatalogReference(f"Commit_{uuid4().hex[:8]}", auto_create=True)
    child = ff.create_flow_graph()
    orders = ff.FlowInput("orders", schema={"id": ff.Int64}, flow_graph=child)
    orders.to_flow_output("kept")
    ref = catalog.schema("flows", auto_create=True).register_flow(orders, name=f"child_{uuid4().hex[:8]}")
    graph = ff.RunFlow(ref, orders=ff.from_dict({"id": [1, 2, 3]}))["kept"].flow_graph

    committed: list[int] = []
    original = FlowGraph._run_post_execution_callbacks

    def spy(self, *args, **kwargs):
        committed.append(self._subflow_depth)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(FlowGraph, "_run_post_execution_callbacks", spy)

    handle_run_info(graph.run_graph(commit_sources=False))

    assert committed == [], "neither the parent nor the child it ran committed"

    handle_run_info(graph.run_graph())

    assert committed == [1, 0], "the child committed inside the parent's committing run, then the parent"


def test_a_step_is_named_by_its_type_however_it_was_added():
    graph = create_graph(execution_location="local")
    data = input_schema.RawData.from_pylist([{"city": "Utrecht"}])
    graph.add_manual_input(input_schema.NodeManualInput(flow_id=1, node_id=1, raw_data_format=data))
    add_manual_input(graph, [{"city": "Utrecht"}], node_id=2)

    assert [graph.get_node(i).name for i in (1, 2)] == ["manual_input", "manual_input"]
    names = {row.node_id: row.node_name for row in graph.run_graph().node_step_result}
    assert names == {1: "manual_input", 2: "manual_input"}
