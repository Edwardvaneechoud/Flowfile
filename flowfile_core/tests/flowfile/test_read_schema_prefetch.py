"""Configuring a Read node predicts its columns with the cheap reader, never with a full read of the file.

Opening a flow configures every Read node, and each one starts a background schema prefetch. The files are real
ones under ``tmp_path``; the only patches are recorders that count the full reads and the sampled reads.
"""

import polars as pl
import pytest

from flowfile_core.flowfile.execution.protocol import OperationKind
from flowfile_core.flowfile.flow_data_engine.create import funcs as create_funcs
from flowfile_core.flowfile.flow_graph.builders import io as io_builders
from flowfile_core.flowfile.flow_node.flow_node import FlowNode
from flowfile_core.flowfile.manage.io_flowfile import open_flow
from flowfile_core.schemas import input_schema
from tests.flowfile.test_directory_read import _write_xlsx
from tests.flowfile.test_flowfile import add_node_promise_on_type, create_graph, handle_run_info

ROWS = [{"id": 1, "val": "a"}, {"id": 2, "val": "b"}, {"id": 3, "val": "c"}]


def _excel_table(path, **kwargs) -> input_schema.ReceivedTable:
    return input_schema.ReceivedTable(
        name=path.name,
        path=str(path),
        file_type="excel",
        table_settings=input_schema.InputExcelTable(sheet_name="Sheet1"),
        **kwargs,
    )


def _latin1_csv_table(path) -> input_schema.ReceivedTable:
    return input_schema.ReceivedTable(
        name=path.name, path=str(path), file_type="csv", table_settings=input_schema.InputCsvTable(encoding="latin1")
    )


def _add_read(graph, table: input_schema.ReceivedTable, with_promise: bool = True) -> FlowNode:
    if with_promise:
        add_node_promise_on_type(graph, "read", 1)
    graph.add_read(input_schema.NodeRead(flow_id=graph.flow_id, node_id=1, received_file=table))
    return graph.get_node(1)


@pytest.fixture
def full_reads(monkeypatch) -> list[OperationKind]:
    """Every ``file_read`` a node's function sends to a backend, bound to a node or not."""
    seen: list[OperationKind] = []
    run_operation, run_op = io_builders.run_operation, FlowNode.run_op

    def recording_run_operation(backend, op, payload):
        seen.append(op)
        return run_operation(backend, op, payload)

    def recording_run_op(self, backend, op, payload, *, job_id):
        seen.append(op)
        return run_op(self, backend, op, payload, job_id=job_id)

    monkeypatch.setattr(io_builders, "run_operation", recording_run_operation)
    monkeypatch.setattr(FlowNode, "run_op", recording_run_op)
    return seen


@pytest.fixture
def sampled_reads(monkeypatch) -> list[str]:
    """The file of every sampled openpyxl schema read."""
    seen: list[str] = []
    get_xlsx_schema = io_builders.get_xlsx_schema

    def recording(**kwargs):
        seen.append(kwargs["file_path"])
        return get_xlsx_schema(**kwargs)

    monkeypatch.setattr(io_builders, "get_xlsx_schema", recording)
    return seen


@pytest.mark.parametrize("with_promise", [True, False], ids=["placed first", "added in one step"])
def test_an_excel_read_predicts_its_columns_from_a_sample_and_the_run_reads_the_file_once(
    tmp_path, full_reads, sampled_reads, with_promise
):
    book = tmp_path / "book.xlsx"
    _write_xlsx(book, ROWS)
    graph = create_graph(execution_location="local")

    node = _add_read(graph, _excel_table(book), with_promise)

    assert [column.name for column in node.get_predicted_schema()] == ["id", "val"]
    assert full_reads == []
    assert sampled_reads == [str(book)]

    handle_run_info(graph.run_graph())

    assert full_reads == [OperationKind.file_read]
    assert node.get_resulting_data().collect().height == len(ROWS)


def test_opening_a_flow_does_not_read_its_excel_file_in_full(tmp_path, full_reads, sampled_reads):
    book = tmp_path / "book.xlsx"
    _write_xlsx(book, ROWS)
    saved = create_graph(execution_location="local")
    _add_read(saved, _excel_table(book))
    flow_path = tmp_path / "excel_flow.yaml"
    saved.save_flow(str(flow_path))
    full_reads.clear()
    sampled_reads.clear()

    opened = open_flow(flow_path)
    node = opened.get_node(1)

    assert [column.name for column in node.get_predicted_schema()] == ["id", "val"]
    assert full_reads == []
    assert len(sampled_reads) <= 1


def test_saved_fields_predict_an_excel_read_without_opening_the_file(tmp_path, full_reads, sampled_reads):
    book = tmp_path / "book.xlsx"
    _write_xlsx(book, ROWS)
    fields = [
        input_schema.MinimalFieldInfo(name="id", data_type="Int64"),
        input_schema.MinimalFieldInfo(name="val", data_type="String"),
    ]
    graph = create_graph(execution_location="local")

    node = _add_read(graph, _excel_table(book, fields=fields))

    assert [column.name for column in node.get_predicted_schema()] == ["id", "val"]
    assert full_reads == []
    assert sampled_reads == []


def test_settings_that_leave_the_hash_alone_keep_the_reader_the_node_has(tmp_path, full_reads, sampled_reads):
    book = tmp_path / "book.xlsx"
    _write_xlsx(book, ROWS)
    graph = create_graph(execution_location="local")
    node = _add_read(graph, _excel_table(book))
    node.get_predicted_schema()
    reader, prefetch = node.user_provided_schema_callback, node.schema_callback

    graph.add_read(input_schema.NodeRead(flow_id=graph.flow_id, node_id=1, received_file=_excel_table(book)))

    assert node.user_provided_schema_callback is reader
    assert node.schema_callback is prefetch
    assert sampled_reads == [str(book)]
    assert full_reads == []


def test_a_csv_that_is_not_utf8_predicts_its_columns_from_its_first_lines(tmp_path, full_reads, monkeypatch):
    lines = create_funcs.TRANSCODED_CSV_SAMPLE_LINES
    path = tmp_path / "latin1.csv"
    rows = [f"{i},café {i},{i}.5" for i in range(lines * 3)]
    path.write_text("\n".join(["id,name,amount", *rows]), encoding="latin1")
    transcoded: list[int | None] = []
    transcode = create_funcs.transcode_text_to_utf8

    def recording(file_path, encoding, max_lines=None):
        transcoded.append(max_lines)
        return transcode(file_path, encoding, max_lines)

    monkeypatch.setattr(create_funcs, "transcode_text_to_utf8", recording)
    graph = create_graph(execution_location="local")

    node = _add_read(graph, _latin1_csv_table(path))
    predicted = [(column.name, column.data_type) for column in node.get_predicted_schema()]

    assert predicted == [("id", "Int64"), ("name", "String"), ("amount", "Float64")]
    assert transcoded == [lines + 1]
    assert full_reads == []

    handle_run_info(graph.run_graph())

    result = node.get_resulting_data().collect()
    assert full_reads == [OperationKind.file_read]
    assert result.height == lines * 3
    assert result.schema == pl.Schema({"id": pl.Int64, "name": pl.String, "amount": pl.Float64})
    assert result["name"][1] == "café 1"


def test_a_csv_sample_cut_inside_a_quoted_value_falls_back_to_the_whole_file(tmp_path, monkeypatch):
    path = tmp_path / "latin1.csv"
    path.write_text('id,note\n1,"first\nsecond"\n2,plain\n', encoding="latin1")
    monkeypatch.setattr(create_funcs, "TRANSCODED_CSV_SAMPLE_LINES", 1)
    table = _latin1_csv_table(path)

    schema = create_funcs.probe_transcoded_csv_schema(table)

    assert schema == create_funcs.create_from_path_csv(table).collect_schema()
