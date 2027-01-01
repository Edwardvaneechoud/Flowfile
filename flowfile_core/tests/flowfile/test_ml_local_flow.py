"""Train Model and Apply Model on a local flow run in core, never on the worker.

A graph built with ``flowfile_frame`` (and every headless run) is local, and a script that never started a
worker must still train and score. Every socket connection fails the test, so a local flow that reaches for
the worker fails here.
"""

import hashlib
import shutil
import socket

import polars as pl
import pytest

from flowfile_core.configs.flow_log_format import read_log_line
from flowfile_core.flowfile.execution import registry
from flowfile_core.flowfile.execution.backends.worker import WorkerBackend
from flowfile_core.flowfile.execution.payloads import MlApplyPayload, op_payload
from flowfile_core.flowfile.execution.protocol import OperationKind
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.flowfile.handler import FlowfileHandler
from flowfile_core.schemas import input_schema, schemas
from shared.compute_protocol import file_uri
from shared.ml.trainers import get_trainer
from shared.storage_config import storage


@pytest.fixture
def no_worker(monkeypatch):
    def refuse(sock, address, *args):
        raise AssertionError(f"a local flow called the worker at {address}")

    monkeypatch.setattr(socket.socket, "connect", refuse)
    monkeypatch.setattr(socket.socket, "connect_ex", refuse)


@pytest.fixture
def local_graph():
    """Build local graphs; each flow's cache folder is cleared first and removed with the flow afterwards.

    Clearing first keeps a model file an earlier run left from satisfying this run's assertions.
    """
    handler = FlowfileHandler()
    flow_ids: list[int] = []

    def build(flow_id: int) -> FlowGraph:
        shutil.rmtree(storage.cache_directory / str(flow_id), ignore_errors=True)
        flow_ids.append(flow_id)
        return _local_graph(handler, flow_id)

    yield build
    for flow_id in flow_ids:
        handler.delete_flow(flow_id)
        shutil.rmtree(storage.cache_directory / str(flow_id), ignore_errors=True)


def _local_graph(handler: FlowfileHandler, flow_id: int) -> FlowGraph:
    handler.register_flow(schemas.FlowSettings(flow_id=flow_id, name="ml_local_flow", path=""))
    graph = handler.get_flow(flow_id)
    graph.execution_location = "local"
    graph.add_node_promise(input_schema.NodePromise(flow_id=flow_id, node_id=1, node_type="manual_input"))
    graph.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=flow_id,
            node_id=1,
            raw_data_format=input_schema.RawData.from_pylist(
                [{"x1": 1.0, "x2": 2.0, "y": 5.0}, {"x1": 3.0, "x2": 4.0, "y": 13.0}]
            ),
        )
    )
    return graph


def _wire(graph: FlowGraph, node_type: str, node_id: int, upstream_id: int) -> None:
    graph.add_node_promise(input_schema.NodePromise(flow_id=graph.flow_id, node_id=node_id, node_type=node_type))
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(upstream_id, node_id))


def _train_settings(graph: FlowGraph, **train_input) -> input_schema.NodeTrainModel:
    return input_schema.NodeTrainModel(
        flow_id=graph.flow_id,
        node_id=10,
        depending_on_id=1,
        train_input=input_schema.TrainModelSettings(
            target_column="y",
            feature_columns=["x1"],
            model_type="linear_regression",
            params={"add_bias": True},
            **train_input,
        ),
    )


def _train_and_apply(graph: FlowGraph) -> None:
    """Train Model 10 on the seeded rows, and Apply Model 20 below it scoring with node 10's model into ``pred``."""
    _wire(graph, "train_model", node_id=10, upstream_id=1)
    graph.add_train_model(_train_settings(graph))
    _wire(graph, "apply_model", node_id=20, upstream_id=10)
    graph.add_apply_model(
        input_schema.NodeApplyModel(
            flow_id=graph.flow_id,
            node_id=20,
            depending_on_id=10,
            apply_input=input_schema.ApplyModelSettings(source="upstream", upstream_node_id=10, output_column="pred"),
        )
    )


def test_a_local_flow_trains_and_scores_in_core(no_worker, local_graph):
    graph = local_graph(7101)
    _train_and_apply(graph)

    run_info = graph.run_graph()

    assert run_info.success is True, [result.error for result in run_info.node_step_result]
    scored = graph.get_node(20).get_resulting_data().collect()
    assert scored["pred"].to_list() == pytest.approx([5.0, 13.0])
    lines = [read_log_line(line.rstrip("\n")) for line in graph.flow_logger.read_from_line()]
    assert [line.node_id for line in lines if line.message.startswith(("Fitted a ", "Scored using "))] == [10, 20]
    model = graph.get_node(10).results.model_ref
    assert model is not None and registry.backend(registry.LOCAL_BACKEND_ID).exists(model)


def test_a_local_flow_keeps_the_scored_rows_lazy(no_worker, local_graph):
    graph = local_graph(7102)
    _train_and_apply(graph)

    scored = graph.get_node(20).get_resulting_data()

    assert isinstance(scored.data_frame, pl.LazyFrame)
    assert scored.data_frame.collect_schema()["pred"] == pl.Float64


def test_a_local_knn_apply_keeps_each_prediction_on_its_row(tmp_path):
    rows = pl.LazyFrame({"g": range(20_000), "x": [float(i % 1000) for i in range(20_000)]})
    expected = (pl.col("x") >= 500).cast(pl.Int64)
    model_path = tmp_path / "knn.json"
    model_path.write_bytes(
        get_trainer("knn_classifier").train(
            rows.with_columns(label=expected), target="label", features=["x"], params={"k": 1}
        )
    )
    unordered = rows.group_by("g").agg(pl.col("x").first())
    local = registry.backend(registry.LOCAL_BACKEND_ID)
    model = local.import_uri(file_uri(model_path), None, None, None, kind="blob")
    apply = MlApplyPayload(plan=unordered, model=model, output_column="pred", flow_id=-1, node_id=-1)

    scored = local.plan_for(local.run_op(OperationKind.ml_apply, op_payload(apply)).refs["result"])

    for _ in range(2):
        assert scored.collect().filter(pl.col("pred") != expected).height == 0


def test_a_local_flow_publishes_the_model_it_fitted_in_core(no_worker, monkeypatch, tmp_path, local_graph):
    from flowfile_core.artifacts import service as artifact_service_mod
    from flowfile_core.schemas.artifact_schema import FinalizeUploadResponse, PrepareUploadResponse

    staging = tmp_path / "staging" / "model.json"
    staging.parent.mkdir()  # the filesystem store's staging folder exists before any upload
    finalized: dict = {}

    def _prepare_upload(self, request, owner_id, _max_retries=3):
        return PrepareUploadResponse(artifact_id=1, version=1, method="file", path=str(staging), storage_key="1/x")

    def _finalize_upload(self, artifact_id, storage_key, sha256, size_bytes):
        finalized.update(sha256=sha256, size_bytes=size_bytes)
        return FinalizeUploadResponse(artifact_id=artifact_id, version=1)

    monkeypatch.setattr(artifact_service_mod.ArtifactService, "prepare_upload", _prepare_upload)
    monkeypatch.setattr(artifact_service_mod.ArtifactService, "finalize_upload", _finalize_upload)
    graph = local_graph(7103)
    graph._flow_settings.source_registration_id = 1
    _wire(graph, "train_model", node_id=10, upstream_id=1)
    graph.add_train_model(_train_settings(graph, publish_to_catalog=True, model_name="m", namespace_id=42))

    graph.get_node(10).get_resulting_data()

    model = staging.read_bytes()
    assert finalized == {"sha256": hashlib.sha256(model).hexdigest(), "size_bytes": len(model)}
    held = graph.get_node(10).results.model_ref
    registry.backend(held.backend_id).export(held, file_uri(tmp_path / "held.json"), None)
    assert (tmp_path / "held.json").read_bytes() == model


def test_a_remote_flow_still_trains_on_the_worker(monkeypatch, local_graph):
    called = []

    def run_op(self, op, payload):
        called.append(payload["payload"].model_type)
        raise RuntimeError("worker reached")

    monkeypatch.setattr(WorkerBackend, "run_op", run_op)
    graph = local_graph(7104)
    graph.execution_location = "remote"
    _wire(graph, "train_model", node_id=10, upstream_id=1)
    graph.add_train_model(_train_settings(graph))

    with pytest.raises(RuntimeError, match="worker reached"):
        graph.get_node(10).get_resulting_data()
    assert called == ["linear_regression"]
