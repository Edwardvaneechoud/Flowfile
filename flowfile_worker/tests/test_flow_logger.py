"""Regression tests for the worker's per-node log shipping.

The logger cache must key on (flow_id, node_id): FlowfileLogHandler freezes
flow_id at construction, so a node_id-only cache key makes any process that
serves a second flow (e.g. a pooled worker child) ship logs to the wrong flow.
"""

from types import SimpleNamespace

import pytest
import requests

from flowfile_worker import internal_token, secrets
from flowfile_worker.flow_logger import CORE_INTERNAL_TOKEN_HEADER, FlowfileLogHandler, get_worker_logger


def _http_handler(logger) -> FlowfileLogHandler:
    handlers = [h for h in logger.handlers if isinstance(h, FlowfileLogHandler)]
    assert len(handlers) == 1
    return handlers[0]


@pytest.mark.worker
def test_same_node_in_different_flows_gets_correctly_bound_handlers():
    first = get_worker_logger(flowfile_flow_id=101, flowfile_node_id=7)
    second = get_worker_logger(flowfile_flow_id=102, flowfile_node_id=7)

    assert first is not second
    assert _http_handler(first).flowfile_flow_id == 101
    assert _http_handler(second).flowfile_flow_id == 102
    assert _http_handler(second).flowfile_node_id == 7


@pytest.mark.worker
def test_anonymous_node_id_does_not_share_handlers_across_flows():
    # funcs.calculate_number_of_records logs with node_id=-1 for every flow.
    first = get_worker_logger(flowfile_flow_id=201, flowfile_node_id=-1)
    second = get_worker_logger(flowfile_flow_id=202, flowfile_node_id=-1)

    assert _http_handler(first).flowfile_flow_id == 201
    assert _http_handler(second).flowfile_flow_id == 202


@pytest.mark.worker
def test_repeated_lookup_reuses_logger_without_duplicating_handlers():
    first = get_worker_logger(flowfile_flow_id=301, flowfile_node_id="node-a")
    second = get_worker_logger(flowfile_flow_id=301, flowfile_node_id="node-a")

    assert first is second
    assert len(second.handlers) == 2  # stream + http, added exactly once


@pytest.mark.worker
def test_records_reach_core_only_once_a_token_resolves(monkeypatch):
    sent = []

    def post(url, **kwargs):
        sent.append(kwargs["headers"])
        return SimpleNamespace(status_code=200, text="")

    monkeypatch.setattr(requests, "post", post)
    monkeypatch.delenv("FLOWFILE_INTERNAL_TOKEN", raising=False)
    monkeypatch.setattr(secrets, "get_password", lambda service, username: None)
    monkeypatch.setattr(internal_token, "_token", None)
    logger = get_worker_logger(flowfile_flow_id=401, flowfile_node_id=3)

    logger.info("before core minted a token")
    assert sent == []

    monkeypatch.setenv("FLOWFILE_INTERNAL_TOKEN", "minted-later")
    logger.info("after")
    assert [headers[CORE_INTERNAL_TOKEN_HEADER] for headers in sent] == ["minted-later"]


@pytest.mark.worker
def test_a_record_is_posted_with_its_node_beside_the_message_and_one_of_cores_levels(monkeypatch):
    sent = []

    def post(url, **kwargs):
        sent.append(kwargs["json"])
        return SimpleNamespace(status_code=200, text="")

    monkeypatch.setattr(requests, "post", post)
    monkeypatch.setattr(internal_token, "_token", None)
    monkeypatch.setenv("FLOWFILE_INTERNAL_TOKEN", "token")
    logger = get_worker_logger(flowfile_flow_id=501, flowfile_node_id=8)

    logger.warning("two\nlines")
    logger.critical("worse than an error")
    logger.log(25, "a level of the author's own")

    assert [(line["node_id"], line["log_type"], line["log_message"]) for line in sent] == [
        (8, "WARNING", "two\nlines"),
        (8, "ERROR", "worse than an error"),
        (8, "INFO", "a level of the author's own"),
    ]
