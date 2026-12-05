"""Synthetic request correlation and isolated health; no public source traffic."""

import asyncio
import json
import logging
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest
from fastapi.testclient import TestClient

from test_mcp import fake_get_quote_data, market_app as app, rpc_request


@pytest.fixture(autouse=True)
def capture_diagnostics(caplog):
    app.REQUEST_LOGGER.addHandler(caplog.handler)
    yield
    app.REQUEST_LOGGER.removeHandler(caplog.handler)


def test_runtime_identity_is_stable_and_reports_bounded_failures():
    first = app.get_market_data_health_data()["runtime"]
    second = app.health()["runtime"]
    assert first["instance_id"] == second["instance_id"]
    assert first["process_started_at"] == second["process_started_at"]
    assert second["uptime_seconds"] >= first["uptime_seconds"]
    assert len(second["recent_failures"]) <= 20
    assert second["diagnostic_scope"] == "this_process_only_resets_on_restart"
    assert app.MCP_RESPONSE_BUDGET_SECONDS < 20


def test_http_and_tool_logs_share_server_generated_id(monkeypatch, caplog):
    app.TOOL_CACHE.clear()
    monkeypatch.setattr(app, "get_quote_data", fake_get_quote_data)
    with caplog.at_level(logging.INFO, logger="market_sentinel.requests"):
        with TestClient(app.app, base_url="http://127.0.0.1:8000") as client:
            result = client.post(
                "/mcp?private=SECRET",
                headers={
                    "Accept": "application/json, text/event-stream",
                    "Authorization": "Bearer SECRET",
                    "x-sentinel-request-id": "untrusted-id",
                },
                json=rpc_request(
                    1,
                    "tools/call",
                    {
                        "name": "get_a_share_quote",
                        "arguments": {"symbol": "600000"},
                    },
                ),
            )
    assert result.status_code == 200
    data = result.json()["result"]["structuredContent"]
    assert result.headers["x-sentinel-request-id"] == data["request_id"]
    assert data["request_id"] != "untrusted-id"
    records = [
        json.loads(r.message)
        for r in caplog.records
        if r.name == "market_sentinel.requests"
    ]
    correlated = [r for r in records if r.get("request_id") == data["request_id"]]
    stages = {r["stage"] for r in correlated}
    assert {
        "transport_received",
        "started",
        "completed",
        "transport_completed",
    } <= stages
    transport_result = next(r for r in correlated if r["stage"] == "transport_completed")
    assert transport_result["status_code"] == 200
    assert "SECRET" not in json.dumps(records)
    assert "600000" not in json.dumps(records)
    assert app.HTTP_REQUEST_ID.get() is None


def test_health_response_survives_full_market_executor(monkeypatch):
    release = Event()
    pool = app.BoundedResearchExecutor(max_workers=1, max_pending=1)
    monkeypatch.setattr(app, "MCP_REQUEST_EXECUTOR", pool)
    occupied = pool.submit(release.wait, 2)
    try:

        async def run():
            _, result = await asyncio.wait_for(
                app.mcp.call_tool("get_market_data_health", {}), 0.5
            )
            return result

        with ThreadPoolExecutor(max_workers=1) as caller:
            result = caller.submit(asyncio.run, run()).result(timeout=1)
        assert result["ok"] is True
        assert (
            result["request_policy"]["health_execution"]
            == "isolated_process_local_executor"
        )
    finally:
        release.set()
        occupied.result(timeout=1)
        pool.shutdown(wait=True)


def test_transport_failure_does_not_log_exception_body(caplog):
    async def fail(scope, receive, send):
        raise RuntimeError("SECRET")

    async def exercise():
        middleware = app.MCPTransportDiagnostics(fail)
        try:
            await middleware(
                {"type": "http", "path": "/mcp", "method": "POST"}, None, None
            )
        except RuntimeError:
            pass
        assert app.HTTP_REQUEST_ID.get() is None

    with caplog.at_level(logging.INFO, logger="market_sentinel.requests"):
        asyncio.run(exercise())
    assert "transport_failed" in caplog.text
    assert "SECRET" not in caplog.text


def test_recent_failures_are_bounded_and_do_not_include_arguments(monkeypatch):
    monkeypatch.setattr(app, "RECENT_REQUEST_FAILURES", deque(maxlen=20))
    monkeypatch.setattr(
        app,
        "REQUEST_DIAGNOSTICS",
        {"started": 0, "completed": 0, "failed": 0, "cancelled": 0},
    )
    for number in range(25):
        app.log_request_outcome(
            f"{number:032x}", "get_a_share_quote", "failed", "timeout", app.perf_counter()
        )
    runtime = app.get_market_data_health_data()["runtime"]
    assert runtime["request_counts"]["failed"] == 25
    assert len(runtime["recent_failures"]) == 20
    assert runtime["recent_failures"][0]["request_id"] == f"{5:032x}"
    assert all(
        set(row)
        == {
            "request_id",
            "instance_id",
            "tool",
            "stage",
            "error_type",
            "elapsed_ms",
            "observed_at",
            "event", "schema_version", "level", "service", "routing_revision",
            "process_started_at", "error_types", "failure_layer", "method", "status_code",
        }
        for row in runtime["recent_failures"]
    )
