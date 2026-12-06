"""Offline archive payload, classification and restart-boundary regressions."""

import asyncio
import io
import json
import logging
from collections import deque

import pytest

from test_mcp import market_app as app


@pytest.fixture(autouse=True)
def isolated_diagnostics(monkeypatch, caplog):
    monkeypatch.setattr(app, "RECENT_REQUEST_FAILURES", deque(maxlen=20))
    for name in ("REQUEST_DIAGNOSTICS", "TRANSPORT_DIAGNOSTICS"):
        monkeypatch.setattr(app, name, {"started": 0, "completed": 0, "failed": 0, "cancelled": 0})
    app.REQUEST_LOGGER.addHandler(caplog.handler)
    yield
    app.REQUEST_LOGGER.removeHandler(caplog.handler)


def records(caplog):
    return [json.loads(item.message) for item in caplog.records if item.name == "market_sentinel.requests"]


def test_handled_tool_failure_is_not_counted_as_success(caplog):
    server = app.NonBlockingFastMCP("Synthetic diagnostics")

    @server.tool()
    def synthetic_handled_failure() -> dict:
        return app.mcp_error(None, app.HTTPException(504, "synthetic upstream timeout"))

    result = json.loads(asyncio.run(server.call_tool("synthetic_handled_failure", {}))[0].text)
    assert result["ok"] is False
    assert app.REQUEST_DIAGNOSTICS == {"started": 1, "completed": 0, "failed": 1, "cancelled": 0}
    record = records(caplog)[-1]
    assert record["stage"] == "failed"
    assert record["failure_layer"] == "upstream_data_source"
    assert record["error_types"] == ["timeout"]
    assert record["request_id"] == result["request_id"]


@pytest.mark.parametrize("layer", ["mcp_request_deadline", "tool_execution", "service_capacity", "component_cache_wait"])
def test_failure_layer_is_preserved_in_archive(layer, caplog):
    app.log_request_outcome("a" * 32, "get_a_share_quote", "failed", "timeout", app.perf_counter(), failure_layer=layer)
    assert records(caplog)[-1]["failure_layer"] == layer


def test_all_partial_categories_are_preserved_without_raw_details(caplog):
    result = {
        "ok": True, "data_status": "partial_data",
        "source_errors": [
            {"source": "SECRET", "error_type": "source_contract_error", "message": "SECRET"},
            {"source": "SECRET", "error_type": "timeout", "message": "SECRET"},
            {"source": "SECRET", "error_type": "SECRET", "message": "SECRET"},
        ],
    }
    stage, primary, layer, kinds = app.result_diagnostics(result)
    app.log_request_outcome("b" * 32, "get_a_share_news", stage, primary, app.perf_counter(), failure_layer=layer, error_types=kinds)
    record = records(caplog)[-1]
    assert record["stage"] == "completed_partial"
    assert record["error_types"] == ["source_contract_error", "timeout", "unknown_error"]
    assert app.REQUEST_DIAGNOSTICS["completed"] == 1
    assert len(app.RECENT_REQUEST_FAILURES) == 1
    assert "SECRET" not in caplog.text


def test_archive_rejects_untrusted_labels_and_ids(caplog):
    record = app.emit_diagnostic(
        "SECRET", request_id="SECRET", tool="SECRET", error_type="SECRET",
        error_types=["SECRET", "timeout", "timeout"], failure_layer="SECRET",
        method="SECRET", status_code=True,
    )
    assert record["request_id"] is None
    assert record["tool"] is None
    assert record["failure_layer"] == "unknown"
    assert record["stage"] == "unknown"
    assert record["status_code"] is None
    assert record["error_types"] == ["timeout", "unknown_error"]
    assert "SECRET" not in caplog.text


@pytest.mark.parametrize("status", [None, 400, 503, 200])
def test_transport_faults_are_separate_from_tool_counts(status, caplog):
    async def application(scope, receive, send):
        if status is not None:
            await send({"type": "http.response.start", "status": status, "headers": []})
        if status in {None, 200}:
            raise RuntimeError("SECRET")

    async def send(message):
        pass

    async def exercise():
        try:
            await app.MCPTransportDiagnostics(application)(
                {"type": "http", "path": "/mcp", "method": "POST", "query_string": b"SECRET"}, None, send,
            )
        except RuntimeError:
            pass
        assert app.HTTP_REQUEST_ID.get() is None

    asyncio.run(exercise())
    assert app.TRANSPORT_DIAGNOSTICS == {"started": 1, "completed": 0, "failed": 1, "cancelled": 0}
    assert app.REQUEST_DIAGNOSTICS["failed"] == 0
    record = records(caplog)[-1]
    assert record["stage"] == "transport_failed"
    assert record["failure_layer"] == "mcp_transport"
    assert record["error_type"] == ("http_error" if status in {400, 503} else "transport_error")
    assert caplog.records[-1].levelno == logging.WARNING
    assert "SECRET" not in caplog.text
    assert app.RECENT_REQUEST_FAILURES[-1] == record


def test_process_lifecycle_uses_same_timestamped_archive_schema(monkeypatch, caplog):
    server = app.NonBlockingFastMCP("Isolated lifecycle")
    server.streamable_http_app()
    monkeypatch.setattr(app, "mcp", server)

    async def exercise():
        async with app.lifespan(app.app):
            pass

    asyncio.run(exercise())
    lifecycle = [record for record in records(caplog) if record["stage"].startswith("process_")]
    assert [record["stage"] for record in lifecycle] == ["process_ready", "process_stopping"]
    assert all(record["schema_version"] == 1 and record["observed_at"] for record in lifecycle)
    assert lifecycle[0]["instance_id"] == lifecycle[1]["instance_id"]


def test_new_instance_does_not_erase_external_sink(monkeypatch):
    # Simulate the platform-owned sink: resetting process state cannot truncate it.
    sink = io.StringIO()
    handler = logging.StreamHandler(sink)
    app.REQUEST_LOGGER.addHandler(handler)
    try:
        monkeypatch.setattr(app, "PROCESS_INSTANCE_ID", "a" * 32)
        app.log_request_outcome("1" * 32, "get_a_share_quote", "failed", "timeout", app.perf_counter(), failure_layer="upstream_data_source")
        monkeypatch.setattr(app, "PROCESS_INSTANCE_ID", "b" * 32)
        app.RECENT_REQUEST_FAILURES.clear()
        app.emit_diagnostic("process_ready")
        archived = [json.loads(line) for line in sink.getvalue().splitlines()]
        assert [row["instance_id"] for row in archived] == ["a" * 32, "b" * 32]
        assert archived[0]["failure_layer"] == "upstream_data_source"
        assert not app.RECENT_REQUEST_FAILURES
    finally:
        app.REQUEST_LOGGER.removeHandler(handler)


def test_transport_cancellation_is_recorded_and_context_cleared(caplog):
    async def application(scope, receive, send):
        raise asyncio.CancelledError()

    async def exercise():
        with pytest.raises(asyncio.CancelledError):
            await app.MCPTransportDiagnostics(application)(
                {"type": "http", "path": "/mcp", "method": "POST"}, None, None,
            )
        assert app.HTTP_REQUEST_ID.get() is None

    asyncio.run(exercise())
    assert app.TRANSPORT_DIAGNOSTICS["cancelled"] == 1
    assert app.TRANSPORT_DIAGNOSTICS["failed"] == 0
    assert records(caplog)[-1]["error_type"] == "client_cancelled"
    assert records(caplog)[-1]["level"] == "warning"


@pytest.mark.parametrize("layer", [None, "SECRET"])
def test_unknown_failure_does_not_claim_an_upstream_cause(layer):
    stage, primary, layer, kinds = app.result_diagnostics({
        "ok": False, "error_type": "SECRET", "failure_layer": layer,
    })
    record = app.emit_diagnostic(stage, error_type=primary, error_types=kinds, failure_layer=layer)
    assert record["failure_layer"] == "unknown"
    assert record["error_type"] == "unknown_error"


def test_invalid_input_is_not_reported_as_provider_fault(caplog):
    _, result = asyncio.run(app.mcp.call_tool("get_a_share_quote", {"symbol": ""}))
    assert result["ok"] is False
    assert result["error_type"] == "invalid_symbol"
    assert result["failure_layer"] == "input_validation"
    assert records(caplog)[-1]["failure_layer"] == "input_validation"
    assert app.REQUEST_DIAGNOSTICS["failed"] == 1


@pytest.mark.parametrize("on_render", [True, False])
def test_health_does_not_pretend_to_load_archive(monkeypatch, on_render):
    monkeypatch.setenv("RENDER", "true" if on_render else "")
    runtime = app.get_market_data_health_data()["runtime"]
    history = runtime["history_archive"]
    assert history["retention_days"] == (7 if on_render else None)
    assert history["history_loaded_in_this_response"] is False
    assert history["access"] == "service_owner_dashboard_not_public_mcp"
    assert runtime["diagnostic_scope"] == "this_process_only_resets_on_restart"
    assert runtime["transport_counts"]["started"] == 0
