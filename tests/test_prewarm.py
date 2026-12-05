import importlib.util
import io
import json
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import URLError

import pytest


SPEC = importlib.util.spec_from_file_location(
    "prewarm", Path(__file__).resolve().parents[1] / "scripts" / "prewarm.py"
)
prewarm = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(prewarm)


def at(value):
    return datetime.fromisoformat(value)


@pytest.mark.parametrize(
    "timestamp,expected",
    [
        ("2026-12-07T08:44:59+08:00", False),
        ("2026-12-07T08:45:00+08:00", True),
        ("2026-12-07T15:29:59+08:00", True),
        ("2026-12-07T15:30:00+08:00", False),
        ("2026-12-05T10:00:00+08:00", False),
        ("2026-12-06T10:00:00+08:00", False),
        ("2026-12-11T10:00:00+08:00", True),
        ("2026-12-07T00:45:00+00:00", True),
    ],
)
def test_window(timestamp, expected):
    assert prewarm.in_prewarm_window(at(timestamp)) is expected


def test_naive_time_rejected():
    with pytest.raises(ValueError):
        prewarm.in_prewarm_window(datetime(2026, 12, 7, 10))


def test_off_hours_never_probe():
    def unexpected():
        pytest.fail("No HTTP requests allowed outside window")

    assert (
        prewarm.prewarm(now=lambda: at("2026-12-05T10:00:00+08:00"), probe=unexpected)
        == 0
    )


def test_manual_run_succeeds_without_retry(capsys):
    calls = []
    assert prewarm.prewarm(force=True, probe=lambda: calls.append(1)) == 0
    assert calls == [1]
    result = json.loads(capsys.readouterr().out)
    assert result["scope"] == "service_process_only"
    assert result["market_data_verified"] is False


def test_timeout_then_recovery(capsys):
    calls, sleeps = [], []

    def probe():
        calls.append(1)
        if len(calls) == 1:
            raise URLError("sensitive upstream error")

    assert prewarm.prewarm(force=True, probe=probe, sleep=sleeps.append) == 0
    assert len(calls) == 2
    assert sleeps == [5]
    assert "sensitive" not in capsys.readouterr().out


def test_exhaustion_returns_failure(capsys):
    calls = []

    def probe():
        calls.append(1)
        raise TimeoutError("not ready")

    assert prewarm.prewarm(force=True, probe=probe, sleep=lambda _: None) == 1
    assert len(calls) == 2
    assert '"status": "unavailable"' in capsys.readouterr().out


def test_delayed_retry_does_not_extend_window():
    times = iter([at("2026-12-07T15:29:59+08:00"), at("2026-12-07T15:30:04+08:00")])
    calls = []

    def probe():
        calls.append(1)
        raise TimeoutError()

    assert (
        prewarm.prewarm(now=lambda: next(times), probe=probe, sleep=lambda _: None) == 0
    )
    assert len(calls) == 1


class Response(io.BytesIO):
    status = 200


def healthy_payload(**updates):
    payload = {
        "ok": True,
        "name": "market-gpt-tool",
        "service_status": "up",
        "ok_scope": "service_process_and_protocol_entrypoint_only",
        "data_routes_status": "partial_data",
    }
    return {**payload, **updates}


def stub_response(monkeypatch, body, status=200):
    class Opener:
        def open(self, request, timeout):
            assert request.full_url == prewarm.HEALTH_URL
            assert request.get_method() == "GET"
            assert request.data is None
            assert timeout == 70
            response = Response(body)
            response.status = status
            return response

    monkeypatch.setattr(prewarm, "build_opener", lambda _: Opener())


def test_partial_market_data_is_not_a_process_failure(monkeypatch):
    stub_response(monkeypatch, json.dumps(healthy_payload()).encode())
    assert prewarm.request_health()["data_routes_status"] == "partial_data"


@pytest.mark.parametrize(
    "body,status",
    [
        (b"<html>Waking service...</html>", 200),
        (b"[]", 200),
        (json.dumps(healthy_payload(name="another-service")).encode(), 200),
        (json.dumps(healthy_payload(ok=False)).encode(), 200),
        (json.dumps(healthy_payload(ok=1)).encode(), 200),
        (json.dumps(healthy_payload(service_status="down")).encode(), 200),
        (json.dumps(healthy_payload(ok_scope="market_data")).encode(), 200),
        (json.dumps(healthy_payload()).encode(), 503),
        (b"x" * (prewarm.MAX_RESPONSE_BYTES + 1), 200),
    ],
)
def test_bad_health_is_rejected(monkeypatch, body, status):
    stub_response(monkeypatch, body, status)
    with pytest.raises(ValueError):
        prewarm.request_health()


def test_no_redirect_to_another_host():
    assert (
        prewarm.NoRedirect().redirect_request(
            None, None, 302, "", {}, "https://other.invalid"
        )
        is None
    )


def test_maximum_monthly_window_budget():
    # 23 weekdays is the maximum for a 31-day month; allow the 15-minute idle
    # tail after the last allowed request. Normal user traffic is additional.
    assert 23 * (6.75 + 0.25) == 161
    assert prewarm.in_prewarm_window(datetime(2026, 12, 7, 1, tzinfo=timezone.utc))
