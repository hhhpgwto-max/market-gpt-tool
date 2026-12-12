"""Exchange-clock and response-quality regressions, with no external traffic."""

from datetime import datetime
from time import perf_counter

import pytest

from test_mcp import market_app as app


@pytest.mark.parametrize("now", ["2026-12-12T10:00:00+08:00", "2026-12-14T09:10:00+08:00"])
def test_only_last_confirmed_close_is_current_out_of_session(now):
    clock = datetime.fromisoformat(now)
    assert not app.is_market_time_stale("2026-12-11T15:00:00+08:00", clock)
    for stamp in ["2026-12-11T14:58:00+08:00", "2026-11-20T15:00:00+08:00",
                  "2026-12-12T09:00:00+08:00", "2026-12-14T15:00:00+08:00"]:
        assert app.is_market_time_stale(stamp, clock)


def test_future_ticks_and_unloaded_calendar_fail_closed():
    clock = datetime.fromisoformat("2026-12-11T10:00:00+08:00")
    assert app.is_market_time_stale("2026-12-11T10:05:00+08:00", clock)
    assert not app.is_market_time_stale("2026-12-11T10:00:10+08:00", clock)
    unknown = datetime.fromisoformat("2027-01-04T10:00:00+08:00")
    assert app.market_status_at(unknown) == "unknown"
    assert app.is_market_time_stale(unknown.isoformat(), unknown)
    assert app.completed_daily_history([{"date": "2027-01-04"}], unknown.replace(hour=16)) == ([], True)


@pytest.mark.parametrize("reason", [
    {"coverage_status": "partial_public_source_limit_640"},
    {"missing_fields": ["turnover_rate"]},
    {"conflicts": ["inconsistent"]},
])
def test_partial_status_matches_inner_response(reason):
    result = app.standardize_tool_success({"data_status": "full_data", **reason}, perf_counter())
    assert result["data_status"] == result["data"]["data_status"] == "partial_data"
    assert app.standardize_tool_success({**reason, "data_status": "no_data"}, perf_counter())["data_status"] == "no_data"


def test_invalid_kline_parameter_is_not_a_symbol_error():
    result = app.get_a_share_kline("600000", detail_level="bad")
    assert result["error_type"] == "invalid_parameter"
    assert result["failure_layer"] == "input_validation"
    assert app.classify_error_type("Unsupported period: xyz", 400) == "invalid_parameter"
