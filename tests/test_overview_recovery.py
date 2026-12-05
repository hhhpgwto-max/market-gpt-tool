"""Independent sources recover facts without expanding coverage or inventing time."""

from copy import deepcopy
import json

import pytest

from overview_recovery import (
    parse_legulegu_breadth,
    parse_sina_industries,
    validate_eastmoney_aggregate,
)
from test_mcp import market_app as app
from test_evidence_snapshot import build, fact, fixture


BREADTH = """<h1>沪深两市</h1><div class="market-activity-time">2026-07-10 15:00:00</div>
<table><tr><td>上涨</td><td>2000</td></tr><tr><td>下跌</td><td>3000</td></tr>
<tr><td>平盘</td><td>50</td></tr></table>"""
BOARD = "new_test,测试行业,10,1,1,2.5,100,50000,1,600000,1,1,测试"


@pytest.fixture(autouse=True)
def clear_cache():
    app.TOOL_CACHE.clear()
    app.TOOL_CACHE_INFLIGHT.clear()
    yield
    app.TOOL_CACHE.clear()
    app.TOOL_CACHE_INFLIGHT.clear()


def unavailable(*_args, **_kwargs):
    raise app.HTTPException(502, "synthetic primary timeout")


def industry_text(row=BOARD):
    return (
        "var S_Finance_bankuai_sinaindustry="
        + json.dumps({"new_test": row}, ensure_ascii=False)
        + ";"
    )


def test_sina_industry_retains_classification_without_inventing_observation_time():
    row = parse_sina_industries(industry_text())[0]
    assert row["name"] == "测试行业" and row["change_pct"] == 2.5
    assert row["classification"] == "sina_industry_not_shenwan"
    assert row["market_time"] is None and row["level"] is None
    assert row["rise_count"] is None and row["data_status"] == "partial_data"


@pytest.mark.parametrize(
    "text",
    [
        "{}",
        "var X={};",
        "var S_Finance_bankuai_sinaindustry={};",
        industry_text(BOARD.replace("new_test,", "new_wrong,")),
        industry_text(BOARD.replace(",2.5,", ",nan,")),
        industry_text(BOARD.replace(",50000,", ",-1,")),
        industry_text(BOARD.replace("测试行业", "\ufffd")),
    ],
)
def test_sina_invalid_rows_fail_closed(text):
    with pytest.raises(ValueError):
        parse_sina_industries(text)


def test_breadth_preserves_explicit_sse_szse_coverage_and_source_time(monkeypatch):
    calls = []

    def text_reader(*args, **kwargs):
        calls.append(kwargs)
        return BREADTH

    monkeypatch.setattr(app, "read_market_text", text_reader)
    data = app.get_legulegu_breadth_component()
    assert calls == [{"encoding": "utf-8"}]
    assert data["breadth"]["all_market"] is None
    assert data["breadth"]["observed_market"]["stock_count"] == 5050
    assert data["breadth"]["observed_market"]["limit_up_count"] is None
    assert data["breadth"]["missing_exchanges"] == ["BSE"]
    assert data["turnover"] is None and data["data_status"] == "partial_data"
    assert data["market_time"] == "2026-07-10T15:00:00+08:00"


@pytest.mark.parametrize(
    "text",
    [
        BREADTH.replace("沪深两市", "市场"),
        BREADTH.replace("market-activity-time", "unknown-time"),
        BREADTH.replace("<td>上涨</td><td>2000</td>", "<td>上涨</td><td>-1</td>"),
        BREADTH + "<tr><td>上涨</td><td>2000</td></tr>",
        BREADTH.replace("3000", "99999"),
        BREADTH + "\ufffd",
    ],
)
def test_breadth_rejects_unknown_coverage_missing_or_ambiguous_counts(text):
    with pytest.raises(ValueError):
        parse_legulegu_breadth(text)


def test_future_source_time_is_not_current_data(monkeypatch):
    monkeypatch.setattr(
        app, "read_market_text", lambda *_, **__: BREADTH.replace("2026-", "2999-")
    )
    with pytest.raises(app.HTTPException, match="future"):
        app.get_legulegu_breadth_component()


def test_failed_primary_uses_independent_partial_breadth(monkeypatch):
    monkeypatch.setattr(app, "get_eastmoney_market_aggregate", unavailable)
    monkeypatch.setattr(app, "read_market_text", lambda *_, **__: BREADTH)
    data = app.get_overview_breadth_component()
    assert data["source"] == "legulegu_market_activity_public"
    assert data["source_errors"] and data["breadth"]["all_market"] is None


def test_healthy_complete_primary_remains_preferred(monkeypatch):
    primary = {
        "source": "eastmoney_a_share_exchange_aggregate",
        "coverage_status": "complete_exchange_aggregate",
    }
    monkeypatch.setattr(
        app, "get_eastmoney_market_aggregate", lambda: deepcopy(primary)
    )
    monkeypatch.setattr(
        app, "get_legulegu_breadth_component", lambda: {"data_status": "partial_data"}
    )
    assert app.get_overview_breadth_component()["source"] == primary["source"]


def test_failed_boards_recover_and_both_failed_sources_stay_errors(monkeypatch):
    monkeypatch.setattr(app, "get_eastmoney_industry_boards", unavailable)
    monkeypatch.setattr(app, "read_market_text", lambda *_, **__: industry_text())
    data = app.get_overview_board_component(3)
    assert data["source"] == "sina_industry_public" and len(data["boards"]) == 1
    assert data["data_status"] == "partial_data"
    monkeypatch.setattr(app, "read_market_text", unavailable)
    with pytest.raises(app.HTTPException):
        app.get_overview_board_component(3)


def aggregate():
    return {
        "data": {
            "diff": [
                {
                    "f12": code,
                    "f13": exchange,
                    "f104": 10,
                    "f105": 20,
                    "f106": 2,
                    "f6": 3000,
                }
                for code, exchange in [("000002", 1), ("399107", 0), ("899050", 0)]
            ]
        }
    }


@pytest.mark.parametrize(
    "mutation",
    [
        "missing",
        "duplicate",
        "wrong_exchange",
        "negative",
        "nan",
        "fraction",
        "bool",
        "wrong_shape",
    ],
)
def test_aggregate_invalid_identity_or_counts_cannot_win_a_source_race(mutation):
    data = aggregate()
    rows = data["data"]["diff"]
    if mutation == "missing":
        rows.pop()
    elif mutation == "duplicate":
        rows[-1] = rows[0]
    elif mutation == "wrong_exchange":
        rows[0]["f13"] = 0
    elif mutation == "wrong_shape":
        rows[0]["f12"] = []
    else:
        rows[0]["f104"] = {
            "negative": -1,
            "nan": float("nan"),
            "fraction": 1.5,
            "bool": True,
        }[mutation]
    with pytest.raises(ValueError):
        validate_eastmoney_aggregate(data)


def test_valid_exchange_aggregate_is_accepted():
    validate_eastmoney_aggregate(aggregate())


def test_partial_coverage_cannot_promote_candidates_or_evidence():
    inputs, statuses = fixture()
    overview = inputs["market_overview"]
    overview["market_breadth_coverage_status"] = "partial_SSE_SZSE_only_excludes_BSE"
    # Defensive even if a caller accidentally copies partial counts into all_market.
    quality = app.market_breadth_promotion_quality(
        overview, "2026-10-21T15:00:00+08:00"
    )
    assert "market_breadth_coverage_incomplete" in quality["failed_conditions"]
    value = fact(build(inputs, statuses), "market.breadth.rise_count")
    assert value["quality"]["is_complete"] is False
    assert "market_breadth_coverage_incomplete" in value["quality"]["quality_reasons"]
    compact = app.compact_market_overview_for_snapshot(overview)
    assert (
        compact["market_breadth_coverage_status"]
        == overview["market_breadth_coverage_status"]
    )


def test_partial_overview_does_not_fill_full_market_counts_or_current_board_time(
    monkeypatch,
):
    monkeypatch.setattr(app, "read_market_text", lambda *_, **__: BREADTH)
    breadth = app.get_legulegu_breadth_component()
    monkeypatch.setattr(app, "get_overview_breadth_component", lambda: breadth)
    monkeypatch.setattr(
        app,
        "get_fastest_index_component",
        lambda: {
            "indices": [
                {
                    "symbol": "000001",
                    "change_pct": 1,
                    "market_time": "2026-07-10T15:00:00+08:00",
                }
            ],
            "source": "synthetic",
        },
    )
    monkeypatch.setattr(
        app,
        "get_overview_board_component",
        lambda _: {
            "boards": parse_sina_industries(industry_text()),
            "source": "sina_industry_public",
            "data_status": "partial_data",
            "source_time_status": "not_provided_by_source",
        },
    )
    monkeypatch.setattr(
        app, "get_limit_activity_data", lambda _: {"statistics": {"limit_up_count": 30}}
    )
    monkeypatch.setattr(app, "get_medium_term_index_background", lambda: {})
    data = app.get_market_overview_data(5)
    assert data["data_status"] == "partial_data"
    assert data["market_breadth"]["all_market"] is None
    assert data["market_activity_facts"]["rise_count"] is None
    assert (
        data["current_market_structure"]["temporal_alignment"]["status"]
        == "quality_hold"
    )
    assert (
        data["current_market_structure"]["snapshot_pattern"]["pattern"]
        == "insufficient_current_participation_evidence"
    )
