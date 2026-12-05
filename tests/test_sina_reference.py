"""Identity-bound slow-reference recovery never becomes a live trading status."""

from datetime import datetime, timedelta, timezone

import pytest

from sina_reference import parse_company_industry, parse_company_profile
from test_mcp import market_app as app


PROFILE = """<title>测试股份(002335)公司资料_新浪财经_新浪网</title><table>
<tr><td>上市市场：</td><td>深圳证券交易所</td></tr>
<tr><td>公司名称：</td><td>测试股份有限公司</td></tr>
<tr><td>上市日期：</td><td>2010-01-13</td></tr>
<tr><td>注册资本：</td><td>999999万元</td></tr></table>"""
INDUSTRY = """<title>测试股份(002335)相关资料_新浪财经_新浪网</title><table>
<tr><th>所属行业板块</th></tr><tr><td>储能设备</td><td>点击查看</td></tr>
<tr><td>此为申万行业分类</td></tr></table>"""


@pytest.fixture(autouse=True)
def clear_cache():
    app.TOOL_CACHE.clear()
    app.TOOL_CACHE_INFLIGHT.clear()
    yield
    app.TOOL_CACHE.clear()
    app.TOOL_CACHE_INFLIGHT.clear()


def unavailable(*_, **__):
    raise app.HTTPException(502, "synthetic upstream unavailable")


def page(url, *_):
    return INDUSTRY if "CorpOtherInfo" in url else PROFILE


def test_profile_is_bound_to_code_exchange_and_listing_date():
    result = parse_company_profile(PROFILE, "002335", "SZSE")
    assert result["name"] == "测试股份" and result["listing_date"] == "2010-01-13"
    assert "total_shares" not in result
    assert parse_company_industry(INDUSTRY, "002335")["industry"] == "储能设备"


@pytest.mark.parametrize(
    "html",
    [
        PROFILE.replace("002335", "000001"),
        PROFILE.replace("深圳证券交易所", "上海证券交易所"),
        PROFILE.replace("2010-01-13", "2999-01-01"),
        PROFILE.replace("2010-01-13", "2010-99-13"),
        PROFILE.replace("上市日期", "未知"),
        PROFILE.replace("测试股份", "\ufffd"),
    ],
)
def test_unverifiable_profile_is_rejected(html):
    with pytest.raises(ValueError):
        parse_company_profile(html, "002335", "SZSE")


@pytest.mark.parametrize(
    "html",
    [
        INDUSTRY.replace("002335", "000001"),
        INDUSTRY.replace("此为申万行业分类", "其他分类"),
        INDUSTRY.replace("储能设备", "\ufffd"),
        INDUSTRY.replace("点击查看", ""),
    ],
)
def test_unverifiable_industry_is_rejected(html):
    with pytest.raises(ValueError):
        parse_company_industry(html, "002335")


def test_primary_failure_recovers_partial_profile_without_share_or_status_inference(
    monkeypatch,
):
    monkeypatch.setattr(app, "read_public_json", unavailable)
    monkeypatch.setattr(app, "read_market_text", page)
    result = app.get_security_reference_data("002335")
    assert result["source"] == "sina_company_reference"
    assert result["industry"] == "储能设备" and result["listing_date"] == "2010-01-13"
    assert result["source_updated_at"] is None
    assert (
        result["total_shares"] is None and result["source_security_status_code"] is None
    )
    assert result["data_status"] == "partial_data" and result["source_errors"]
    status = app.build_security_status_data(
        "002335", {"quote": {"price": 10}}, result, None
    )
    assert status["data_status"] == "partial_data"
    assert status["suspension_status"] == "not_confirmed_by_current_data_contract"


def test_industry_failure_does_not_discard_verified_profile(monkeypatch):
    def profile_only(url, *_):
        if "CorpOtherInfo" in url:
            return INDUSTRY.replace("002335", "000001")
        return PROFILE

    monkeypatch.setattr(app, "read_market_text", profile_only)
    result = app.get_sina_security_reference_data("002335")
    assert result["listing_date"] == "2010-01-13"
    assert result["industry"] is None and "industry" in result["missing_fields"]


def test_wrong_profile_is_not_rescued_by_industry_and_not_cached(monkeypatch):
    monkeypatch.setattr(app, "read_public_json", unavailable)
    monkeypatch.setattr(
        app,
        "read_market_text",
        lambda url, *_: (
            INDUSTRY if "CorpOtherInfo" in url else PROFILE.replace("002335", "000001")
        ),
    )
    with pytest.raises(app.HTTPException):
        app.get_resilient_security_reference_data("002335")
    assert (
        app.cache_key("security_reference_internal", {"symbol": "002335"})
        not in app.TOOL_CACHE
    )


def test_partial_reference_is_retried_after_five_minutes_not_six_hours(monkeypatch):
    calls = []

    def partial(_):
        calls.append(True)
        return {"symbol": "002335", "name": "Synthetic", "data_status": "partial_data"}

    monkeypatch.setattr(app, "get_security_reference_data", partial)
    app.get_resilient_security_reference_data("002335")
    key = app.cache_key("security_reference_internal", {"symbol": "002335"})
    app.TOOL_CACHE[key]["created_at"] = datetime.now(timezone.utc) - timedelta(
        minutes=6
    )
    app.get_resilient_security_reference_data("002335")
    assert len(calls) == 2


def test_company_fallback_does_not_infer_etf_company_status(monkeypatch):
    monkeypatch.setattr(
        app,
        "read_market_text",
        lambda *_: pytest.fail("ETF must not query company pages"),
    )
    with pytest.raises(app.HTTPException, match="ordinary A-shares"):
        app.get_sina_security_reference_data("510300")
