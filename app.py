import os
import asyncio
import base64
import errno
import json
import logging
import re
import ssl
import socket
from collections import deque
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, as_completed, wait
from contextlib import asynccontextmanager
from contextvars import ContextVar, copy_context
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from difflib import SequenceMatcher
from email.utils import parsedate_to_datetime
from html import unescape
from functools import wraps
from inspect import iscoroutinefunction
from math import ceil, isfinite, sqrt
from threading import BoundedSemaphore, Event, Lock
from time import perf_counter, perf_counter_ns
from typing import Annotated, Any, Literal
from urllib.parse import urlencode
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4
from xml.etree import ElementTree  # nosec B405

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ToolAnnotations
from pydantic import Field

from overview_recovery import (
    parse_legulegu_breadth,
    parse_sina_industries,
    validate_eastmoney_aggregate,
)


logging.getLogger("httpx").setLevel(logging.WARNING)
REQUEST_LOGGER = logging.getLogger("market_sentinel.requests")
REQUEST_LOGGER.setLevel(logging.INFO)
REQUEST_LOGGER.propagate = False
if not REQUEST_LOGGER.handlers:
    _request_handler = logging.StreamHandler()
    _request_handler.setFormatter(logging.Formatter("%(message)s"))
    REQUEST_LOGGER.addHandler(_request_handler)


APP_NAME = os.getenv("MARKET_TOOL_NAME", "market-gpt-tool")
ROUTING_REVISION = "session_evidence_quality_v24"
# Leave transport/serialization headroom before the observed ~20s connector limit.
MCP_RESPONSE_BUDGET_SECONDS = 17.0
PROCESS_INSTANCE_ID = uuid4().hex
PROCESS_STARTED_AT = datetime.now(timezone.utc).isoformat()
PROCESS_STARTED_MONOTONIC = perf_counter()
HTTP_REQUEST_ID: ContextVar[str | None] = ContextVar("sentinel_http_request_id", default=None)
REQUEST_DIAGNOSTICS_LOCK = Lock()
REQUEST_DIAGNOSTICS: dict[str, Any] = {"started": 0, "completed": 0, "failed": 0, "cancelled": 0}
TRANSPORT_DIAGNOSTICS = {"started": 0, "completed": 0, "failed": 0, "cancelled": 0}
RECENT_REQUEST_FAILURES: deque[dict[str, Any]] = deque(maxlen=20)
DIAGNOSTIC_TOOL_NAMES: set[str] = set()
DIAGNOSTIC_ERROR_TYPES = frozenset({
    "timeout", "service_capacity", "rate_limited", "network_error", "upstream_5xx",
    "parse_error", "source_contract_error", "missing_data", "not_found",
    "invalid_symbol", "invalid_parameter", "unexpected_error", "official_source_blocked",
    "official_source_failed", "instrument_unavailable", "upstream_failure",
    "client_cancelled", "transport_error", "http_error", "unknown_error",
})
DIAGNOSTIC_FAILURE_LAYERS = frozenset({
    "mcp_transport", "mcp_request_deadline", "tool_execution", "mcp_tool_execution",
    "service_capacity", "component_cache_wait", "upstream_data_source", "unknown",
    "input_validation",
})
DIAGNOSTIC_STAGES = frozenset({
    "process_ready", "process_stopping", "started", "completed", "completed_partial",
    "failed", "client_cancelled", "transport_received", "transport_completed",
    "transport_failed", "transport_cancelled",
})
# urllib otherwise rebuilds the trusted certificate store for every HTTPS request.
# The immutable shared context keeps certificate and hostname verification enabled.
PUBLIC_TLS_CONTEXT = ssl.create_default_context()

MCP_INSTRUCTIONS = (
    "Use these read-only tools for current A-share stock and exchange-traded fund market data, intraday prices, news, "
    "official announcements, fund flows, financial metrics, batch quotes, auction facts, market overview, mechanical "
    "anomaly scans, relative strength, historical context, security status, multi-source market evidence packets, "
    "sector rankings and rotation history, overnight cross-market observations, company event timelines, fund "
    "look-through holdings, portfolio exposure aggregation, official trading-calendar facts, disclosed capital and "
    "institution-activity evidence, and "
    "public IPO subscription schedules and eligibility rules, and "
    "operational data-route health. "
    "Use search_a_share when the stock code is unclear. "
    "Use get_a_share_quote for the latest quote and get_a_share_kline for date-ranged or paginated price history. "
    "Use get_a_share_market_snapshot when market overview, a target security, and peers must be captured in one "
    "bounded request with explicit timestamp differences and source conflicts. Historical as-of reconstruction is "
    "not available unless the tool explicitly says so. "
    "When get_a_share_decision_context returns recommended_follow_up_tools, use those exact tool names and "
    "arguments to refill relevant components that missed the packet response budget before answering. "
    "For broad-market interpretation, read market_cross_checks and preserve simultaneous breadth weakness and "
    "sector relative resilience instead of collapsing them into one directional story. "
    "For stock-screening or stock-selection requests, use screen_a_share_research_candidates before naming any "
    "security. Treat its results as research candidates, not recommendations. If it returns no_candidate=true, "
    "do not force a ticker; report the failed market, history, or data-completeness gate instead. "
    "Use get_ipo_subscription_status for current IPO schedules, subscription codes, dates, issuer limits, and "
    "exchange rules. Never infer the user's account market value, board permissions, application, or winning status. "
    "For current company news, use get_a_share_news before broad web search; use get_a_share_announcements for "
    "official exchange filings. Do not use Wikipedia, encyclopedia pages, or academic-paper indexes as evidence "
    "for current company events. News results are evidence with provenance, not positive/negative judgements. "
    "Use get_a_share_limit_activity for public limit-up, limit-down, open-board, and consecutive-board facts. "
    "Use get_a_share_capital_activity for disclosed institution activity. Keep its categories separate; never infer "
    "main-force inflow, accumulation, or distribution from them. "
    "When an event may overlap disclosed activity, use get_a_share_event_timeline and treat its date links as "
    "temporal proximity only, never causation. "
    "Do not convert those mechanical counts into sentiment or trading labels. Never place trades, access brokerage "
    "accounts, issue buy/sell recommendations, or make automated financial decisions. All data is informational only "
    "and is not investment advice."
)

READ_ONLY_TOOL = ToolAnnotations(
    readOnlyHint=True,
    destructiveHint=False,
    idempotentHint=True,
    openWorldHint=False,
)


def safe_diagnostic_error(value: Any) -> str | None:
    if value is None:
        return None
    return value if isinstance(value, str) and value in DIAGNOSTIC_ERROR_TYPES else "unknown_error"


def emit_diagnostic(
    stage: str, *, request_id: str | None = None, tool: str | None = None,
    error_type: str | None = None, error_types: list[str] | None = None,
    failure_layer: str | None = None, started_at: float | None = None,
    method: str | None = None, status_code: int | None = None,
) -> dict[str, Any]:
    """One bounded JSON line for the platform archive; no free-form payload fields."""
    safe_errors = sorted({
        kind for value in [error_type, *(error_types or [])]
        if (kind := safe_diagnostic_error(value)) is not None
    })
    record = {
        "event": "sentinel_diagnostic",
        "schema_version": 1,
        "level": "warning" if safe_errors else "info",
        "observed_at": datetime.now(timezone.utc).isoformat(),
        "service": "market-gpt-tool",
        "routing_revision": ROUTING_REVISION,
        "instance_id": PROCESS_INSTANCE_ID,
        "process_started_at": PROCESS_STARTED_AT,
        "request_id": request_id if isinstance(request_id, str) and re.fullmatch(r"[0-9a-f]{32}", request_id) else None,
        "tool": tool if isinstance(tool, str) and tool in DIAGNOSTIC_TOOL_NAMES else None,
        "stage": stage if isinstance(stage, str) and stage in DIAGNOSTIC_STAGES else "unknown",
        "error_type": safe_diagnostic_error(error_type) or (safe_errors[0] if safe_errors else None),
        "error_types": safe_errors,
        "failure_layer": failure_layer if isinstance(failure_layer, str) and failure_layer in DIAGNOSTIC_FAILURE_LAYERS else ("unknown" if safe_errors else None),
        "elapsed_ms": max(0, int((perf_counter() - started_at) * 1000)) if started_at is not None else None,
        "method": method if isinstance(method, str) and method in {"POST", "GET", "DELETE", "OPTIONS", "OTHER"} else None,
        "status_code": int(status_code) if isinstance(status_code, int) and not isinstance(status_code, bool) and 100 <= status_code <= 599 else None,
    }
    REQUEST_LOGGER.log(
        logging.WARNING if safe_errors else logging.INFO,
        json.dumps(record, separators=(",", ":")),
    )
    return record


def log_request_outcome(
    request_id: str, tool: str, stage: str, error_type: str | None, started_at: float,
    *, failure_layer: str | None = None, error_types: list[str] | None = None,
) -> None:
    record = emit_diagnostic(
        stage, request_id=request_id, tool=tool, error_type=error_type,
        error_types=error_types, failure_layer=failure_layer, started_at=started_at,
    )
    with REQUEST_DIAGNOSTICS_LOCK:
        if stage == "started":
            REQUEST_DIAGNOSTICS["started"] += 1
        elif stage == "client_cancelled":
            REQUEST_DIAGNOSTICS["cancelled"] += 1
        elif stage == "failed":
            REQUEST_DIAGNOSTICS["failed"] += 1
        elif stage in {"completed", "completed_partial"}:
            REQUEST_DIAGNOSTICS["completed"] += 1
        if record["error_types"] or stage == "client_cancelled":
            RECENT_REQUEST_FAILURES.append(record)


def result_diagnostics(result: dict[str, Any]) -> tuple[str, str | None, str | None, list[str]]:
    """Classify a returned failure as a failure, including handled provider errors."""
    failed = result.get("ok") is False or result.get("data_status") == "unavailable"
    source_errors = normalize_source_errors(result.get("source_errors"))
    error_types = [safe_diagnostic_error(item.get("error_type")) or "unknown_error" for item in source_errors]
    primary = safe_diagnostic_error(result.get("error_type"))
    if primary is None:
        primary = error_types[0] if error_types else ("missing_data" if failed else None)
    stage = "failed" if failed else (
        "completed_partial" if result.get("data_status") in {"partial_data", "no_data"} else "completed"
    )
    layer = result.get("failure_layer")
    if layer is None and primary:
        layer = (
            "input_validation" if primary in {"invalid_symbol", "invalid_parameter"}
            else "service_capacity" if primary == "service_capacity"
            else "unknown" if primary == "unknown_error" else "upstream_data_source"
        )
    return stage, primary, layer, error_types


class NonBlockingFastMCP(FastMCP):
    """Keep synchronous provider work off the MCP protocol event loop."""

    def tool(self, *args, **kwargs):
        register = super().tool(*args, **kwargs)

        def decorator(fn):
            DIAGNOSTIC_TOOL_NAMES.add(fn.__name__)
            if iscoroutinefunction(fn):
                register(fn)
            else:
                @wraps(fn)
                async def nonblocking(*call_args, **call_kwargs):
                    request_id = HTTP_REQUEST_ID.get() or uuid4().hex
                    started_at = perf_counter()
                    log_request_outcome(request_id, fn.__name__, "started", None, started_at)
                    context = copy_context()
                    executor = (
                        HEALTH_REQUEST_EXECUTOR
                        if fn.__name__ == "get_market_data_health"
                        else MCP_REQUEST_EXECUTOR
                    )
                    future = executor.submit(
                        context.run, fn, *call_args, **call_kwargs
                    )
                    try:
                        result = await asyncio.wait_for(
                            asyncio.wrap_future(future),
                            timeout=MCP_RESPONSE_BUDGET_SECONDS,
                        )
                        stage, error_type, failure_layer, error_types = result_diagnostics(result)
                        log_request_outcome(
                            request_id, fn.__name__, stage, error_type, started_at,
                            failure_layer=failure_layer, error_types=error_types,
                        )
                        return {**result, "request_id": request_id}
                    except TimeoutError:
                        tool_raised_timeout = (
                            future.done()
                            and not future.cancelled()
                            and isinstance(future.exception(), TimeoutError)
                        )
                        # Cancellation only stops queued work. A running thread
                        # retains its executor slot until it really completes.
                        future.cancel()
                        result = mcp_error(
                            None,
                            HTTPException(
                                status_code=504,
                                detail=(
                                    "Tool execution reported a timeout; no market data available."
                                    if tool_raised_timeout
                                    else "MCP request exceeded its bounded response deadline."
                                ),
                            ),
                            started_at,
                            failure_layer=(
                                "tool_execution"
                                if tool_raised_timeout
                                else "mcp_request_deadline"
                            ),
                        )
                    except HTTPException as exc:
                        result = mcp_error(None, exc, started_at)
                    except asyncio.CancelledError:
                        future.cancel()
                        log_request_outcome(
                            request_id, fn.__name__, "client_cancelled", "client_cancelled", started_at,
                            failure_layer="mcp_transport",
                        )
                        raise
                    except Exception:
                        # Provider exception text can include URLs or query
                        # values, so keep both protocol and log boundary generic.
                        result = mcp_error(
                            None,
                            HTTPException(
                                status_code=502,
                                detail="Unexpected tool execution failure; no market data available.",
                            ),
                            started_at,
                            failure_layer="mcp_tool_execution",
                        )
                        result["error_type"] = "unexpected_error"
                        result["source_errors"][0]["error_type"] = "unexpected_error"
                    log_request_outcome(
                        request_id, fn.__name__, "failed", result["error_type"], started_at,
                        failure_layer=result["failure_layer"],
                    )
                    return {**result, "request_id": request_id}

                register(nonblocking)
            # Local composition and tests retain the original synchronous API.
            return fn

        return decorator


mcp = NonBlockingFastMCP(
    "Market Sentinel",
    instructions=MCP_INSTRUCTIONS,
    stateless_http=True,
    json_response=True,
    transport_security=TransportSecuritySettings(
        allowed_hosts=[
            "market-gpt-tool.onrender.com",
            "127.0.0.1:8000",
        ],
    ),
)
mcp_http_app = mcp.streamable_http_app()


@asynccontextmanager
async def lifespan(_: FastAPI):
    async with mcp.session_manager.run():
        emit_diagnostic("process_ready", started_at=PROCESS_STARTED_MONOTONIC)
        try:
            yield
        finally:
            emit_diagnostic("process_stopping", started_at=PROCESS_STARTED_MONOTONIC)


app = FastAPI(
    title="Market GPT Tool",
    version="0.24.0",
    description="A read-only A-share market data MCP service for ChatGPT.",
    lifespan=lifespan,
)


class MCPTransportDiagnostics:
    """Correlate HTTP arrival with tool outcomes without reading request bodies."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope.get("path", "").rstrip("/") != "/mcp":
            await self.app(scope, receive, send)
            return
        request_id = uuid4().hex
        token = HTTP_REQUEST_ID.set(request_id)
        started = perf_counter()
        status = None
        outcome = "transport_completed"
        method = scope.get("method")
        if method not in {"POST", "GET", "DELETE", "OPTIONS"}:
            method = "OTHER"

        def emit(stage):
            error = (
                "client_cancelled" if stage == "transport_cancelled"
                else "http_error" if stage == "transport_failed" and status is not None and status >= 400
                else "transport_error" if stage == "transport_failed" else None
            )
            record = emit_diagnostic(
                stage, request_id=request_id, method=method, status_code=status,
                started_at=started, error_type=error,
                failure_layer="mcp_transport" if error else None,
            )
            counter = {
                "transport_received": "started", "transport_completed": "completed",
                "transport_failed": "failed", "transport_cancelled": "cancelled",
            }[stage]
            with REQUEST_DIAGNOSTICS_LOCK:
                TRANSPORT_DIAGNOSTICS[counter] += 1
                if error:
                    RECENT_REQUEST_FAILURES.append(record)

        async def traced_send(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                message = {**message, "headers": [
                    *message.get("headers", []),
                    (b"x-sentinel-request-id", request_id.encode("ascii")),
                    (b"x-sentinel-instance-id", PROCESS_INSTANCE_ID.encode("ascii")),
                ]}
            await send(message)

        emit("transport_received")
        try:
            await self.app(scope, receive, traced_send)
        except asyncio.CancelledError:
            outcome = "transport_cancelled"
            raise
        except Exception:
            outcome = "transport_failed"
            raise
        finally:
            if outcome == "transport_completed" and (status is None or status >= 400):
                outcome = "transport_failed"
            emit(outcome)
            HTTP_REQUEST_ID.reset(token)


app.add_middleware(MCPTransportDiagnostics)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST", "DELETE"],
    allow_headers=["Content-Type", "Mcp-Session-Id", "Last-Event-ID", "Authorization"],
)


QUOTE_COLUMNS = {
    "股票代码": "symbol",
    "股票名称": "name",
    "最新价": "price",
    "涨跌幅": "change_pct",
    "涨跌额": "change",
    "成交量": "volume",
    "成交额": "turnover",
    "振幅": "amplitude",
    "最高": "high",
    "最低": "low",
    "今开": "open",
    "昨收": "previous_close",
    "换手率": "turnover_rate",
    "市盈率-动态": "pe_dynamic",
    "市净率": "pb",
    "总市值": "total_market_value",
    "流通市值": "circulating_market_value",
}

KLINE_COLUMNS = {
    "日期": "date",
    "开盘": "open",
    "收盘": "close",
    "最高": "high",
    "最低": "low",
    "成交量": "volume",
    "成交额": "turnover",
    "振幅": "amplitude",
    "涨跌幅": "change_pct",
    "涨跌额": "change",
    "换手率": "turnover_rate",
}

KLINE_PERIODS = {
    "daily": 101,
    "weekly": 102,
    "monthly": 103,
    "1m": 1,
    "5m": 5,
    "15m": 15,
    "30m": 30,
    "60m": 60,
}

KLINE_ADJUSTMENTS = {
    "none": {"eastmoney_fqt": 0, "label": "unadjusted"},
    "forward": {"eastmoney_fqt": 1, "label": "forward_adjusted"},
    "backward": {"eastmoney_fqt": 2, "label": "backward_adjusted"},
}

EASTMONEY_FIELDS = ",".join(
    [
        "f57",
        "f58",
        "f43",
        "f169",
        "f170",
        "f46",
        "f44",
        "f45",
        "f47",
        "f48",
        "f60",
        "f168",
        "f162",
        "f167",
        "f116",
        "f117",
        "f124",
    ]
)

QUOTE_RESPONSE_FIELDS = (
    "symbol",
    "name",
    "price",
    "change",
    "change_pct",
    "open",
    "high",
    "low",
    "previous_close",
    "volume",
    "volume_unit",
    "turnover",
    "turnover_unit",
    "total_market_value",
    "total_market_value_unit",
    "circulating_market_value",
    "circulating_market_value_unit",
)

KLINE_RESPONSE_FIELDS = (
    "date",
    "open",
    "close",
    "high",
    "low",
    "volume",
    "volume_unit",
    "turnover",
    "turnover_unit",
    "change_pct",
)

KLINE_RAW_RESPONSE_FIELDS = (
    *KLINE_RESPONSE_FIELDS,
    "amplitude",
    "change",
    "turnover_rate",
)

FINANCIAL_RESPONSE_FIELDS = {
    "REPORT_DATE": "report_period",
    "REPORT_TYPE": "report_type",
    "NOTICE_DATE": "notice_date",
    "TOTALOPERATEREVE": "revenue",
    "TOTALOPERATEREVETZ": "revenue_yoy_pct",
    "PARENTNETPROFIT": "net_profit",
    "PARENTNETPROFITTZ": "net_profit_yoy_pct",
    "EPSJB": "basic_eps",
    "BPS": "net_assets_per_share",
    "ROEJQ": "roe_weighted_pct",
    "XSMLL": "gross_margin_pct",
    "ZCFZL": "debt_asset_ratio_pct",
    "MGJYXJJE": "operating_cash_flow_per_share",
}

INDEX_SECIDS = ",".join(
    (
        "1.000001",  # 上证指数
        "0.399001",  # 深证成指
        "0.399006",  # 创业板指
        "1.000688",  # 科创 50
        "1.000300",  # 沪深 300
        "1.000905",  # 中证 500
        "0.399852",  # 中证 1000
        "2.932000",  # 中证 2000
        "1.000016",  # 上证 50
        "1.000922",  # 中证红利
    )
)
PRIMARY_INDEX_SYMBOLS = {"000001", "399001", "399006"}
OVERVIEW_INDEX_SYMBOLS = {
    "000001",
    "399001",
    "399006",
    "000688",
    "000300",
    "000905",
    "399852",
    "932000",
    "000016",
    "000922",
}
TENCENT_INDEX_CODES = ",".join(
    (
        "sh000001",
        "sz399001",
        "sz399006",
        "sh000688",
        "sh000300",
        "sh000905",
        "sz399852",
        "sh932000",
        "sh000016",
        "sh000922",
    )
)
MARKET_QUOTE_FS = "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23"
MARKET_QUOTE_FIELDS = "f12,f14,f2,f3,f5,f6,f8,f15,f16,f17,f18,f20,f124"
BATCH_QUOTE_FIELDS = "f12,f13,f14,f2,f3,f4,f5,f6,f7,f8,f10,f15,f16,f17,f18,f20,f21,f124"
INDEX_SECID_BY_SYMBOL = {
    "000001": "1.000001",
    "399001": "0.399001",
    "399006": "0.399006",
    "000688": "1.000688",
    "000300": "1.000300",
    "000905": "1.000905",
    "399852": "0.399852",
    "932000": "2.932000",
    "000016": "1.000016",
    "000922": "1.000922",
    "899050": "0.899050",
}
INDEX_IDENTITY = {
    "000001": {
        "expected_name": "SSE Composite",
        "exchange": "SSE",
        "index_role": "primary",
    },
    "399001": {
        "expected_name": "Shenzhen Component",
        "exchange": "SZSE",
        "index_role": "primary",
    },
    "399006": {"expected_name": "ChiNext", "exchange": "SZSE", "index_role": "primary"},
    "000688": {"expected_name": "STAR 50", "exchange": "SSE", "index_role": "style"},
    "000300": {"expected_name": "CSI 300", "exchange": "SSE", "index_role": "style"},
    "000905": {"expected_name": "CSI 500", "exchange": "SSE", "index_role": "style"},
    "399852": {"expected_name": "CSI 1000", "exchange": "SZSE", "index_role": "style"},
    "932000": {"expected_name": "CSI 2000", "exchange": "SSE", "index_role": "style"},
    "000016": {"expected_name": "SSE 50", "exchange": "SSE", "index_role": "style"},
    "000922": {
        "expected_name": "CSI Dividend",
        "exchange": "SSE",
        "index_role": "style",
    },
}
SECTOR_TYPE_CONFIG = {
    "industry": "m:90+t:2",
    "concept": "m:90+t:3",
}
MARKET_TIMEZONE = timezone(timedelta(hours=8))
A_SHARE_CALENDAR_SOURCES = {
    "closure_schedule": "https://www.sse.com.cn/disclosure/dealinstruc/closed/",
    "trading_rules": "https://www.sse.com.cn/lawandrules/sselawsrules2025/trade/universal/c/c_20260424_10816492.shtml",
}
A_SHARE_CALENDAR_REVISION = "sse_2026_schedule_published_2025-12-22"
A_SHARE_2026_HOLIDAYS = {
    date(2026, 1, 1): "New Year's Day",
    date(2026, 1, 2): "New Year's Day",
    **{date(2026, 2, day): "Spring Festival" for day in range(16, 24)},
    date(2026, 4, 6): "Qingming Festival",
    **{date(2026, 5, day): "Labour Day" for day in range(1, 6)},
    date(2026, 6, 19): "Dragon Boat Festival",
    date(2026, 9, 25): "Mid-Autumn Festival",
    **{date(2026, 10, day): "National Day" for day in range(1, 8)},
}
A_SHARE_SUPPORTED_CALENDAR_YEARS = {2026}

SYMBOL_PATTERN = re.compile(r"^\d{6}$")
INDUSTRY_LEVEL_PATTERN = re.compile(
    r"^(?P<industry_name>.+?)(?P<industry_level>[ⅠⅡⅢ])$"
)
INDUSTRY_LEVEL_RANK = {"Ⅰ": 1, "Ⅱ": 2, "Ⅲ": 3}

# These codes are listed on the Shanghai and Shenzhen exchanges rather than being
# ordinary company shares.  Keeping the prefixes here prevents a Shanghai ETF such
# as 512760 from being sent to public sources as the incorrect sz512760 / 0.512760.
ETF_PREFIXES = (
    "510",
    "511",
    "512",
    "513",
    "515",
    "516",
    "517",
    "518",
    "560",
    "561",
    "562",
    "563",
    "588",
    "159",
)
LOF_PREFIXES = (
    "501",
    "502",
    "160",
    "161",
    "162",
    "163",
    "164",
    "165",
    "166",
    "167",
    "168",
    "169",
)

TOOL_CACHE: dict[str, dict[str, Any]] = {}
TOOL_CACHE_LOCK = Lock()
TOOL_CACHE_INFLIGHT: dict[str, dict[str, Any]] = {}
TOOL_CACHE_MAX_ENTRIES = 512
SOURCE_HEALTH: dict[str, dict[str, Any]] = {}
SOURCE_HEALTH_LOCK = Lock()
PREFERRED_ROUTE_HEALTH: dict[str, dict[str, Any]] = {}
PREFERRED_ROUTE_HEALTH_LOCK = Lock()


class BoundedResearchExecutor(ThreadPoolExecutor):
    """Bound running plus queued work; reject overload without blocking callers."""

    def __init__(self, max_workers: int, max_pending: int):
        super().__init__(max_workers=max_workers)
        self.slots = BoundedSemaphore(max_pending)

    def submit(self, fn, /, *args, **kwargs):
        if not self.slots.acquire(blocking=False):
            rejected = Future()
            rejected.set_exception(
                HTTPException(
                    status_code=503,
                    detail="Research capacity busy; retry only missing components in a smaller batch.",
                )
            )
            return rejected
        try:
            future = super().submit(fn, *args, **kwargs)
        except BaseException:
            self.slots.release()
            raise
        future.add_done_callback(lambda _: self.slots.release())
        return future


PUBLIC_SOURCE_EXECUTOR = BoundedResearchExecutor(max_workers=16, max_pending=32)
PUBLIC_MARKET_HTTP_CLIENT = httpx.Client(
    verify=PUBLIC_TLS_CONTEXT,
    headers={
        "User-Agent": "Mozilla/5.0",
        "Accept": "application/json, text/plain, */*",
    },
    timeout=3,
    limits=httpx.Limits(max_connections=24, max_keepalive_connections=24),
)
SINA_AUX_EXECUTOR = ThreadPoolExecutor(max_workers=4)
TENCENT_KLINE_EXECUTOR = ThreadPoolExecutor(max_workers=8)
# Composite tools can fan out into several slow public routes. Keep those pools
# bounded and reusable so concurrent MCP calls do not create an unbounded tree
# of short-lived threads.
COMPOSITE_TOOL_EXECUTOR = ThreadPoolExecutor(max_workers=16)
FUND_COMPONENT_EXECUTOR = ThreadPoolExecutor(max_workers=12)
SECURITY_REFERENCE_EXECUTOR = ThreadPoolExecutor(max_workers=6)
# Keep packet orchestration separate from the pools used by nested components.
DECISION_COMPONENT_EXECUTOR = BoundedResearchExecutor(max_workers=12, max_pending=24)
# Reject excess requests rather than queueing another full packet budget.
MCP_REQUEST_EXECUTOR = BoundedResearchExecutor(max_workers=4, max_pending=4)
# Health is process-local and must remain available while provider work is busy.
HEALTH_REQUEST_EXECUTOR = BoundedResearchExecutor(max_workers=1, max_pending=2)
QUOTE_SOURCE_EXECUTOR = BoundedResearchExecutor(max_workers=8, max_pending=16)
NEWS_SOURCE_EXECUTOR = BoundedResearchExecutor(max_workers=4, max_pending=12)
SECURITY_REFERENCE_SOURCE_EXECUTOR = BoundedResearchExecutor(max_workers=6, max_pending=18)
OVERVIEW_RECOVERY_EXECUTOR = BoundedResearchExecutor(max_workers=4, max_pending=8)
NEWS_SOURCE_BUDGET_SECONDS = 5.5


def normalize_symbol(symbol: str) -> str:
    normalized = symbol.strip()
    if not SYMBOL_PATTERN.fullmatch(normalized):
        raise HTTPException(
            status_code=400,
            detail="symbol must be a six-digit mainland stock or exchange-listed fund code.",
        )
    return normalized


def security_metadata(symbol: str) -> dict[str, str]:
    """Classify a listed security and centralize source-specific market prefixes."""
    symbol = normalize_symbol(symbol)
    if symbol.startswith(("920", "4", "8")):
        exchange = "BSE"
        exchange_name = "Beijing Stock Exchange"
        market_prefix = "bj"
        eastmoney_market = "0"
        eastmoney_suffix = "BJ"
    elif symbol.startswith(("5", "6", "9")):
        exchange = "SSE"
        exchange_name = "Shanghai Stock Exchange"
        market_prefix = "sh"
        eastmoney_market = "1"
        eastmoney_suffix = "SH"
    elif symbol.startswith(("0", "1", "2", "3")):
        exchange = "SZSE"
        exchange_name = "Shenzhen Stock Exchange"
        market_prefix = "sz"
        eastmoney_market = "0"
        eastmoney_suffix = "SZ"
    else:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported mainland exchange code: {symbol}",
        )

    if symbol.startswith(ETF_PREFIXES):
        security_type = "etf"
    elif symbol.startswith(LOF_PREFIXES):
        security_type = "lof"
    else:
        security_type = "a_share"

    return {
        "symbol": symbol,
        "security_type": security_type,
        "exchange": exchange,
        "exchange_name": exchange_name,
        "market_prefix": market_prefix,
        "eastmoney_market": eastmoney_market,
        "eastmoney_suffix": eastmoney_suffix,
    }


def batch_security_metadata(identifier: Any) -> dict[str, str]:
    """Classify a batch item, allowing an explicit index: prefix for ambiguous codes."""
    raw_identifier = str(identifier).strip()
    if raw_identifier.lower().startswith("index:"):
        symbol = normalize_symbol(raw_identifier.split(":", 1)[1])
        secid = INDEX_SECID_BY_SYMBOL.get(symbol)
        if secid is None:
            raise HTTPException(
                status_code=400,
                detail=(
                    "Unsupported index code. Use index: with one of the public indices returned by "
                    "get_a_share_market_overview."
                ),
            )
        exchange = (
            "BSE" if symbol == "899050" else "SZSE" if secid.startswith("0.") else "SSE"
        )
        return {
            "identifier": raw_identifier,
            "symbol": symbol,
            "security_type": "index",
            "exchange": exchange,
            "exchange_name": "Index quote",
            "eastmoney_secid": secid,
        }

    security = security_metadata(raw_identifier)
    return {
        "identifier": raw_identifier,
        **security,
        "eastmoney_secid": eastmoney_secid(raw_identifier),
    }


def enrich_index_identity(index: dict[str, Any]) -> dict[str, Any]:
    symbol = str(index.get("symbol") or "")
    identity = INDEX_IDENTITY.get(symbol, {})
    return {
        **index,
        "identifier": f"index:{symbol}" if symbol else None,
        "eastmoney_secid": INDEX_SECID_BY_SYMBOL.get(symbol),
        "exchange": identity.get("exchange"),
        "index_role": identity.get("index_role"),
        "expected_name": identity.get("expected_name"),
    }


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def cache_key(tool_name: str, parameters: Any) -> str:
    return f"{tool_name}:{json.dumps(parameters, ensure_ascii=False, sort_keys=True, default=str)}"


def prune_tool_cache_locked(incoming_key: str) -> None:
    """Keep the in-process success cache bounded without touching in-flight work."""
    if incoming_key in TOOL_CACHE:
        return
    while len(TOOL_CACHE) >= TOOL_CACHE_MAX_ENTRIES:
        oldest_key = min(
            TOOL_CACHE,
            key=lambda key: TOOL_CACHE[key]["created_at"],
        )
        TOOL_CACHE.pop(oldest_key, None)


def get_cached_tool_data(
    key: str,
    ttl_seconds: int,
    loader: Any,
    *,
    inflight_wait_timeout_seconds: float | None = 12,
    partial_ttl_seconds: int | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    while True:
        now = datetime.now(timezone.utc)
        with TOOL_CACHE_LOCK:
            cached = TOOL_CACHE.get(key)
            if cached is not None:
                age_seconds = (now - cached["created_at"]).total_seconds()
                effective_ttl_seconds = (
                    partial_ttl_seconds
                    if partial_ttl_seconds is not None
                    and cached["data"].get("data_status") in {"partial_data", "no_data", "unavailable"}
                    else ttl_seconds
                )
                if age_seconds <= effective_ttl_seconds:
                    return (
                        deepcopy(cached["data"]),
                        {
                            "cache_hit": True,
                            "cache_created_at": cached["created_at"].isoformat(),
                            "cache_age_seconds": round(age_seconds, 3),
                        },
                    )
            entry = TOOL_CACHE_INFLIGHT.get(key)
            if entry is None:
                entry = {"event": Event(), "waiters": 0, "error": None}
                TOOL_CACHE_INFLIGHT[key] = entry
                break
            entry["waiters"] += 1
        # The owner runs its loader without holding a cache lock. Exact-key
        # duplicates wait, while nested loaders for other keys stay independent.
        completed = entry["event"].wait(timeout=inflight_wait_timeout_seconds)
        if not completed:
            with TOOL_CACHE_LOCK:
                entry["waiters"] -= 1
            raise HTTPException(
                status_code=504,
                detail=(
                    "An in-flight cache refresh exceeded the "
                    f"{inflight_wait_timeout_seconds:g} second component wait budget."
                ),
            )
        with TOOL_CACHE_LOCK:
            error = entry["error"]
            entry["waiters"] -= 1
            if entry["waiters"] == 0 and TOOL_CACHE_INFLIGHT.get(key) is entry:
                TOOL_CACHE_INFLIGHT.pop(key, None)
        if error is not None:
            error_kind, status_code, detail = error
            if error_kind == "http":
                raise HTTPException(status_code=status_code, detail=detail)
            raise RuntimeError(detail)

    try:
        data = loader()
        created_at = datetime.now(timezone.utc)
        with TOOL_CACHE_LOCK:
            prune_tool_cache_locked(key)
            TOOL_CACHE[key] = {"created_at": created_at, "data": deepcopy(data)}
        return (
            data,
            {
                "cache_hit": False,
                "cache_created_at": created_at.isoformat(),
                "cache_age_seconds": 0.0,
            },
        )
    except HTTPException as exc:
        with TOOL_CACHE_LOCK:
            entry["error"] = ("http", exc.status_code, str(exc.detail))
        raise
    except Exception as exc:
        with TOOL_CACHE_LOCK:
            entry["error"] = ("exception", 502, str(exc))
        raise
    finally:
        with TOOL_CACHE_LOCK:
            entry["event"].set()
            if entry["waiters"] == 0 and TOOL_CACHE_INFLIGHT.get(key) is entry:
                TOOL_CACHE_INFLIGHT.pop(key, None)


def get_cached_tool_snapshot(
    key: str, max_age_seconds: int
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    now = datetime.now(timezone.utc)
    with TOOL_CACHE_LOCK:
        cached = TOOL_CACHE.get(key)
        if cached is None:
            return None
        age_seconds = (now - cached["created_at"]).total_seconds()
        if age_seconds > max_age_seconds:
            return None
        return (
            deepcopy(cached["data"]),
            {
                "cache_hit": True,
                "cache_created_at": cached["created_at"].isoformat(),
                "cache_age_seconds": round(age_seconds, 3),
            },
        )


def get_cached_component_with_stale(
    key: str,
    ttl_seconds: int,
    max_stale_age_seconds: int,
    loader: Any,
    *,
    inflight_wait_timeout_seconds: float | None = 12,
) -> dict[str, Any]:
    """Share component refreshes and preserve a recent honest fallback on transient failure."""
    try:
        data, _ = get_cached_tool_data(
            key,
            ttl_seconds,
            loader,
            inflight_wait_timeout_seconds=inflight_wait_timeout_seconds,
        )
        return data
    except HTTPException as exc:
        stale = get_cached_tool_snapshot(key, max_stale_age_seconds)
        if stale is None:
            raise
        data, cache = stale
        data["served_from_stale_cache"] = True
        data["stale_cache_age_seconds"] = cache["cache_age_seconds"]
        data.setdefault("source_errors", []).append(
            f"live_refresh: {exc.detail}; using recent component cache"
        )
        return data


def source_name_from_url(url: str) -> str:
    text = url.lower()
    if "eastmoney" in text:
        return "eastmoney"
    if "gtimg" in text or "qq.com" in text:
        return "tencent"
    if "sina" in text:
        return "sina"
    if "legulegu.com" in text:
        return "legulegu"
    return "public_market_source"


def record_source_health(
    source: str, success: bool, latency_ms: int, error: str | None = None
) -> None:
    now = now_iso()
    with SOURCE_HEALTH_LOCK:
        state = SOURCE_HEALTH.setdefault(
            source,
            {
                "attempt_count": 0,
                "success_count": 0,
                "failure_count": 0,
                "average_latency_ms": 0.0,
                "last_success_at": None,
                "last_error_at": None,
                "last_error": None,
                "consecutive_failures": 0,
            },
        )
        state["attempt_count"] += 1
        previous_average = state["average_latency_ms"]
        state["average_latency_ms"] = round(
            (previous_average * (state["attempt_count"] - 1) + latency_ms)
            / state["attempt_count"],
            2,
        )
        if success:
            state["success_count"] += 1
            state["last_success_at"] = now
            state["consecutive_failures"] = 0
        else:
            state["failure_count"] += 1
            state["last_error_at"] = now
            state["last_error"] = error
            state["consecutive_failures"] = state.get("consecutive_failures", 0) + 1


def source_is_temporarily_degraded(
    source: str, min_consecutive_failures: int = 2, cooldown_seconds: int = 90
) -> bool:
    """Use recent observed failures as a short-lived circuit-breaker signal."""
    with SOURCE_HEALTH_LOCK:
        state = deepcopy(SOURCE_HEALTH.get(source))
    if not state or state.get("consecutive_failures", 0) < min_consecutive_failures:
        return False
    last_error_at = state.get("last_error_at")
    if not last_error_at:
        return False
    try:
        error_time = datetime.fromisoformat(str(last_error_at))
    except ValueError:
        return False
    return (datetime.now(timezone.utc) - error_time).total_seconds() <= cooldown_seconds


def record_preferred_route_health(
    route: str, success: bool, error: str | None = None
) -> None:
    with PREFERRED_ROUTE_HEALTH_LOCK:
        state = PREFERRED_ROUTE_HEALTH.setdefault(
            route,
            {
                "attempt_count": 0,
                "success_count": 0,
                "failure_count": 0,
                "consecutive_failures": 0,
                "last_success_at": None,
                "last_error_at": None,
                "last_error": None,
            },
        )
        state["attempt_count"] += 1
        if success:
            state["success_count"] += 1
            state["consecutive_failures"] = 0
            state["last_success_at"] = now_iso()
        else:
            state["failure_count"] += 1
            state["consecutive_failures"] += 1
            state["last_error_at"] = now_iso()
            state["last_error"] = error


def preferred_route_is_temporarily_degraded(
    route: str, min_consecutive_failures: int = 2, cooldown_seconds: int = 90
) -> bool:
    with PREFERRED_ROUTE_HEALTH_LOCK:
        state = deepcopy(PREFERRED_ROUTE_HEALTH.get(route))
    if not state or state.get("consecutive_failures", 0) < min_consecutive_failures:
        return False
    last_error_at = state.get("last_error_at")
    if not last_error_at:
        return False
    try:
        error_time = datetime.fromisoformat(str(last_error_at))
    except ValueError:
        return False
    return (datetime.now(timezone.utc) - error_time).total_seconds() <= cooldown_seconds


def classify_error_type(message: Any, status_code: int | None = None) -> str:
    text = str(message).lower()
    if "capacity busy" in text:
        return "service_capacity"
    if status_code == 504 or "timeout" in text or "timed out" in text or "exceeded" in text:
        return "timeout"
    if "quote_missing_essential_price" in text:
        return "missing_data"
    if any(token in text for token in ("issuer mismatch", "issuer identity", "identity mismatch")):
        return "source_contract_error"
    if status_code == 404 or "not found" in text or "not_found" in text:
        return "not_found"
    if status_code in {400, 422}:
        return "invalid_symbol" if re.search(r"\bsymbols?\b", text) else "invalid_parameter"
    if status_code == 429 or "429" in text or "rate limit" in text or "rate_limited" in text:
        return "rate_limited"
    if any(
        token in text
        for token in (
            "remote end closed", "connection reset", "connection refused",
            "name resolution", "getaddrinfo", "network is unreachable",
        )
    ):
        return "network_error"
    if "json" in text or "unexpected" in text or "format" in text or "parse" in text:
        return "parse_error"
    if status_code in {502, 503} or "502" in text or "503" in text or "upstream" in text:
        return "upstream_5xx"
    return "network_error"


def race_public_sources(
    source_getters: tuple[tuple[str, Any], ...], timeout_seconds: float
) -> tuple[Any, str, list[str]]:
    """Return the first successful independent source without serial failure delay."""
    futures = {
        PUBLIC_SOURCE_EXECUTOR.submit(getter): source
        for source, getter in source_getters
    }
    pending = set(futures)
    errors: list[str] = []
    status_codes: list[int] = []
    source_order = {source: index for index, (source, _) in enumerate(source_getters)}
    deadline = perf_counter() + timeout_seconds
    while pending:
        remaining = deadline - perf_counter()
        if remaining <= 0:
            break
        completed, pending = wait(
            pending, timeout=remaining, return_when=FIRST_COMPLETED
        )
        if not completed:
            break
        for future in sorted(completed, key=lambda item: source_order[futures[item]]):
            source = futures[future]
            try:
                result = future.result()
                for unused in pending:
                    unused.cancel()
                return result, source, errors
            except HTTPException as exc:
                errors.append(f"{source}: {exc.detail}")
                status_codes.append(exc.status_code)
            except Exception as exc:  # pragma: no cover - defensive source boundary
                errors.append(f"{source}: {exc}")
                status_codes.append(502)
    for future in pending:
        future.cancel()
        errors.append(
            f"{futures[future]}: request exceeded the {timeout_seconds:g} second budget"
        )
        status_codes.append(502)
    status_code = (
        404 if status_codes and all(code == 404 for code in status_codes) else 502
    )
    raise HTTPException(
        status_code=status_code,
        detail="; ".join(errors) or "All public market sources are unavailable.",
    )


def prefer_primary_public_source(
    primary: tuple[str, Any],
    fallback: tuple[str, Any],
    timeout_seconds: float,
    degradation_route: str | None = None,
    executor: Any = None,
) -> tuple[Any, str, list[str]]:
    """Prefetch a fallback concurrently without discarding a healthy richer primary."""
    primary_source, primary_getter = primary
    fallback_source, fallback_getter = fallback
    futures = {
        (executor or PUBLIC_SOURCE_EXECUTOR).submit(primary_getter): primary_source,
        (executor or PUBLIC_SOURCE_EXECUTOR).submit(fallback_getter): fallback_source,
    }
    pending = set(futures)
    errors: list[str] = []
    status_codes: list[int] = []
    fallback_payload: Any = None
    deadline = perf_counter() + timeout_seconds
    while pending:
        remaining = deadline - perf_counter()
        if remaining <= 0:
            break
        completed, pending = wait(
            pending, timeout=remaining, return_when=FIRST_COMPLETED
        )
        if not completed:
            break
        for future in sorted(
            completed, key=lambda item: futures[item] != primary_source
        ):
            source = futures[future]
            try:
                payload = future.result()
                if source == primary_source:
                    return payload, source, errors
                fallback_payload = payload
            except HTTPException as exc:
                errors.append(f"{source}: {exc.detail}")
                status_codes.append(exc.status_code)
            except Exception as exc:  # pragma: no cover - defensive source boundary
                errors.append(f"{source}: {exc}")
                status_codes.append(502)
        primary_pending = any(futures[future] == primary_source for future in pending)
        route_degraded = (
            preferred_route_is_temporarily_degraded(degradation_route)
            if degradation_route
            else source_is_temporarily_degraded(primary_source)
        )
        if fallback_payload is not None and primary_pending and route_degraded:
            for future in pending:
                if futures[future] == primary_source:
                    future.cancel()
            errors.append(
                f"{primary_source}: adaptive fast fallback used after repeated recent source failures"
            )
            return fallback_payload, fallback_source, errors
        if fallback_payload is not None and not primary_pending:
            return fallback_payload, fallback_source, errors
    for future in pending:
        future.cancel()
        errors.append(
            f"{futures[future]}: request exceeded the {timeout_seconds:g} second budget"
        )
        status_codes.append(502)
    if fallback_payload is not None:
        return fallback_payload, fallback_source, errors
    status_code = (
        404 if status_codes and all(code == 404 for code in status_codes) else 502
    )
    raise HTTPException(
        status_code=status_code,
        detail="; ".join(errors)
        or "Both preferred and fallback sources are unavailable.",
    )


def normalize_sources(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        return [value]
    if isinstance(value, list):
        return [str(item) for item in value]
    return [str(value)]


def normalize_source_errors(value: Any) -> list[dict[str, str]]:
    if not value:
        return []
    raw_errors = value if isinstance(value, list) else [value]
    normalized = []
    for item in raw_errors:
        if isinstance(item, dict):
            message = str(item.get("message") or item.get("error") or item)
            normalized.append(
                {
                    "source": str(item.get("source") or "public_market_source"),
                    "error_type": str(
                        item.get("error_type") or classify_error_type(message)
                    ),
                    "message": message,
                }
            )
            continue
        message = str(item)
        source = message.split(":", 1)[0] if ":" in message else "public_market_source"
        normalized.append(
            {
                "source": source,
                "error_type": classify_error_type(message),
                "message": message,
            }
        )
    return normalized


def infer_trade_date(data: dict[str, Any], market_time: str | None) -> str | None:
    trade_date = data.get("trade_date") or data.get("latest_trade_date")
    if trade_date:
        return str(trade_date)[:10]
    return market_time[:10] if market_time and len(market_time) >= 10 else None


def staleness_basis_for(
    market_time: str | None,
    trade_date: str | None,
    market_status: str,
    is_stale: bool,
) -> str:
    """Explain which market-time state the stale flag is evaluated against."""
    parsed = parse_market_datetime(market_time)
    now = datetime.now(MARKET_TIMEZONE)
    if is_stale:
        return "current_session_freshness_window"
    if parsed is not None:
        if (
            market_status not in {"open", "lunch_break"}
            and parsed.hour == 15
            and parsed.minute == 0
        ):
            return "completed_session_final"
        if market_status in {"open", "lunch_break"} and parsed.date() == now.date():
            return "current_session_observation"
        return "latest_available_market_observation"
    if trade_date:
        return "trade_date_only"
    return "unavailable"


def standardize_tool_success(
    data: dict[str, Any], started_at: float, cache: dict[str, Any] | None = None
) -> dict[str, Any]:
    tool_queried_at = now_iso()
    content = deepcopy(data)
    content.setdefault(
        "snapshot_id",
        f"snapshot-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')}",
    )
    content.setdefault("source_updated_at", None)
    content.setdefault("missing_fields", [])
    content.setdefault("conflicts", [])
    content.setdefault("data_status", "full_data")
    if content["data_status"] == "full_data" and (
        content["missing_fields"] or content["conflicts"]
        or str(content.get("coverage_status") or "").startswith("partial")
    ):
        content["data_status"] = "partial_data"
    content.setdefault("detail_level", "summary")
    market_time = (
        content.get("market_time")
        or content.get("quote_time")
        or content.get("latest_market_time")
    )
    trade_date = infer_trade_date(content, market_time)
    market_status = market_status_at()
    source_time = parse_market_datetime(market_time)
    source_age_seconds = (
        max(0.0, (datetime.now(MARKET_TIMEZONE) - source_time).total_seconds())
        if source_time is not None
        else None
    )
    is_stale = bool(content.get("is_stale"))
    stale_reason = content.get("stale_reason")
    if market_time:
        if is_market_time_stale(market_time):
            is_stale = True
            stale_reason = stale_reason or "market_time_outside_verified_session"
    elif (
        trade_date
        and market_status in {"open", "lunch_break"}
        and trade_date < datetime.now(MARKET_TIMEZONE).date().isoformat()
    ):
        is_stale = True
        stale_reason = "previous_trade_day_data_during_open_market"

    cache = cache or {
        "cache_hit": False,
        "cache_created_at": tool_queried_at,
        "cache_age_seconds": 0.0,
    }
    source_fetch_time = (
        content.get("source_fetch_time")
        or content.get("queried_at")
        or cache.get("cache_created_at")
        or tool_queried_at
    )
    staleness_basis = staleness_basis_for(
        market_time,
        trade_date,
        market_status,
        is_stale,
    )
    content.update(
        {
            "effective_market_time": market_time,
            "source_fetch_time": source_fetch_time,
            "tool_queried_at": tool_queried_at,
            "staleness_basis": staleness_basis,
            # Backward-compatible alias. New callers should use tool_queried_at.
            "queried_at": tool_queried_at,
        }
    )
    result = {"ok": True, **content}
    result.update(
        {
            "market_status": market_status,
            "trade_date": trade_date,
            "effective_market_time": market_time,
            "market_time": market_time,
            "source_fetch_time": source_fetch_time,
            "tool_queried_at": tool_queried_at,
            "queried_at": tool_queried_at,
            "source": normalize_sources(content.get("source")),
            "source_errors": normalize_source_errors(content.get("source_errors")),
            "is_stale": is_stale,
            "stale_reason": stale_reason,
            "staleness_basis": staleness_basis,
            "data_age_seconds": round(source_age_seconds, 3)
            if source_age_seconds is not None
            else cache["cache_age_seconds"],
            "latency_ms": int((perf_counter() - started_at) * 1000),
            **cache,
            "data": content,
        }
    )
    return result


def format_market_time(value: Any) -> str | None:
    if value in (None, "", "-"):
        return None
    text = str(value).strip()
    if re.fullmatch(r"\d{14}", text):
        return (
            datetime.strptime(text, "%Y%m%d%H%M%S")
            .replace(tzinfo=MARKET_TIMEZONE)
            .isoformat()
        )
    if re.fullmatch(r"\d{8}", text):
        return (
            datetime.strptime(text, "%Y%m%d")
            .replace(tzinfo=MARKET_TIMEZONE)
            .isoformat()
        )
    for pattern in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return (
                datetime.strptime(text, pattern)
                .replace(tzinfo=MARKET_TIMEZONE)
                .isoformat()
            )
        except ValueError:
            pass
    return text


def format_unix_market_time(value: Any) -> str | None:
    try:
        return (
            datetime.fromtimestamp(float(value), timezone.utc)
            .astimezone(MARKET_TIMEZONE)
            .isoformat()
        )
    except (TypeError, ValueError, OSError):
        return None


def derive_quote_timestamps(source_updated_at: str | None) -> dict[str, str | None]:
    result = {
        "trade_date": None,
        "quote_time": None,
        "source_updated_at": source_updated_at,
    }
    if not source_updated_at:
        return result

    try:
        updated = datetime.fromisoformat(source_updated_at)
    except ValueError:
        return result

    result["trade_date"] = updated.date().isoformat()
    minutes = updated.hour * 60 + updated.minute
    if 9 * 60 + 30 <= minutes <= 11 * 60 + 30:
        quote_time = updated
    elif 11 * 60 + 30 < minutes < 13 * 60:
        quote_time = updated.replace(hour=11, minute=30, second=0, microsecond=0)
    elif 13 * 60 <= minutes <= 15 * 60:
        quote_time = updated
    elif minutes > 15 * 60:
        quote_time = updated.replace(hour=15, minute=0, second=0, microsecond=0)
    else:
        quote_time = None

    result["quote_time"] = quote_time.isoformat() if quote_time else None
    return result


def market_time_from_source_update(source_updated_at: str | None) -> str | None:
    return derive_quote_timestamps(source_updated_at)["quote_time"]


def clean_value(value: Any) -> Any:
    if value is None:
        return None
    if type(value).__name__ in {"NAType", "NaTType"}:
        return None
    try:
        if bool(value != value):
            return None
    except (TypeError, ValueError):
        pass
    if hasattr(value, "item"):
        return value.item()
    return value


def row_to_dict(row: Any, columns: dict[str, str]) -> dict[str, Any]:
    available_columns = getattr(row, "index", row)
    return {
        output_key: clean_value(row.get(input_key))
        for input_key, output_key in columns.items()
        if input_key in available_columns
    }


def scaled(value: Any, divisor: float = 100) -> Any:
    if value in (None, "-", ""):
        return None
    return clean_value(value / divisor)


def eastmoney_secid(symbol: str) -> str:
    security = security_metadata(symbol)
    return f"{security['eastmoney_market']}.{security['symbol']}"


def market_symbol(symbol: str) -> str:
    security = security_metadata(symbol)
    return f"{security['market_prefix']}{security['symbol']}"


def to_number(value: Any) -> float | None:
    if value in (None, "-", ""):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def read_market_text(
    url: str, referer: str, timeout: int = 3, encoding: str = "gbk"
) -> str:
    request = Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0",
            "Referer": referer,
        },
    )
    started_at = perf_counter()
    source = source_name_from_url(url)
    try:
        # Callers construct URLs from a fixed quote-provider host list.
        with urlopen(request, timeout=timeout, context=PUBLIC_TLS_CONTEXT) as response:  # nosec B310
            text = response.read().decode(encoding, errors="replace")
        record_source_health(source, True, int((perf_counter() - started_at) * 1000))
        return text
    except OSError as exc:
        record_source_health(
            source, False, int((perf_counter() - started_at) * 1000), str(exc)
        )
        raise


def is_transient_public_read_error(exc: Exception) -> bool:
    """Only retry a small allowlist of transient read-only transport failures."""
    if isinstance(exc, HTTPError):
        return exc.code in {502, 503, 504}
    reason = exc.reason if isinstance(exc, URLError) else exc
    # Retrying cannot repair certificate trust/hostname failures. Keep all TLS
    # errors fail-closed rather than silently attempting an insecure fallback.
    if isinstance(reason, ssl.SSLError):
        return False
    if isinstance(reason, (TimeoutError, ConnectionError)):
        return True
    if isinstance(reason, socket.gaierror):
        return reason.errno == socket.EAI_AGAIN
    return isinstance(reason, OSError) and reason.errno in {
        errno.ETIMEDOUT,
        errno.ECONNRESET,
        errno.ECONNREFUSED,
        errno.ECONNABORTED,
        errno.EHOSTUNREACH,
        errno.ENETUNREACH,
        errno.EPIPE,
    }


def read_public_json(
    url: str,
    referer: str,
    timeout: int = 3,
    attempts: int = 1,
) -> Any:
    request = Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0",
            "Referer": referer,
            "Accept": "application/json, text/plain, */*",
        },
    )
    errors = []
    source = source_name_from_url(url)
    effective_attempts = max(1, min(attempts, 2))
    last_error = None
    for _ in range(effective_attempts):
        started_at = perf_counter()
        try:
            with urlopen(request, timeout=timeout, context=PUBLIC_TLS_CONTEXT) as response:  # nosec B310
                payload = json.loads(response.read().decode("utf-8"))
            record_source_health(
                source, True, int((perf_counter() - started_at) * 1000)
            )
            return payload
        except (OSError, URLError, json.JSONDecodeError, UnicodeError) as exc:
            last_error = exc
            errors.append(str(exc))
            record_source_health(
                source, False, int((perf_counter() - started_at) * 1000), str(exc)
            )
            if not is_transient_public_read_error(exc):
                break
    raise HTTPException(
        status_code=502,
        detail=f"Failed to fetch public market data: {'; '.join(errors)}",
    ) from last_error


def read_public_json_pooled(url: str, referer: str) -> Any:
    """Read high-fan-out market pages through a shared keep-alive connection pool."""
    started_at = perf_counter()
    source = source_name_from_url(url)
    try:
        response = PUBLIC_MARKET_HTTP_CLIENT.get(url, headers={"Referer": referer})
        response.raise_for_status()
        payload = response.json()
        record_source_health(source, True, int((perf_counter() - started_at) * 1000))
        return payload
    except (httpx.HTTPError, json.JSONDecodeError, ValueError) as exc:
        record_source_health(
            source, False, int((perf_counter() - started_at) * 1000), str(exc)
        )
        raise HTTPException(
            status_code=502,
            detail=f"Failed to fetch public market data: {exc}",
        ) from exc


def read_public_json_post(
    url: str,
    referer: str,
    payload: dict[str, Any],
    timeout: int = 5,
) -> Any:
    request = Request(
        url,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={
            "User-Agent": "Mozilla/5.0",
            "Referer": referer,
            "Origin": "https://www.szse.cn",
            "Accept": "application/json, text/javascript, */*; q=0.01",
            "Content-Type": "application/json",
            "X-Request-Type": "ajax",
            "X-Requested-With": "XMLHttpRequest",
        },
        method="POST",
    )
    started_at = perf_counter()
    source = source_name_from_url(url)
    try:
        with urlopen(request, timeout=timeout, context=PUBLIC_TLS_CONTEXT) as response:  # nosec B310
            result = json.loads(response.read().decode("utf-8"))
        record_source_health(source, True, int((perf_counter() - started_at) * 1000))
        return result
    except (OSError, URLError, json.JSONDecodeError) as exc:
        record_source_health(
            source,
            False,
            int((perf_counter() - started_at) * 1000),
            str(exc),
        )
        raise HTTPException(
            status_code=502,
            detail=f"Failed to fetch official disclosure data: {exc}",
        ) from exc


def read_public_jsonp(url: str, referer: str) -> dict[str, Any]:
    request = Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0",
            "Referer": referer,
            "Accept": "*/*",
        },
    )
    started_at = perf_counter()
    source = source_name_from_url(url)
    try:
        with urlopen(request, timeout=3, context=PUBLIC_TLS_CONTEXT) as response:  # nosec B310
            text = response.read().decode("utf-8")
        start = text.find("(")
        end = text.rfind(")")
        if start < 0 or end <= start:
            raise ValueError("Unexpected JSONP response.")
        payload = json.loads(text[start + 1 : end])
        record_source_health(source, True, int((perf_counter() - started_at) * 1000))
        return payload
    except (OSError, URLError, ValueError, json.JSONDecodeError) as exc:
        record_source_health(
            source, False, int((perf_counter() - started_at) * 1000), str(exc)
        )
        raise HTTPException(
            status_code=502, detail=f"Failed to fetch public market news: {exc}"
        ) from exc


def read_sina_object(url: str, referer: str) -> dict[str, Any]:
    try:
        text = read_market_text(url, referer).strip().rstrip(";").strip()
        if text.startswith("(") and text.endswith(")"):
            text = text[1:-1].strip()
        text = re.sub(r"([,{]\s*)([A-Za-z_]\w*)\s*:", r'\1"\2":', text)
        payload = json.loads(text)
        if not isinstance(payload, dict):
            raise ValueError("Unexpected Sina object response.")
        return payload
    except (OSError, URLError, ValueError, json.JSONDecodeError) as exc:
        raise HTTPException(
            status_code=502, detail=f"Failed to fetch Sina market data: {exc}"
        ) from exc


def get_tencent_quote(symbol: str) -> dict[str, Any]:
    url = f"https://qt.gtimg.cn/q={market_symbol(symbol)}"
    try:
        text = read_market_text(url, "https://stockapp.finance.qq.com/")
    except OSError as exc:
        raise HTTPException(
            status_code=502, detail=f"Failed to fetch Tencent quote: {exc}"
        ) from exc

    if '"' not in text:
        raise HTTPException(status_code=502, detail="Unexpected Tencent quote format.")
    parts = text.split('"', 2)[1].split("~")
    if len(parts) < 47 or not parts[1]:
        raise HTTPException(
            status_code=404, detail=f"Stock not found from Tencent: {symbol}"
        )

    return {
        "symbol": clean_value(parts[2]),
        "name": clean_value(parts[1]),
        "price": to_number(parts[3]),
        "change_pct": to_number(parts[32]),
        "change": to_number(parts[31]),
        "volume": to_number(parts[36]),
        "turnover": to_number(parts[37]),
        "amplitude": to_number(parts[43]),
        "high": to_number(parts[33]),
        "low": to_number(parts[34]),
        "open": to_number(parts[5]),
        "previous_close": to_number(parts[4]),
        "turnover_rate": to_number(parts[38]),
        "pe_dynamic": to_number(parts[39]),
        "pb": to_number(parts[46]),
        "total_market_value": to_number(parts[44]),
        "circulating_market_value": to_number(parts[45]),
        "source_updated_at": format_market_time(parts[30] if len(parts) > 30 else None),
    }


def get_sina_quote(symbol: str) -> dict[str, Any]:
    url = f"https://hq.sinajs.cn/list={market_symbol(symbol)}"
    try:
        text = read_market_text(url, "https://finance.sina.com.cn/")
    except OSError as exc:
        raise HTTPException(
            status_code=502, detail=f"Failed to fetch Sina quote: {exc}"
        ) from exc

    if '"' not in text:
        raise HTTPException(status_code=502, detail="Unexpected Sina quote format.")
    parts = text.split('"', 2)[1].split(",")
    if len(parts) < 32 or not parts[0]:
        raise HTTPException(
            status_code=404, detail=f"Stock not found from Sina: {symbol}"
        )

    price = to_number(parts[3])
    previous_close = to_number(parts[2])
    change = None if price is None or previous_close is None else price - previous_close
    change_pct = None
    if change is not None and previous_close not in (None, 0):
        change_pct = change / previous_close * 100

    return {
        "symbol": symbol,
        "name": clean_value(parts[0]),
        "price": price,
        "change_pct": change_pct,
        "change": change,
        "volume": to_number(parts[8]),
        "turnover": to_number(parts[9]),
        "high": to_number(parts[4]),
        "low": to_number(parts[5]),
        "open": to_number(parts[1]),
        "previous_close": previous_close,
        "source_updated_at": format_market_time(
            f"{parts[30]} {parts[31]}" if len(parts) > 31 else None
        ),
    }


def get_eastmoney_quote(symbol: str) -> dict[str, Any]:
    url = (
        "https://push2.eastmoney.com/api/qt/stock/get"
        f"?secid={eastmoney_secid(symbol)}&fields={EASTMONEY_FIELDS}"
    )
    payload = read_public_json(url, "https://quote.eastmoney.com/")

    data = payload.get("data")
    if not data:
        raise HTTPException(
            status_code=404, detail=f"Stock not found from Eastmoney: {symbol}"
        )

    return {
        "symbol": clean_value(data.get("f57")),
        "name": clean_value(data.get("f58")),
        "price": scaled(data.get("f43")),
        "change_pct": scaled(data.get("f170")),
        "change": scaled(data.get("f169")),
        "volume": clean_value(data.get("f47")),
        "turnover": clean_value(data.get("f48")),
        "high": scaled(data.get("f44")),
        "low": scaled(data.get("f45")),
        "open": scaled(data.get("f46")),
        "previous_close": scaled(data.get("f60")),
        "turnover_rate": scaled(data.get("f168")),
        "pe_dynamic": scaled(data.get("f162")),
        "pb": scaled(data.get("f167")),
        "total_market_value": clean_value(data.get("f116")),
        "circulating_market_value": clean_value(data.get("f117")),
        "source_updated_at": format_unix_market_time(data.get("f124")),
    }


def get_fallback_quote(symbol: str) -> tuple[dict[str, Any], str]:
    errors = []
    for source, getter in (
        ("tencent", get_tencent_quote),
        ("sina", get_sina_quote),
        ("eastmoney", get_eastmoney_quote),
    ):
        try:
            return getter(symbol), source
        except HTTPException as exc:
            errors.append(f"{source}: {exc.detail}")
    raise HTTPException(status_code=502, detail="; ".join(errors))


def normalize_quote_units(quote: dict[str, Any], source: str) -> dict[str, Any]:
    volume = to_number(quote.get("volume"))
    turnover = to_number(quote.get("turnover"))
    total_market_value = to_number(quote.get("total_market_value"))
    circulating_market_value = to_number(quote.get("circulating_market_value"))

    if volume is not None and source in {"efinance", "eastmoney", "tencent"}:
        volume *= 100
    if turnover is not None and source == "tencent":
        turnover *= 10_000
    # Tencent publishes both market-cap fields in 100 million CNY, while the
    # Eastmoney route already publishes raw CNY. Normalize the public contract
    # so callers never have to infer a unit from the selected fallback source.
    if source == "tencent":
        if total_market_value is not None:
            total_market_value *= 100_000_000
        if circulating_market_value is not None:
            circulating_market_value *= 100_000_000

    quote["volume"] = volume
    quote["volume_unit"] = "share"
    quote["turnover"] = turnover
    quote["turnover_unit"] = "CNY"
    quote["total_market_value"] = total_market_value
    quote["total_market_value_unit"] = "CNY"
    quote["circulating_market_value"] = circulating_market_value
    quote["circulating_market_value_unit"] = "CNY"
    return quote


def get_all_realtime_quotes() -> Any:
    try:
        # efinance imports pandas and numpy. Keep that heavy import off the
        # process-start path so /health and MCP discovery can answer sooner on
        # a sleeping free Render instance. This fallback loads it on first use.
        import efinance as ef

        data = ef.stock.get_realtime_quotes()
    except Exception as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Failed to fetch realtime market data: {exc}",
        ) from exc

    if data is None or data.empty:
        raise HTTPException(status_code=502, detail="Realtime market data is empty.")
    return data


def search_tencent_stock(keyword: str, limit: int) -> list[dict[str, Any]]:
    url = "https://smartbox.gtimg.cn/s3/?" + urlencode({"q": keyword, "t": "all"})
    try:
        text = read_market_text(url, "https://stockapp.finance.qq.com/")
    except OSError as exc:
        raise HTTPException(
            status_code=502, detail="Tencent stock search is unavailable."
        ) from exc

    if '"' not in text:
        raise HTTPException(status_code=502, detail="Unexpected Tencent search format.")

    results = []
    for candidate in text.split('"', 2)[1].split("^"):
        parts = candidate.split("~")
        if len(parts) < 5 or not SYMBOL_PATTERN.fullmatch(parts[1]):
            continue
        try:
            security = security_metadata(parts[1])
        except HTTPException:
            continue
        if parts[0].lower() != security["market_prefix"]:
            continue
        try:
            name = json.loads(f'"{parts[2]}"')
        except json.JSONDecodeError:
            name = parts[2]
        results.append(
            {
                "symbol": parts[1],
                "name": name,
                "market": security["exchange_name"],
                "security_type": security["security_type"],
            }
        )
        if len(results) >= limit:
            break
    return results


def search_sina_stock(keyword: str, limit: int) -> list[dict[str, Any]]:
    url = "https://suggest3.sinajs.cn/suggest/" + urlencode(
        {"type": "11,12,13,14,15", "key": keyword, "name": "suggestdata"}
    )
    try:
        text = read_market_text(url, "https://finance.sina.com.cn/")
    except OSError as exc:
        raise HTTPException(
            status_code=502, detail="Sina stock search is unavailable."
        ) from exc

    if '"' not in text:
        raise HTTPException(status_code=502, detail="Unexpected Sina search format.")

    results = []
    for candidate in text.split('"', 2)[1].split(";"):
        parts = candidate.split(",")
        if len(parts) < 4 or not SYMBOL_PATTERN.fullmatch(parts[2]):
            continue
        market_prefix = parts[3][:2].lower()
        try:
            security = security_metadata(parts[2])
        except HTTPException:
            continue
        if market_prefix != security["market_prefix"]:
            continue
        results.append(
            {
                "symbol": parts[2],
                "name": parts[0],
                "market": security["exchange_name"],
                "security_type": security["security_type"],
            }
        )
        if len(results) >= limit:
            break
    return results


@app.get("/health")
def health() -> dict[str, Any]:
    data_health = get_market_data_health_data()
    return {
        "ok": True,
        "ok_scope": "service_process_and_protocol_entrypoint_only",
        "service_status": "up",
        "data_routes_status": data_health["overall_status"],
        "name": APP_NAME,
        "routing_revision": ROUTING_REVISION,
        "time": now_iso(),
        "runtime": data_health["runtime"],
        "data_health": data_health,
    }


def search_stock_data(keyword: str, limit: int) -> dict[str, Any]:
    keyword = keyword.strip()
    if not keyword:
        raise HTTPException(status_code=400, detail="keyword is required.")

    results = search_tencent_stock(keyword, limit)
    source = "tencent_search"
    if not results:
        results = search_sina_stock(keyword, limit)
        source = "sina_search"

    return {
        "keyword": keyword,
        "count": len(results),
        "results": results,
        "source": source,
        "queried_at": now_iso(),
    }


def get_quote_data(symbol: str) -> dict[str, Any]:
    symbol = normalize_symbol(symbol)
    security = security_metadata(symbol)
    quote, source, source_errors = get_fastest_public_quote(symbol)

    quote = normalize_quote_units(quote, source)
    quote.update(derive_quote_timestamps(quote.get("source_updated_at")))
    quote.update(
        {
            "security_type": security["security_type"],
            "exchange": security["exchange"],
        }
    )

    return {
        "quote": quote,
        "source": source,
        "source_errors": source_errors,
        "queried_at": now_iso(),
        "note": "For information only. Not investment advice.",
    }


def normalize_batch_symbols(
    symbols: Any,
) -> tuple[list[dict[str, str]], list[dict[str, Any]]]:
    if not isinstance(symbols, list):
        raise HTTPException(
            status_code=400, detail="symbols must be a JSON array of up to 20 codes."
        )
    if not symbols:
        raise HTTPException(
            status_code=400, detail="symbols must contain at least one code."
        )
    if len(symbols) > 20:
        raise HTTPException(
            status_code=400, detail="symbols supports at most 20 codes per request."
        )

    securities: list[dict[str, str]] = []
    errors: list[dict[str, Any]] = []
    seen_identifiers = set()
    for item in symbols:
        if not isinstance(item, str):
            errors.append(
                {
                    "identifier": item,
                    "code": "invalid_symbol",
                    "error": "Each symbol must be a string.",
                }
            )
            continue
        identifier = item.strip()
        if identifier in seen_identifiers:
            continue
        seen_identifiers.add(identifier)
        try:
            securities.append(batch_security_metadata(identifier))
        except HTTPException as exc:
            errors.append(
                {
                    "identifier": identifier,
                    "code": "invalid_symbol",
                    "error": str(exc.detail),
                }
            )
    return securities, errors


def get_eastmoney_batch_quote_rows(
    securities: list[dict[str, str]],
) -> tuple[list[dict[str, Any]], str]:
    query = urlencode(
        {
            "fltt": 2,
            "invt": 2,
            "fields": BATCH_QUOTE_FIELDS,
            "secids": ",".join(security["eastmoney_secid"] for security in securities),
        }
    )
    hosts = (
        "push2.eastmoney.com",
        "push2delay.eastmoney.com",
        "82.push2.eastmoney.com",
    )

    def load_host(host: str) -> list[dict[str, Any]]:
        payload = read_public_json(
            f"https://{host}/api/qt/ulist.np/get?{query}",
            "https://quote.eastmoney.com/",
            3,
            1,
        )
        rows = ((payload.get("data") or {}).get("diff")) or []
        if not rows:
            raise HTTPException(status_code=502, detail="no quote rows")
        return rows

    rows, host, _ = race_public_sources(
        tuple((host, lambda host=host: load_host(host)) for host in hosts), 4
    )
    return rows, host


def validate_quote_price(quote: Any) -> dict[str, Any]:
    """An HTTP/parser success without a usable price is not a successful quote."""
    value = quote.get("price") if isinstance(quote, dict) else None
    price = None if isinstance(value, bool) else to_number(value)
    if price is None or not isfinite(price) or price <= 0:
        raise HTTPException(
            status_code=502,
            detail="quote_missing_essential_price: source returned no finite positive price.",
        )
    return {**quote, "price": price}


def get_fastest_public_quote(symbol: str) -> tuple[dict[str, Any], str, list[str]]:
    """Race independent public quote sources and retain failures for partial diagnostics."""
    source_getters = (
        ("eastmoney", get_eastmoney_quote),
        ("tencent", get_tencent_quote),
        ("sina", get_sina_quote),
    )
    errors: list[str] = []
    futures = {
        QUOTE_SOURCE_EXECUTOR.submit(getter, symbol): source
        for source, getter in source_getters
    }
    pending = set(futures)
    try:
        deadline = perf_counter() + 6
        while pending:
            remaining = deadline - perf_counter()
            if remaining <= 0:
                break
            completed, pending = wait(
                pending,
                timeout=remaining,
                return_when=FIRST_COMPLETED,
            )
            if not completed:
                break
            for future in completed:
                source = futures[future]
                try:
                    return validate_quote_price(future.result()), source, errors
                except HTTPException as exc:
                    errors.append(f"{source}: {exc.detail}")
                except Exception as exc:  # pragma: no cover - defensive source boundary
                    errors.append(f"{source}: {exc}")
        for future in pending:
            future.cancel()
            errors.append(f"{futures[future]}: request timeout after 6 seconds")
    finally:
        for future in pending:
            future.cancel()
    raise HTTPException(
        status_code=502,
        detail="; ".join(errors) or "All public quote sources are unavailable.",
    )


def batch_quote_from_eastmoney_row(
    row: dict[str, Any], security: dict[str, str]
) -> dict[str, Any]:
    volume = to_number(row.get("f5"))
    source_updated_at = format_unix_market_time(row.get("f124"))
    timestamps = derive_quote_timestamps(source_updated_at)
    return {
        "identifier": security["identifier"],
        "symbol": security["symbol"],
        "name": clean_value(row.get("f14")),
        "security_type": security["security_type"],
        "exchange": security["exchange"],
        "price": to_number(row.get("f2")),
        "change": to_number(row.get("f4")),
        "change_pct": to_number(row.get("f3")),
        "open": to_number(row.get("f17")),
        "high": to_number(row.get("f15")),
        "low": to_number(row.get("f16")),
        "previous_close": to_number(row.get("f18")),
        "volume": None if volume is None else volume * 100,
        "volume_unit": "share",
        "turnover": to_number(row.get("f6")),
        "turnover_unit": "CNY",
        "amplitude": to_number(row.get("f7")),
        "turnover_rate": to_number(row.get("f8")),
        "volume_ratio": to_number(row.get("f10")),
        "total_market_value": to_number(row.get("f20")),
        "total_market_value_unit": "CNY",
        "circulating_market_value": to_number(row.get("f21")),
        "circulating_market_value_unit": "CNY",
        "trade_date": timestamps["trade_date"],
        "quote_time": timestamps["quote_time"],
        "market_time": timestamps["quote_time"],
        "effective_market_time": timestamps["quote_time"],
        "source_updated_at": source_updated_at,
        "source": "eastmoney_batch",
    }


def batch_quote_error(security: dict[str, str], code: str, message: str) -> dict[str, Any]:
    return {
        "identifier": security["identifier"],
        "symbol": security["symbol"],
        "code": code,
        "error": message,
    }


def validate_batch_quote(quote: dict[str, Any]) -> dict[str, Any]:
    quote = validate_quote_price(quote)
    for field in (
        "change", "change_pct", "open", "high", "low", "previous_close",
        "volume", "turnover", "amplitude", "turnover_rate", "volume_ratio",
        "total_market_value", "circulating_market_value",
    ):
        value = quote.get(field)
        number = None if isinstance(value, bool) else to_number(value)
        quote[field] = number if number is not None and isfinite(number) else None
    return quote


def get_tencent_batch_quotes(
    securities: list[dict[str, str]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Fetch one independent batch; never assemble a snapshot from per-stock calls."""
    identifiers = {
        security["identifier"]: (
            {"SSE": "sh", "SZSE": "sz", "BSE": "bj"}[security["exchange"]]
            + security["symbol"]
        )
        for security in securities
    }
    text = read_market_text(
        "https://qt.gtimg.cn/q=" + ",".join(dict.fromkeys(identifiers.values())),
        "https://stockapp.finance.qq.com/",
        3,
    )
    rows = {
        match.group(1): match.group(2).split("~")
        for match in re.finditer(r'v_((?:sh|sz|bj)\d{6})="([^"]*)"', text)
    }
    results: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    for security in securities:
        parts = rows.get(identifiers[security["identifier"]])
        if not parts or len(parts) < 35 or not parts[1] or parts[2] != security["symbol"]:
            errors.append(batch_quote_error(
                security, "no_data", "Tencent batch returned no valid matching security row.",
            ))
            continue

        def number(index: int) -> Any:
            return to_number(parts[index]) if len(parts) > index else None

        source_updated_at = format_market_time(parts[30])
        quote = normalize_quote_units({
            "identifier": security["identifier"],
            "symbol": security["symbol"],
            "name": clean_value(parts[1]),
            "security_type": security["security_type"],
            "exchange": security["exchange"],
            "price": number(3),
            "previous_close": number(4),
            "open": number(5),
            "change": number(31),
            "change_pct": number(32),
            "high": number(33),
            "low": number(34),
            "volume": number(36),
            "turnover": number(37),
            "turnover_rate": number(38),
            "amplitude": number(43),
            "total_market_value": number(44),
            "circulating_market_value": number(45),
            "volume_ratio": None,
            "source_updated_at": source_updated_at,
            "source": "tencent_batch",
        }, "tencent")
        quote.update(derive_quote_timestamps(source_updated_at))
        quote["market_time"] = quote.get("quote_time")
        quote["effective_market_time"] = quote.get("quote_time")
        try:
            results.append(validate_batch_quote(quote))
        except HTTPException:
            errors.append(batch_quote_error(
                security, "invalid_price", "Tencent batch returned no finite positive price.",
            ))
    record_preferred_route_health(
        "tencent_batch_quote", not errors,
        "missing_or_invalid_batch_items" if errors else None,
    )
    return results, errors


def get_batch_quote_data(symbols: Any) -> dict[str, Any]:
    securities, errors = normalize_batch_symbols(symbols)
    results: list[dict[str, Any]] = []
    source_errors: list[str] = []
    source = []
    item_errors: list[dict[str, Any]] = []
    if securities:
        try:
            rows, host = get_eastmoney_batch_quote_rows(securities)
            source.append(f"eastmoney_batch:{host}")
            rows_by_secid = {
                f"{row.get('f13')}.{str(row.get('f12') or '').zfill(6)}": row
                for row in rows
                if isinstance(row, dict)
            }
            for security in securities:
                row = rows_by_secid.get(security["eastmoney_secid"])
                if row is None:
                    item_errors.append(
                        {
                            "identifier": security["identifier"],
                            "symbol": security["symbol"],
                            "code": "no_data",
                            "error": "The public batch source did not return this security.",
                        }
                    )
                    continue
                try:
                    # Validate raw f2 too: bool must not silently become 1.0.
                    validate_quote_price({"price": row.get("f2")})
                    results.append(validate_batch_quote(batch_quote_from_eastmoney_row(row, security)))
                except HTTPException:
                    item_errors.append(batch_quote_error(
                        security, "invalid_price", "Eastmoney batch returned no finite positive price.",
                    ))
        except HTTPException as exc:
            source_errors.append(f"eastmoney_batch: {exc.detail}")
            for security in securities:
                item_errors.append(
                    {
                        "identifier": security["identifier"],
                        "symbol": security["symbol"],
                        "code": "upstream_error",
                        "error": "The public batch quote source is temporarily unavailable.",
                    }
                )
        record_preferred_route_health(
            "eastmoney_batch_quote", not item_errors,
            "missing_or_invalid_batch_items" if item_errors else None,
        )
        if item_errors:
            source_errors.append("eastmoney_batch: incomplete usable batch; independent batch fallback attempted")
            try:
                fallback_results, fallback_errors = get_tencent_batch_quotes(securities)
                # Prefer more coverage, but never merge different source batches.
                if len(fallback_results) >= len(results) and fallback_results:
                    results = fallback_results
                    item_errors = fallback_errors
                    source = ["tencent_batch"]
                elif fallback_errors:
                    source_errors.append("tencent_batch: incomplete usable batch; retained the more complete original batch")
            except (HTTPException, OSError) as exc:
                message = str(exc.detail) if isinstance(exc, HTTPException) else str(exc)
                source_errors.append(f"tencent_batch: {message}")
                record_preferred_route_health("tencent_batch_quote", False, message)
        errors.extend(item_errors)

    missing_fields = []
    for item in results:
        for field in ("change_pct", "market_time"):
            if item.get(field) is None or (field == "market_time" and parse_market_datetime(item[field]) is None):
                missing_fields.append(f"{item['identifier']}.{field}")
    time_alignment = current_snapshot_time_alignment(
        None,
        {item["identifier"]: {"market_time": item.get("market_time")} for item in results},
        reference_label=None,
    )
    if results and time_alignment["status"] != "aligned":
        missing_fields.append("aligned_batch_market_times")
    market_times = sorted(
        item["market_time"] for item in results if item.get("market_time")
    )
    source_update_times = sorted(
        item["source_updated_at"] for item in results if item.get("source_updated_at")
    )
    completed_at = now_iso()
    return {
        "requested_count": len(symbols),
        "count": len(results),
        "results": results,
        "errors": errors,
        "missing_fields": missing_fields,
        "time_alignment": time_alignment,
        "source": source,
        "source_errors": source_errors,
        "market_time": market_times[-1] if market_times else None,
        "market_time_range": (
            {"earliest": market_times[0], "latest": market_times[-1]}
            if market_times
            else None
        ),
        "effective_market_time": market_times[-1] if market_times else None,
        "source_updated_at": source_update_times[-1] if source_update_times else None,
        "source_updated_at_range": (
            {"earliest": source_update_times[0], "latest": source_update_times[-1]}
            if source_update_times
            else None
        ),
        "source_fetch_time": completed_at,
        "tool_queried_at": completed_at,
        "queried_at": completed_at,
        "data_status": "full_data"
        if results and not errors and not missing_fields
        else "partial_data"
        if results
        else "no_data",
        "note": "All successful quotes are requested from one public batch snapshot; no investment judgement is generated.",
    }


def parse_iso_date_parameter(value: str | None, field_name: str) -> str | None:
    if value in (None, ""):
        return None
    try:
        return datetime.strptime(str(value), "%Y-%m-%d").date().isoformat()
    except ValueError as exc:
        raise HTTPException(
            status_code=400, detail=f"{field_name} must use YYYY-MM-DD."
        ) from exc


def encode_kline_page_token(before: str) -> str:
    payload = json.dumps({"before": before}, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(payload).decode().rstrip("=")


def decode_kline_page_token(page_token: str | None) -> str | None:
    if not page_token:
        return None
    try:
        padded = page_token + "=" * (-len(page_token) % 4)
        payload = json.loads(base64.urlsafe_b64decode(padded).decode())
        before = str(payload["before"])
        datetime.fromisoformat(before)
        return before
    except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
        raise HTTPException(
            status_code=400, detail="Invalid K-line page_token."
        ) from exc


def filter_and_page_kline_items(
    items: list[dict[str, Any]],
    limit: int,
    start_date: str | None,
    end_date: str | None,
    page_token: str | None,
) -> tuple[list[dict[str, Any]], str | None, bool]:
    before = decode_kline_page_token(page_token)
    filtered = []
    for item in items:
        item_time = str(item.get("date") or "")
        item_day = item_time[:10]
        if not item_time:
            continue
        if start_date and item_day < start_date:
            continue
        if end_date and item_day > end_date:
            continue
        if before and item_time >= before:
            continue
        filtered.append(item)
    filtered.sort(key=lambda item: str(item.get("date") or ""))
    has_more = len(filtered) > limit
    page = filtered[-limit:]
    next_page_token = (
        encode_kline_page_token(str(page[0]["date"])) if has_more and page else None
    )
    return page, next_page_token, has_more


def kline_coverage_status(
    period: str, start_date: str | None, items: list[dict[str, Any]]
) -> tuple[str, list[str]]:
    if period == "1m" and start_date:
        first_day = str(items[0].get("date") or "")[:10] if items else None
        if not first_day or first_day > start_date:
            return (
                "partial_public_source_history",
                ["historical_1m_before_available_public_range"],
            )
    return "available_public_range", []


def get_kline_data(
    symbol: str,
    period: str,
    limit: int,
    start_date: str | None = None,
    end_date: str | None = None,
    adjust: str = "forward",
    page_token: str | None = None,
) -> dict[str, Any]:
    symbol = normalize_symbol(symbol)
    klt = KLINE_PERIODS.get(period)
    if klt is None:
        raise HTTPException(status_code=400, detail=f"Unsupported period: {period}")
    start_date = parse_iso_date_parameter(start_date, "start_date")
    end_date = parse_iso_date_parameter(end_date, "end_date")
    if start_date and end_date and start_date > end_date:
        raise HTTPException(
            status_code=400, detail="start_date must not be after end_date."
        )
    if adjust not in KLINE_ADJUSTMENTS:
        raise HTTPException(
            status_code=400, detail="adjust must be none, forward, or backward."
        )
    decode_kline_page_token(page_token)

    payload = get_fallback_kline(
        symbol,
        period,
        klt,
        limit,
        start_date,
        end_date,
        adjust,
        page_token,
    )
    security = security_metadata(symbol)
    payload.update(
        {
            "security_type": security["security_type"],
            "exchange": security["exchange"],
        }
    )
    return payload


def get_eastmoney_kline(
    symbol: str,
    period: str,
    klt: int,
    limit: int,
    start_date: str | None = None,
    end_date: str | None = None,
    adjust: str = "forward",
    page_token: str | None = None,
) -> dict[str, Any]:
    before = decode_kline_page_token(page_token)
    source_end_date = end_date
    if before and not (start_date or end_date):
        before_day = before[:10]
        source_end_date = before_day
    requested_source_limit = 5000 if start_date or end_date or page_token else limit + 1
    adjustment = KLINE_ADJUSTMENTS[adjust]
    query = urlencode(
        {
            "secid": eastmoney_secid(symbol),
            "klt": klt,
            "fqt": adjustment["eastmoney_fqt"],
            "lmt": requested_source_limit,
            "beg": (start_date or "0").replace("-", ""),
            "end": (source_end_date or "2050-01-01").replace("-", ""),
            "fields1": "f1,f2,f3,f4,f5,f6",
            "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
        }
    )

    def load_source_payload() -> dict[str, Any]:
        return read_public_json(
            f"https://push2his.eastmoney.com/api/qt/stock/kline/get?{query}",
            "https://quote.eastmoney.com/",
            attempts=2,
        )

    if start_date or end_date:
        source_cache_key = cache_key(
            "eastmoney_kline_source_range",
            {
                "symbol": symbol,
                "period": period,
                "start_date": start_date,
                "end_date": end_date,
                "adjust": adjust,
            },
        )
        payload, _ = get_cached_tool_data(
            source_cache_key,
            300 if period in {"daily", "weekly", "monthly"} else 30,
            load_source_payload,
        )
    else:
        payload = load_source_payload()
    data = payload.get("data") or {}
    klines = data.get("klines") or []
    if not klines:
        raise HTTPException(
            status_code=404, detail=f"Kline data not found from Eastmoney: {symbol}"
        )

    items = []
    for kline in klines:
        values = kline.split(",")
        if len(values) < 11:
            continue
        volume = to_number(values[5])
        items.append(
            {
                "date": values[0],
                "open": to_number(values[1]),
                "close": to_number(values[2]),
                "high": to_number(values[3]),
                "low": to_number(values[4]),
                "volume": None if volume is None else volume * 100,
                "volume_unit": "share",
                "turnover": to_number(values[6]),
                "turnover_unit": "CNY",
                "amplitude": to_number(values[7]),
                "change_pct": to_number(values[8]),
                "change": to_number(values[9]),
                "turnover_rate": to_number(values[10]),
            }
        )
    if not items:
        raise HTTPException(
            status_code=502, detail=f"Unexpected Eastmoney Kline format: {symbol}"
        )

    items, next_page_token, has_more = filter_and_page_kline_items(
        items, limit, start_date, end_date, page_token
    )
    if not items:
        raise HTTPException(
            status_code=404, detail=f"Kline data not found in requested range: {symbol}"
        )
    coverage_status, missing_fields = kline_coverage_status(period, start_date, items)

    return {
        "symbol": symbol,
        "period": period,
        "adjustment": adjustment["label"],
        "adjustment_source_parameter": f"eastmoney_fqt_{adjustment['eastmoney_fqt']}",
        "requested_start_date": start_date,
        "requested_end_date": end_date,
        "available_start": items[0]["date"],
        "available_end": items[-1]["date"],
        "coverage_status": coverage_status,
        "missing_fields": missing_fields,
        "has_more": has_more,
        "next_page_token": next_page_token,
        "count": len(items),
        "items": items,
        "source": "eastmoney",
        "latest_trade_date": items[-1]["date"],
        "queried_at": now_iso(),
        "note": "For information only. Not investment advice.",
    }


def get_tencent_minute_adjustment_factors(symbol: str, adjust: str) -> dict[str, float]:
    if adjust == "none":
        return {}
    adjustment_code = "qfq" if adjust == "forward" else "hfq"
    market_code = market_symbol(symbol)
    adjusted_url = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?" + urlencode(
        {"param": f"{market_code},day,,,640,{adjustment_code}"}
    )
    raw_url = "https://ifzq.gtimg.cn/appstock/app/kline/kline?" + urlencode(
        {"param": f"{market_code},day,,,640"}
    )

    def load_factors() -> dict[str, Any]:
        with ThreadPoolExecutor(max_workers=2) as executor:
            adjusted_future = executor.submit(
                read_public_json, adjusted_url, "https://gu.qq.com/", 4, 2
            )
            raw_future = executor.submit(
                read_public_json, raw_url, "https://gu.qq.com/", 4, 2
            )
            adjusted_payload = adjusted_future.result()
            raw_payload = raw_future.result()
        adjusted_rows = (
            (adjusted_payload.get("data") or {}).get(market_code) or {}
        ).get(f"{adjustment_code}day") or []
        raw_rows = ((raw_payload.get("data") or {}).get(market_code) or {}).get(
            "day"
        ) or []
        raw_close_by_date = {
            str(row[0]): to_number(row[2])
            for row in raw_rows
            if len(row) >= 3 and to_number(row[2]) not in (None, 0)
        }
        factors = {}
        for row in adjusted_rows:
            if len(row) < 3:
                continue
            trade_date = str(row[0])
            adjusted_close = to_number(row[2])
            raw_close = raw_close_by_date.get(trade_date)
            if adjusted_close is not None and raw_close not in (None, 0):
                factors[trade_date] = adjusted_close / raw_close
        if not factors:
            raise HTTPException(
                status_code=502,
                detail=f"Tencent {adjustment_code} factors were unavailable for minute K-line fallback.",
            )
        return {"factors": factors}

    cached, _ = get_cached_tool_data(
        cache_key(
            "tencent_minute_adjustment_factors",
            {"symbol": symbol, "adjust": adjust},
        ),
        300,
        load_factors,
    )
    return cached["factors"]


def get_tencent_minute_kline(
    symbol: str,
    period: str,
    limit: int,
    start_date: str | None,
    end_date: str | None,
    adjust: str,
    page_token: str | None,
) -> dict[str, Any]:
    tencent_period = {
        "1m": "m1",
        "5m": "m5",
        "15m": "m15",
        "30m": "m30",
        "60m": "m60",
    }[period]
    market_code = market_symbol(symbol)
    query = urlencode({"param": f"{market_code},{tencent_period},,640"})
    source_future = TENCENT_KLINE_EXECUTOR.submit(
        get_cached_tool_data,
        cache_key("tencent_minute_kline_source", {"symbol": symbol, "period": period}),
        15,
        lambda: read_public_json(
            f"https://ifzq.gtimg.cn/appstock/app/kline/mkline?{query}",
            "https://gu.qq.com/",
            timeout=4,
            attempts=2,
        ),
    )
    factors_future = TENCENT_KLINE_EXECUTOR.submit(
        get_tencent_minute_adjustment_factors, symbol, adjust
    )
    payload, _ = source_future.result()
    factors = factors_future.result()
    rows = ((payload.get("data") or {}).get(market_code) or {}).get(
        tencent_period
    ) or []
    if not rows:
        raise HTTPException(
            status_code=404,
            detail=f"Minute Kline data not found from Tencent: {symbol}",
        )
    items = []
    previous_close = None
    missing_factor_dates = set()
    for row in rows:
        if len(row) < 6:
            continue
        try:
            item_time = datetime.strptime(str(row[0]), "%Y%m%d%H%M").strftime(
                "%Y-%m-%d %H:%M"
            )
        except ValueError:
            continue
        trade_date = item_time[:10]
        factor = 1.0 if adjust == "none" else factors.get(trade_date)
        if factor is None:
            missing_factor_dates.add(trade_date)
            continue
        open_price = to_number(row[1])
        close = to_number(row[2])
        high = to_number(row[3])
        low = to_number(row[4])
        volume = to_number(row[5])
        adjusted_close = close * factor if close is not None else None
        change_pct = None
        if adjusted_close is not None and previous_close not in (None, 0):
            change_pct = round(
                (adjusted_close - previous_close) / previous_close * 100, 4
            )
        items.append(
            {
                "date": item_time,
                "open": open_price * factor if open_price is not None else None,
                "close": adjusted_close,
                "high": high * factor if high is not None else None,
                "low": low * factor if low is not None else None,
                "volume": volume * 100 if volume is not None else None,
                "volume_unit": "share",
                "turnover": None,
                "turnover_unit": "CNY",
                "change_pct": change_pct,
            }
        )
        previous_close = adjusted_close
    if not items:
        raise HTTPException(
            status_code=502, detail=f"Unexpected Tencent minute Kline format: {symbol}"
        )
    source_first_day = str(items[0]["date"])[:10]
    requested_range_is_truncated = bool(
        start_date and len(rows) >= 640 and source_first_day > start_date
    )
    items, next_page_token, has_more = filter_and_page_kline_items(
        items, limit, start_date, end_date, page_token
    )
    if not items:
        raise HTTPException(
            status_code=404, detail=f"Kline data not found in requested range: {symbol}"
        )
    missing_fields = ["turnover", "turnover_rate", "amplitude"]
    if requested_range_is_truncated:
        missing_fields.append("history_before_tencent_640_bar_public_limit")
    if missing_factor_dates:
        missing_fields.append(
            "adjustment_factors_for:" + ",".join(sorted(missing_factor_dates))
        )
    adjustment = KLINE_ADJUSTMENTS[adjust]
    return {
        "symbol": symbol,
        "period": period,
        "adjustment": adjustment["label"],
        "adjustment_source_parameter": (
            "tencent_unadjusted_mkline"
            if adjust == "none"
            else f"tencent_mkline_plus_{'qfq' if adjust == 'forward' else 'hfq'}_daily_factor"
        ),
        "requested_start_date": start_date,
        "requested_end_date": end_date,
        "available_start": items[0]["date"],
        "available_end": items[-1]["date"],
        "coverage_status": (
            "partial_public_source_limit_640"
            if requested_range_is_truncated or missing_factor_dates
            else "available_public_range"
        ),
        "missing_fields": missing_fields,
        "has_more": has_more,
        "next_page_token": next_page_token,
        "count": len(items),
        "items": items,
        "source": "tencent",
        "latest_trade_date": items[-1]["date"],
        "queried_at": now_iso(),
        "note": "Tencent public minute bars with explicit adjustment-factor provenance; no investment judgement.",
    }


def read_tencent_adjusted_history(
    symbol: str, tencent_period: str, query: str,
) -> tuple[list[Any], str, list[str]]:
    """Try two fixed HTTPS endpoints once each, without changing adjustment basis."""
    errors: list[str] = []
    for host in ("web.ifzq.gtimg.cn", "ifzq.gtimg.cn"):
        try:
            payload = read_public_json(
                f"https://{host}/appstock/app/fqkline/get?{query}",
                "https://gu.qq.com/", 2,
            )
            data = (payload.get("data") or {}).get(market_symbol(symbol)) or {}
            # A raw 'day' response must not be relabelled forward-adjusted.
            rows = data.get(f"qfq{tencent_period}")
            if not isinstance(rows, list) or not rows:
                raise HTTPException(status_code=502, detail="missing forward-adjusted history rows")
            dates: list[str] = []
            for row in rows:
                if not isinstance(row, list) or len(row) < 6:
                    raise HTTPException(status_code=502, detail="malformed adjusted history row")
                day = str(row[0])
                if date.fromisoformat(day).isoformat() != day:
                    raise ValueError("invalid adjusted history date")
                prices = [None if isinstance(value, bool) else to_number(value) for value in row[1:5]]
                if any(value is None or not isfinite(value) or value <= 0 for value in prices):
                    raise ValueError("invalid adjusted history price")
                volume = None if isinstance(row[5], bool) else to_number(row[5])
                if volume is None or not isfinite(volume) or volume < 0:
                    raise ValueError("invalid adjusted history volume")
                open_price, close, high, low = prices
                if not low <= min(open_price, close) <= max(open_price, close) <= high:
                    raise ValueError("inconsistent adjusted history OHLC")
                dates.append(day)
            if dates != sorted(set(dates)):
                raise ValueError("non-increasing adjusted history dates")
            return rows, host, errors
        except (HTTPException, ValueError, TypeError, AttributeError) as exc:
            detail = str(exc.detail) if isinstance(exc, HTTPException) else str(exc)
            errors.append(f"{host}: {detail}")
    raise HTTPException(status_code=502, detail="; ".join(errors))


def get_tencent_kline(
    symbol: str,
    period: str,
    limit: int,
    start_date: str | None = None,
    end_date: str | None = None,
    adjust: str = "forward",
    page_token: str | None = None,
) -> dict[str, Any]:
    if period in {"1m", "5m", "15m", "30m", "60m"}:
        return get_tencent_minute_kline(
            symbol, period, limit, start_date, end_date, adjust, page_token
        )
    tencent_periods = {
        "daily": "day",
        "weekly": "week",
        "monthly": "month",
    }
    tencent_period = tencent_periods.get(period)
    if tencent_period is None:
        raise HTTPException(
            status_code=502,
            detail=f"Tencent Kline fallback is unavailable for {period}.",
        )
    if adjust != "forward":
        raise HTTPException(
            status_code=502,
            detail="Tencent Kline fallback only provides the forward-adjusted contract.",
        )

    requested_source_limit = 5000 if start_date or end_date or page_token else limit + 1
    query = urlencode(
        {
            "param": f"{market_symbol(symbol)},{tencent_period},,,{requested_source_limit},qfq",
        }
    )
    rows, source_endpoint, source_errors = read_tencent_adjusted_history(
        symbol, tencent_period, query,
    )

    items = []
    previous_close = None
    for row in rows:
        if len(row) < 6:
            continue
        close = to_number(row[2])
        volume = to_number(row[5])
        change_pct = None
        if close is not None and previous_close not in (None, 0):
            change_pct = round((close - previous_close) / previous_close * 100, 4)
        items.append(
            {
                "date": clean_value(row[0]),
                "open": to_number(row[1]),
                "close": close,
                "high": to_number(row[3]),
                "low": to_number(row[4]),
                "volume": None if volume is None else volume * 100,
                "volume_unit": "share",
                "turnover": None,
                "turnover_unit": "CNY",
                "change_pct": change_pct,
            }
        )
        previous_close = close
    if not items:
        raise HTTPException(
            status_code=502, detail=f"Unexpected Tencent Kline format: {symbol}"
        )

    items, next_page_token, has_more = filter_and_page_kline_items(
        items, limit, start_date, end_date, page_token
    )
    if not items:
        raise HTTPException(
            status_code=404, detail=f"Kline data not found in requested range: {symbol}"
        )

    return {
        "symbol": symbol,
        "period": period,
        "adjustment": "forward_adjusted",
        "adjustment_source_parameter": "tencent_qfq",
        "requested_start_date": start_date,
        "requested_end_date": end_date,
        "available_start": items[0]["date"],
        "available_end": items[-1]["date"],
        "coverage_status": "available_public_range",
        "missing_fields": ["turnover", "turnover_rate", "amplitude"],
        "has_more": has_more,
        "next_page_token": next_page_token,
        "count": len(items),
        "items": items,
        "source": "tencent",
        "source_endpoint": source_endpoint,
        "source_errors": source_errors,
        "latest_trade_date": items[-1]["date"],
        "queried_at": now_iso(),
        "note": "For information only. Not investment advice.",
    }


def get_fallback_kline(
    symbol: str,
    period: str,
    klt: int,
    limit: int,
    start_date: str | None = None,
    end_date: str | None = None,
    adjust: str = "forward",
    page_token: str | None = None,
) -> dict[str, Any]:
    if period in {"daily", "weekly", "monthly"} and adjust != "forward":
        payload = get_eastmoney_kline(
            symbol, period, klt, limit, start_date, end_date, adjust, page_token
        )
        payload["source_errors"] = []
        return payload

    def eastmoney_loader() -> dict[str, Any]:
        try:
            payload = get_eastmoney_kline(
                symbol, period, klt, limit, start_date, end_date, adjust, page_token
            )
        except Exception as exc:
            detail = exc.detail if isinstance(exc, HTTPException) else str(exc)
            record_preferred_route_health("kline:eastmoney", False, str(detail))
            raise
        record_preferred_route_health("kline:eastmoney", True)
        return payload

    def tencent_loader() -> dict[str, Any]:
        return get_tencent_kline(
            symbol, period, limit, start_date, end_date, adjust, page_token
        )

    primary = (
        ("tencent", tencent_loader)
        if period == "1m"
        else ("eastmoney", eastmoney_loader)
    )
    secondary = (
        ("eastmoney", eastmoney_loader)
        if period == "1m"
        else ("tencent", tencent_loader)
    )
    payload, _, errors = prefer_primary_public_source(
        primary,
        secondary,
        7.0 if period in {"1m", "5m", "15m", "30m", "60m"} else 3.5,
        "kline:eastmoney",
    )
    payload["source_errors"] = [
        *normalize_source_errors(payload.get("source_errors")),
        *normalize_source_errors(errors),
    ]
    return payload


def parse_intraday_minute(value: Any) -> datetime | None:
    try:
        return datetime.strptime(str(value), "%Y-%m-%d %H:%M").replace(
            tzinfo=MARKET_TIMEZONE
        )
    except ValueError:
        return None


def intraday_item_is_trading_minute(item: dict[str, Any]) -> bool:
    timestamp = parse_intraday_minute(item.get("time"))
    if timestamp is None or timestamp.weekday() >= 5:
        return False
    minute = timestamp.hour * 60 + timestamp.minute
    return 9 * 60 + 30 <= minute <= 11 * 60 + 30 or 13 * 60 <= minute <= 15 * 60


def filter_intraday_trading_items(
    items: list[dict[str, Any]], limit: int | None = None
) -> list[dict[str, Any]]:
    filtered = [item for item in items if intraday_item_is_trading_minute(item)]
    return filtered[-limit:] if limit is not None else filtered


def get_eastmoney_intraday(symbol: str, limit: int) -> dict[str, Any]:
    symbol = normalize_symbol(symbol)
    query = urlencode(
        {
            "fields1": "f1,f2,f3,f5,f6,f7,f8,f9,f10,f11,f12,f13,f14,f17",
            "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
            "ndays": 1,
            "iscr": 0,
            "secid": eastmoney_secid(symbol),
        }
    )
    payload = read_public_json(
        f"https://push2.eastmoney.com/api/qt/stock/trends2/get?{query}",
        "https://quote.eastmoney.com/",
    )
    data = payload.get("data") or {}
    trends = data.get("trends") or []
    if not trends:
        raise HTTPException(
            status_code=404, detail=f"Intraday data not found: {symbol}"
        )

    parsed_items = []
    for trend in trends:
        values = trend.split(",")
        if len(values) < 8:
            continue
        volume = to_number(values[5])
        parsed_items.append(
            {
                "time": values[0],
                "open": to_number(values[1]),
                "close": to_number(values[2]),
                "price": to_number(values[2]),
                "high": to_number(values[3]),
                "low": to_number(values[4]),
                "volume": None if volume is None else volume * 100,
                "volume_unit": "share",
                "turnover": to_number(values[6]),
                "turnover_unit": "CNY",
                "average_price": to_number(values[7]),
                "average_price_scope": "source_reported_cumulative_day_average",
            }
        )
    valid_items = filter_intraday_trading_items(parsed_items)
    items = valid_items[-limit:]
    if not items:
        raise HTTPException(
            status_code=404,
            detail=f"Intraday source returned no valid A-share trading-session minutes: {symbol}",
        )

    session_prices = [to_number(item.get("price")) for item in valid_items]
    session_highs = [to_number(item.get("high")) for item in valid_items]
    session_lows = [to_number(item.get("low")) for item in valid_items]
    opening_price = to_number(valid_items[0].get("open")) or to_number(
        valid_items[0].get("price")
    )
    return {
        "symbol": symbol,
        "name": clean_value(data.get("name")),
        "previous_close": clean_value(data.get("preClose")),
        "session_open": opening_price,
        "session_open_scope": (
            "official_open_from_09_30_exchange_minute"
            if str(valid_items[0]["time"]).endswith("09:30")
            else "first_available_trading_minute_open"
        ),
        "session_first_minute_time": valid_items[0]["time"],
        "session_high": max(value for value in session_highs if value is not None),
        "session_low": min(value for value in session_lows if value is not None),
        "session_last_price": next(
            (value for value in reversed(session_prices) if value is not None),
            None,
        ),
        "count": len(items),
        "items": items,
        "raw_count": len(parsed_items),
        "filtered_out_of_session_count": len(parsed_items) - len(valid_items),
        "session_filter": "09:30-11:30 and 13:00-15:00 Asia/Shanghai",
        "source": "eastmoney",
        "latest_market_time": items[-1]["time"],
        "queried_at": now_iso(),
        "note": "For information only. Not investment advice.",
    }


def get_tencent_intraday(symbol: str, limit: int) -> dict[str, Any]:
    symbol = normalize_symbol(symbol)
    code = market_symbol(symbol)
    payload = read_public_json(
        f"https://web.ifzq.gtimg.cn/appstock/app/minute/query?code={code}",
        "https://stockapp.finance.qq.com/",
    )
    stock = (payload.get("data") or {}).get(code) or {}
    data = stock.get("data") or {}
    rows = data.get("data") or []
    trade_date = clean_value(data.get("date"))
    if trade_date and re.fullmatch(r"\d{8}", str(trade_date)):
        try:
            trade_date = datetime.strptime(str(trade_date), "%Y%m%d").date().isoformat()
        except ValueError as exc:
            raise HTTPException(
                status_code=502,
                detail=f"Unexpected Tencent intraday date for {symbol}: {trade_date}",
            ) from exc
    if not rows or not trade_date:
        raise HTTPException(
            status_code=404, detail=f"Intraday data not found: {symbol}"
        )

    parsed = []
    raw_count = 0
    previous_volume = 0.0
    previous_turnover = 0.0
    for row in rows:
        values = row.split()
        if len(values) < 4:
            continue
        cumulative_volume = to_number(values[2])
        cumulative_turnover = to_number(values[3])
        if cumulative_volume is None or cumulative_turnover is None:
            continue
        raw_count += 1
        item = {
            "time": f"{trade_date} {values[0][:2]}:{values[0][2:]}",
            "open": None,
            "close": to_number(values[1]),
            "price": to_number(values[1]),
            "high": None,
            "low": None,
            "volume": max(0.0, cumulative_volume - previous_volume) * 100,
            "turnover": max(0.0, cumulative_turnover - previous_turnover),
            "volume_unit": "share",
            "turnover_unit": "CNY",
            "average_price": None,
            "average_price_scope": "unavailable_from_tencent_minute_source",
        }
        if not intraday_item_is_trading_minute(item):
            continue
        parsed.append(item)
        previous_volume = cumulative_volume
        previous_turnover = cumulative_turnover
    items = parsed[-limit:]
    if not items:
        raise HTTPException(
            status_code=404, detail=f"Intraday data not found: {symbol}"
        )
    quote = (stock.get("qt") or {}).get(code) or []
    quote_open = to_number(quote[5]) if len(quote) > 5 else None
    opening_price = quote_open or to_number(parsed[0].get("price"))
    parsed_prices = [to_number(item.get("price")) for item in parsed]
    quote_high = to_number(quote[33]) if len(quote) > 33 else None
    quote_low = to_number(quote[34]) if len(quote) > 34 else None
    return {
        "symbol": symbol,
        "name": clean_value(quote[1]) if len(quote) > 1 else None,
        "previous_close": to_number(quote[4]) if len(quote) > 4 else None,
        "session_open": opening_price,
        "session_open_scope": (
            "official_open_from_tencent_quote"
            if quote_open is not None
            else "first_trading_minute_price_fallback"
        ),
        "session_first_minute_time": parsed[0]["time"],
        "session_high": quote_high
        if quote_high is not None
        else max(value for value in parsed_prices if value is not None),
        "session_low": quote_low
        if quote_low is not None
        else min(value for value in parsed_prices if value is not None),
        "session_last_price": next(
            (value for value in reversed(parsed_prices) if value is not None),
            None,
        ),
        "count": len(items),
        "items": items,
        "raw_count": raw_count,
        "filtered_out_of_session_count": raw_count - len(parsed),
        "session_filter": "09:30-11:30 and 13:00-15:00 Asia/Shanghai",
        "source": "tencent",
        "latest_market_time": items[-1]["time"],
        "queried_at": now_iso(),
        "note": "For information only. Not investment advice.",
    }


def intraday_item_is_unfinished(item_time: Any) -> bool:
    timestamp = parse_intraday_minute(item_time)
    if timestamp is None:
        return False
    now = datetime.now(MARKET_TIMEZONE)
    return (
        timestamp.date() == now.date()
        and timestamp.hour == now.hour
        and timestamp.minute == now.minute
        and market_status_at(now) == "open"
    )


def add_intraday_completion_flags(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    for item in items:
        item["is_current_minute_unfinished"] = intraday_item_is_unfinished(
            item.get("time")
        )
    return items


def percentage_change(current: float | None, reference: float | None) -> float | None:
    if current is None or reference in (None, 0):
        return None
    return round((current - reference) / reference * 100, 4)


def intraday_mechanical_indicators(
    items: list[dict[str, Any]],
    opening_price: float | None = None,
    opening_price_scope: str | None = None,
    session_high: float | None = None,
    session_low: float | None = None,
) -> dict[str, Any]:
    items = filter_intraday_trading_items(items)
    if not items:
        return {"status": "unavailable_without_trading_session_minutes"}
    prices = [to_number(item.get("price") or item.get("close")) for item in items]
    valid_prices = [price for price in prices if price is not None]
    if not valid_prices:
        return {"status": "unavailable_without_minute_prices"}

    current = valid_prices[-1]

    def window_return(minutes: int) -> float | None:
        if len(valid_prices) < minutes + 1:
            return None
        return percentage_change(current, valid_prices[-(minutes + 1)])

    highs = [
        to_number(item.get("high")) or to_number(item.get("price")) for item in items
    ]
    lows = [
        to_number(item.get("low")) or to_number(item.get("price")) for item in items
    ]
    returned_window_high = max(value for value in highs if value is not None)
    returned_window_low = min(value for value in lows if value is not None)
    day_high = session_high if session_high is not None else returned_window_high
    day_low = session_low if session_low is not None else returned_window_low
    first_returned_price = to_number(items[0].get("price")) or to_number(
        items[0].get("close")
    )
    source_average = to_number(items[-1].get("average_price"))
    total_turnover = sum(to_number(item.get("turnover")) or 0 for item in items)
    total_volume = sum(to_number(item.get("volume")) or 0 for item in items)
    calculated_average = total_turnover / total_volume if total_volume else None
    average_price = source_average or calculated_average
    average_scope = (
        items[-1].get("average_price_scope")
        if source_average is not None
        else "returned_minutes_vwap_not_full_day"
    )
    recent_turnover = sum(to_number(item.get("turnover")) or 0 for item in items[-5:])
    prior_turnover = sum(to_number(item.get("turnover")) or 0 for item in items[-10:-5])

    return {
        "status": "available",
        "return_5m": window_return(5),
        "return_15m": window_return(15),
        "return_30m": window_return(30),
        "distance_from_high_pct": percentage_change(current, day_high),
        "distance_from_low_pct": percentage_change(current, day_low),
        "price_above_average_pct": percentage_change(current, average_price),
        "average_price": average_price,
        "average_price_scope": average_scope,
        "opening_price": opening_price,
        "opening_price_scope": opening_price_scope or "unavailable",
        "return_from_open_pct": percentage_change(current, opening_price),
        "first_returned_minute_time": items[0].get("time"),
        "first_returned_minute_price": first_returned_price,
        "return_from_first_returned_minute_pct": percentage_change(
            current, first_returned_price
        ),
        "turnover_last_5_reported_minutes": recent_turnover,
        "turnover_previous_5_reported_minutes": prior_turnover
        if len(items) >= 10
        else None,
        "turnover_speed_5m_vs_previous_5m_pct": (
            percentage_change(recent_turnover, prior_turnover)
            if len(items) >= 10
            else None
        ),
        "at_intraday_high": current >= max(valid_prices),
        "at_intraday_low": current <= min(valid_prices),
        "definitions": {
            "returns": "Current price compared with the price N reported trading minutes earlier.",
            "return_from_open": "Current price compared with the official session opening price, even when the returned minute window starts later than 09:30.",
            "return_from_first_returned_minute": "Current price compared with the first minute included in this response; this is not labeled as the opening return.",
            "turnover_speed": "Most recent five reported trading minutes compared with the preceding five; lunch-break minutes are not generated.",
            "average_price": "Source cumulative-day average when available; otherwise VWAP of the returned minute window only.",
        },
    }


def get_intraday_data(symbol: str, limit: int) -> dict[str, Any]:
    source_getters = (
        ("eastmoney", get_eastmoney_intraday),
        ("tencent", get_tencent_intraday),
    )

    def finalize_payload(
        payload: dict[str, Any], source: str, errors: list[str]
    ) -> dict[str, Any]:
        original_count = len(payload["items"])
        payload["items"] = filter_intraday_trading_items(payload["items"], limit)
        if not payload["items"]:
            raise HTTPException(
                status_code=404,
                detail=f"{source} returned no valid trading-session minutes.",
            )
        payload["items"] = add_intraday_completion_flags(payload["items"])
        payload["count"] = len(payload["items"])
        payload["filtered_out_of_session_count"] = (
            payload.get("filtered_out_of_session_count", 0)
            + original_count
            - len(payload["items"])
        )
        payload["latest_market_time"] = payload["items"][-1]["time"]
        payload["market_time"] = format_market_time(payload["latest_market_time"])
        payload["open"] = payload.get("session_open")
        payload["high"] = payload.get("session_high")
        payload["low"] = payload.get("session_low")
        payload["mechanical_indicators"] = intraday_mechanical_indicators(
            payload["items"],
            opening_price=to_number(payload.get("session_open")),
            opening_price_scope=payload.get("session_open_scope"),
            session_high=to_number(payload.get("session_high")),
            session_low=to_number(payload.get("session_low")),
        )
        payload["security_type"] = security_metadata(symbol)["security_type"]
        payload["exchange"] = security_metadata(symbol)["exchange"]
        payload["source_errors"] = errors
        payload["note"] = (
            "Minute facts and mechanical indicators only; no trading or investment judgement is generated."
        )
        return payload

    executor = ThreadPoolExecutor(max_workers=len(source_getters))
    futures = {
        executor.submit(getter, symbol, limit): source
        for source, getter in source_getters
    }
    pending = set(futures)
    errors: list[str] = []
    status_codes: list[int] = []
    deadline = perf_counter() + 9
    try:
        while pending:
            remaining = deadline - perf_counter()
            if remaining <= 0:
                break
            completed, pending = wait(
                pending,
                timeout=remaining,
                return_when=FIRST_COMPLETED,
            )
            if not completed:
                break
            for future in completed:
                source = futures[future]
                try:
                    return finalize_payload(future.result(), source, errors)
                except HTTPException as exc:
                    errors.append(f"{source}: {exc.detail}")
                    status_codes.append(exc.status_code)
                except Exception as exc:  # pragma: no cover - defensive source boundary
                    errors.append(f"{source}: {exc}")
                    status_codes.append(502)
        for future in pending:
            future.cancel()
            errors.append(f"{futures[future]}: request exceeded the 9 second budget")
            status_codes.append(502)
    finally:
        executor.shutdown(wait=False, cancel_futures=True)

    status_code = (
        404 if status_codes and all(code == 404 for code in status_codes) else 502
    )
    raise HTTPException(status_code=status_code, detail="; ".join(errors))


def get_auction_data(symbol: str) -> dict[str, Any]:
    payload = get_quote_data(symbol)
    quote = payload["quote"]
    opening_price = to_number(quote.get("open"))
    previous_close = to_number(quote.get("previous_close"))
    opening_change = (
        opening_price - previous_close
        if opening_price is not None and previous_close is not None
        else None
    )
    return {
        "symbol": quote.get("symbol"),
        "name": quote.get("name"),
        "security_type": quote.get("security_type"),
        "exchange": quote.get("exchange"),
        "trade_date": quote.get("trade_date"),
        "auction_period": "09:15-09:25 Asia/Shanghai",
        "auction_price": opening_price,
        "auction_price_status": "opening_price_from_public_quote",
        "auction_change": opening_change,
        "auction_change_pct": percentage_change(opening_price, previous_close),
        "auction_turnover": None,
        "final_auction_volume": None,
        "unmatched_bid_volume": None,
        "unmatched_ask_volume": None,
        "cancellation_change": None,
        "open": opening_price,
        "previous_close": previous_close,
        "auction_market_time": None,
        "source_updated_at": quote.get("source_updated_at"),
        "source": payload["source"],
        "queried_at": payload["queried_at"],
        "data_status": "partial_data" if opening_price is not None else "no_data",
        "unavailable_fields": [
            "auction_price_path_09_15_to_09_25",
            "auction_turnover",
            "final_auction_volume",
            "unmatched_bid_volume",
            "unmatched_ask_volume",
            "cancellation_change",
            "auction_market_time",
        ],
        "note": (
            "The public quote provides the opening price only. It does not provide a verifiable full call-auction "
            "process, unmatched orders, or cancellation changes."
        ),
    }


def filter_a_share_securities_data(
    security_type: str,
    exclude_st: bool,
    change_pct_min: float | None,
    change_pct_max: float | None,
    turnover_min: float | None,
    turnover_rate_min: float | None,
    above_average_price: bool | None,
    market_cap_max: float | None,
    limit: int,
    market_snapshot: dict[str, Any] | None = None,
) -> dict[str, Any]:
    normalized_type = security_type.strip().lower()
    if normalized_type not in {"stock", "a_share"}:
        raise HTTPException(
            status_code=400,
            detail="This public all-market filter currently supports ordinary A-share stocks only.",
        )
    if (
        change_pct_min is not None
        and change_pct_max is not None
        and change_pct_min > change_pct_max
    ):
        raise HTTPException(
            status_code=400,
            detail="change_pct_min cannot be greater than change_pct_max.",
        )

    market_snapshot = market_snapshot or get_cached_all_market_quote_snapshot()
    rows = market_snapshot["rows"]
    matched = []
    for row in rows:
        name = str(row.get("name") or "")
        change_pct = to_number(row.get("change_pct"))
        turnover = to_number(row.get("turnover"))
        turnover_rate = to_number(row.get("turnover_rate"))
        market_cap = to_number(row.get("total_market_value"))
        volume = to_number(row.get("volume"))
        price = to_number(row.get("price"))
        average_price = turnover / (volume * 100) if turnover and volume else None
        if "退" in name or price is None:
            continue
        if exclude_st and is_st_security(name):
            continue
        if change_pct_min is not None and (
            change_pct is None or change_pct < change_pct_min
        ):
            continue
        if change_pct_max is not None and (
            change_pct is None or change_pct > change_pct_max
        ):
            continue
        if turnover_min is not None and (turnover is None or turnover < turnover_min):
            continue
        if turnover_rate_min is not None and (
            turnover_rate is None or turnover_rate < turnover_rate_min
        ):
            continue
        if market_cap_max is not None and (
            market_cap is None or market_cap > market_cap_max
        ):
            continue
        if above_average_price is True and (
            average_price is None or price <= average_price
        ):
            continue
        matched.append(
            {
                "symbol": row["symbol"],
                "name": row["name"],
                "security_type": "a_share",
                "exchange": exchange_for_symbol(str(row["symbol"])),
                "price": price,
                "change_pct": change_pct,
                "turnover": turnover,
                "turnover_unit": "CNY",
                "turnover_rate": turnover_rate,
                "total_market_value": market_cap,
                "total_market_value_unit": "CNY",
                "average_price": average_price,
                "price_above_average_pct": percentage_change(price, average_price),
                "market_time": row.get("market_time"),
            }
        )

    market_times = sorted(
        item["market_time"] for item in matched if item.get("market_time")
    )
    conditions = {
        "security_type": "stock",
        "exclude_st": exclude_st,
        "change_pct_min": change_pct_min,
        "change_pct_max": change_pct_max,
        "turnover_min": turnover_min,
        "turnover_rate_min": turnover_rate_min,
        "above_average_price": above_average_price,
        "market_cap_max": market_cap_max,
    }
    source_errors = list(market_snapshot.get("source_errors") or [])
    served_from_stale_cache = bool(market_snapshot.get("served_from_stale_cache"))
    return {
        "matched_count": len(matched),
        "returned_count": min(len(matched), limit),
        "conditions": conditions,
        "results": matched[:limit],
        "sort_order": "public_source_change_pct_desc",
        "source": normalize_sources(market_snapshot.get("source")),
        "market_time": (
            market_times[-1] if market_times else market_snapshot.get("market_time")
        ),
        "source_fetch_time": market_snapshot.get("queried_at"),
        "queried_at": now_iso(),
        "data_status": (
            "partial_data"
            if served_from_stale_cache or source_errors
            else market_snapshot.get("data_status", "full_data")
        ),
        "source_errors": source_errors,
        "served_from_stale_cache": served_from_stale_cache,
        "stale_cache_age_seconds": market_snapshot.get("stale_cache_age_seconds"),
        "scope": "Mechanical conditions only; ordinary A shares only, excluding ETFs, funds, B shares, and delisting-arrangement securities.",
        "note": "No hidden weights, scores, recommendations, or trading conclusions are applied.",
    }


def candidate_history_gate(
    context: dict[str, Any] | None,
    required_windows: list[int],
    minimum_return_pct: float,
    market_time: str | None = None,
    assessment_time: str | None = None,
) -> tuple[dict[str, Any], list[str]]:
    if not context:
        return {}, ["historical_context_unavailable"]
    windows = context.get("windows") or {}
    selected: dict[str, Any] = {}
    rejections = []
    for window in required_windows:
        metrics = windows.get(str(window)) or {}
        selected[str(window)] = {
            key: metrics.get(key)
            for key in (
                "window_complete",
                "start_date",
                "end_date",
                "return_pct",
                "annualized_volatility_pct",
                "maximum_drawdown_pct",
                "distance_from_high_pct",
                "distance_from_low_pct",
            )
        }
        if not metrics.get("window_complete"):
            rejections.append(f"history_window_incomplete:{window}")
            continue
        return_pct = to_number(metrics.get("return_pct"))
        if return_pct is None:
            rejections.append(f"history_return_unavailable:{window}")
        elif return_pct < minimum_return_pct:
            rejections.append(f"history_return_below_minimum:{window}")
    alignment = completed_history_alignment(
        clean_value(context.get("latest_trade_date")),
        market_time,
        assessment_time,
    )
    if alignment["status"] not in {
        "aligned_to_snapshot",
        "expected_intraday_one_session_lag",
    }:
        rejections.append(str(alignment["status"]))
    return {
        "latest_trade_date": context.get("latest_trade_date"),
        "source_sessions": context.get("source_sessions"),
        "windows": selected,
        "latest_volume_vs_20_session_average_ratio": (
            ((windows.get("20") or {}).get("volume") or {}).get(
                "latest_vs_prior_average_ratio"
            )
        ),
        "source": context.get("source"),
        "served_from_stale_cache": context.get("served_from_stale_cache", False),
        "stale_cache_age_seconds": context.get("stale_cache_age_seconds"),
        "as_of_alignment": alignment,
    }, rejections


def completed_history_alignment(
    latest_trade_date: str | None,
    market_time: str | None,
    assessment_time: str | None = None,
) -> dict[str, Any]:
    """Check completed daily evidence against the live snapshot without using future bars."""
    market_time_value = clean_value(market_time)
    market_date_value = (
        market_time_value.split("T", 1)[0] if market_time_value else None
    )
    assessment_time_value = clean_value(assessment_time) or market_time_value
    try:
        latest = date.fromisoformat(str(latest_trade_date))
        market_clock = datetime.fromisoformat(
            str(market_time_value).replace("Z", "+00:00")
        )
        if market_clock.tzinfo is None:
            market_clock = market_clock.replace(tzinfo=MARKET_TIMEZONE)
        market_clock = market_clock.astimezone(MARKET_TIMEZONE)
        market_date = market_clock.date()
        market_date_value = market_date.isoformat()
        assessment_clock = datetime.fromisoformat(
            str(assessment_time_value).replace("Z", "+00:00")
        )
        if assessment_clock.tzinfo is None:
            assessment_clock = assessment_clock.replace(tzinfo=MARKET_TIMEZONE)
        assessment_clock = assessment_clock.astimezone(MARKET_TIMEZONE)
    except (TypeError, ValueError):
        return {
            "status": "alignment_unavailable",
            "latest_trade_date": latest_trade_date,
            "market_date": market_date_value,
            "completed_session_gap": None,
            "assessment_time": assessment_time_value,
        }
    if latest > market_date:
        status = "history_after_market_snapshot"
        session_gap = None
    else:
        session_gap = 0
        cursor = latest + timedelta(days=1)
        while cursor <= market_date:
            confirmed = is_confirmed_a_share_trading_day(cursor)
            if confirmed is True or (confirmed is None and cursor.weekday() < 5):
                session_gap += 1
            cursor += timedelta(days=1)
        if session_gap == 0:
            status = "aligned_to_snapshot"
        elif (
            session_gap == 1
            and assessment_clock.date() == market_date
            and (assessment_clock.hour, assessment_clock.minute) < (15, 5)
        ):
            status = "expected_intraday_one_session_lag"
        elif session_gap == 1:
            status = "history_stale_after_session_close"
        else:
            status = "history_stale_for_market_snapshot"
    return {
        "status": status,
        "latest_trade_date": latest_trade_date,
        "market_date": market_date_value,
        "completed_session_gap": session_gap,
        "assessment_time": assessment_clock.isoformat(),
        "assessment_phase": (
            "before_1505"
            if assessment_clock.date() == market_date
            and (assessment_clock.hour, assessment_clock.minute) < (15, 5)
            else "after_1505_or_later_assessment"
        ),
        "lookahead_guard": "latest_completed_history_date_must_not_follow_market_snapshot_date",
    }


def current_snapshot_time_alignment(
    overview_market_time: str | None,
    filter_payloads: dict[str, dict[str, Any]],
    maximum_gap_seconds: int = 300,
    enforce_live_freshness: bool = False,
    *,
    reference_label: str | None = "market_overview",
) -> dict[str, Any]:
    component_times = {
        **({reference_label: clean_value(overview_market_time)} if reference_label else {}),
        **{
            name: clean_value(payload.get("market_time"))
            for name, payload in filter_payloads.items()
        },
    }
    missing = [name for name, value in component_times.items() if not value]
    parsed: dict[str, datetime] = {}
    parse_errors = []
    for name, value in component_times.items():
        if not value:
            continue
        try:
            timestamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            if timestamp.tzinfo is None:
                timestamp = timestamp.replace(tzinfo=MARKET_TIMEZONE)
            parsed[name] = timestamp.astimezone(MARKET_TIMEZONE)
        except ValueError:
            parse_errors.append(name)
    trade_dates = sorted({value.date().isoformat() for value in parsed.values()})
    timestamps = [value.timestamp() for value in parsed.values()]
    maximum_observed_gap = (
        round(max(timestamps) - min(timestamps), 3) if timestamps else None
    )
    stale = (
        [
            name
            for name, value in component_times.items()
            if value and is_market_time_stale(value)
        ]
        if enforce_live_freshness
        else []
    )
    aligned = (
        not missing
        and not parse_errors
        and not stale
        and len(trade_dates) == 1
        and maximum_observed_gap is not None
        and maximum_observed_gap <= maximum_gap_seconds
    )
    return {
        "status": "aligned" if aligned else "quality_hold",
        "component_market_times": component_times,
        "trade_dates": trade_dates,
        "maximum_observed_gap_seconds": maximum_observed_gap,
        "maximum_allowed_gap_seconds": maximum_gap_seconds,
        "missing_time_components": missing,
        "unparseable_time_components": parse_errors,
        "stale_time_components": stale,
        "live_freshness_enforced": enforce_live_freshness,
        "boundary": "Only aligned current snapshots may promote a research candidate; descriptive facts remain visible on quality hold.",
    }


def _candidate_turnover_sort(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(
        items,
        key=lambda item: (
            -(to_number(item.get("turnover")) or 0),
            str(item.get("symbol") or ""),
        ),
    )


def round_robin_candidate_preselection(
    lane_results: dict[str, list[dict[str, Any]]],
    limit: int,
) -> list[dict[str, Any]]:
    """Preserve representation across path families without a hidden composite score."""
    ordered = {
        name: _candidate_turnover_sort(items) for name, items in lane_results.items()
    }
    cursors = {name: 0 for name in ordered}
    selected: list[dict[str, Any]] = []
    by_symbol: dict[str, dict[str, Any]] = {}
    while len(selected) < limit:
        progressed = False
        for lane, rows in ordered.items():
            while cursors[lane] < len(rows):
                row = rows[cursors[lane]]
                cursors[lane] += 1
                symbol = str(row.get("symbol") or "")
                if not symbol:
                    continue
                existing = by_symbol.get(symbol)
                if existing:
                    if lane not in existing["preselection_lanes"]:
                        existing["preselection_lanes"].append(lane)
                    continue
                item = {**row, "preselection_lanes": [lane]}
                by_symbol[symbol] = item
                selected.append(item)
                progressed = True
                break
            if len(selected) >= limit:
                break
        if not progressed:
            break
    return selected


def candidate_research_lane_evidence(
    candidate: dict[str, Any],
    context: dict[str, Any] | None,
    persistence_rejections: list[str],
    market_gate_passed: bool,
    market_breadth_quality_passed: bool = True,
) -> dict[str, dict[str, Any]]:
    """Compare several observable path families; never convert them into an order."""
    windows = (context or {}).get("windows") or {}
    path_windows = ((context or {}).get("path_facts") or {}).get("windows") or {}
    current_change = to_number(candidate.get("change_pct"))
    above_average = (to_number(candidate.get("price_above_average_pct")) or 0) > 0
    return_20 = to_number((windows.get("20") or {}).get("return_pct"))
    return_60 = to_number((windows.get("60") or {}).get("return_pct"))
    short_returns = [
        value
        for key in ("1", "3", "5")
        if (value := to_number((path_windows.get(key) or {}).get("return_pct")))
        is not None
    ]
    distance_from_20_high = to_number(
        (windows.get("20") or {}).get("distance_from_high_pct")
    )
    history_gate_reasons = list(dict.fromkeys(persistence_rejections))
    shared_evidence_reasons = [
        reason
        for reason in history_gate_reasons
        if reason
        in {
            "historical_context_unavailable",
            "alignment_unavailable",
            "history_after_market_snapshot",
            "history_stale_after_session_close",
            "history_stale_for_market_snapshot",
            "current_snapshot_time_alignment_failed",
            "candidate_quote_time_alignment_failed",
        }
    ]

    def lane(status: bool, reasons: list[str], facts: dict[str, Any]) -> dict[str, Any]:
        return {
            "observed": bool(status and not reasons),
            "failed_conditions": reasons,
            "facts": facts,
            "boundary": "Observable research path only; no continuation, reversal, entry, or trade instruction is implied.",
        }

    continuation_reasons = list(history_gate_reasons)
    if "continuation" not in candidate.get("preselection_lanes", []):
        continuation_reasons.append("not_in_caller_continuation_filter")
    if not market_breadth_quality_passed:
        continuation_reasons.append("market_breadth_time_quality_hold")
    if not market_gate_passed:
        continuation_reasons.append("market_breadth_gate_failed")

    pullback_reasons = list(shared_evidence_reasons)
    if "controlled_pullback" not in candidate.get("preselection_lanes", []):
        pullback_reasons.append("not_in_caller_controlled_pullback_filter")
    if return_20 is None or return_20 <= 0:
        pullback_reasons.append("positive_20_session_path_not_observed")
    if current_change is None or not (-3.0 <= current_change <= 1.0):
        pullback_reasons.append("current_change_outside_pullback_observation_band")
    if distance_from_20_high is None or not (-15.0 <= distance_from_20_high < 0):
        pullback_reasons.append(
            "distance_from_20_session_high_outside_observation_band"
        )

    repair_reasons = list(shared_evidence_reasons)
    if "early_repair" not in candidate.get("preselection_lanes", []):
        repair_reasons.append("not_in_caller_early_repair_filter")
    if return_20 is None or return_20 >= 0:
        repair_reasons.append("negative_20_session_path_not_observed")
    if not short_returns or max(short_returns) <= 0:
        repair_reasons.append("positive_short_completed_path_not_observed")
    if current_change is None or current_change <= 0:
        repair_reasons.append("positive_current_snapshot_not_observed")
    elif not (0.2 <= current_change <= 4.0):
        repair_reasons.append("current_change_outside_early_repair_filter")
    if not above_average:
        repair_reasons.append("price_not_above_current_session_average")

    resilience_reasons = list(shared_evidence_reasons)
    if "relative_resilience_in_weak_breadth" not in candidate.get(
        "preselection_lanes", []
    ):
        resilience_reasons.append("not_in_weak_breadth_resilience_filter")
    if not market_breadth_quality_passed:
        resilience_reasons.append("market_breadth_time_quality_hold")
    elif market_gate_passed:
        resilience_reasons.append("broad_market_gate_did_not_fail")
    if current_change is None or current_change <= 0:
        resilience_reasons.append("positive_relative_snapshot_not_observed")
    elif not (0.2 <= current_change <= 6.0):
        resilience_reasons.append("current_change_outside_resilience_filter")
    if return_20 is None or return_20 <= 0:
        resilience_reasons.append("positive_20_session_path_not_observed")
    if not above_average:
        resilience_reasons.append("price_not_above_current_session_average")

    return {
        "continuation": lane(
            True,
            list(dict.fromkeys(continuation_reasons)),
            {
                "return_20_pct": return_20,
                "return_60_pct": return_60,
                "market_gate_passed": market_gate_passed,
            },
        ),
        "controlled_pullback": lane(
            True,
            list(dict.fromkeys(pullback_reasons)),
            {
                "current_change_pct": current_change,
                "return_20_pct": return_20,
                "distance_from_20_session_high_pct": distance_from_20_high,
            },
        ),
        "early_repair": lane(
            True,
            list(dict.fromkeys(repair_reasons)),
            {
                "current_change_pct": current_change,
                "return_20_pct": return_20,
                "short_completed_returns_pct": short_returns,
            },
        ),
        "relative_resilience_in_weak_breadth": lane(
            True,
            list(dict.fromkeys(resilience_reasons)),
            {
                "current_change_pct": current_change,
                "return_20_pct": return_20,
                "price_above_average": above_average,
            },
        ),
    }


def compact_research_lane_candidate(
    item: dict[str, Any], lane_name: str
) -> dict[str, Any]:
    persistence = item.get("history_persistence") or {}
    windows = persistence.get("windows") or {}
    return {
        key: item.get(key)
        for key in (
            "symbol",
            "name",
            "price",
            "change_pct",
            "turnover",
            "turnover_rate",
            "total_market_value",
            "price_above_average_pct",
            "market_time",
        )
    } | {
        "lane_evidence": (item.get("research_lane_evidence") or {}).get(lane_name),
        "completed_history": {
            "latest_trade_date": persistence.get("latest_trade_date"),
            "as_of_alignment": persistence.get("as_of_alignment"),
            "return_20_pct": (windows.get("20") or {}).get("return_pct"),
            "return_60_pct": (windows.get("60") or {}).get("return_pct"),
            "distance_from_20_session_high_pct": (windows.get("20") or {}).get(
                "distance_from_high_pct"
            ),
        },
    }


def primary_research_lane(observed_lanes: list[str]) -> str | None:
    for lane in (
        "controlled_pullback",
        "early_repair",
        "relative_resilience_in_weak_breadth",
        "continuation",
    ):
        if lane in observed_lanes:
            return lane
    return None


def market_breadth_promotion_quality(
    overview: dict[str, Any], assessment_time: str | None = None
) -> dict[str, Any]:
    structure = overview.get("current_market_structure") or {}
    temporal_alignment = structure.get("temporal_alignment") or {}
    breadth_component_status = (overview.get("component_status") or {}).get(
        "market_breadth"
    ) or {}
    breadth_market_time = clean_value(
        (temporal_alignment.get("component_market_times") or {}).get("market_breadth")
    )
    overview_market_time = clean_value(
        (temporal_alignment.get("component_market_times") or {}).get("market_overview")
    ) or clean_value(overview.get("market_time"))
    breadth_alignment = current_snapshot_time_alignment(
        overview_market_time,
        {"market_breadth": {"market_time": breadth_market_time}},
    )
    activity = overview.get("market_activity_facts") or {}
    reasons: list[str] = []
    coverage = overview.get("market_breadth_coverage_status")
    if coverage and not str(coverage).startswith("complete"):
        reasons.append("market_breadth_coverage_incomplete")
    if breadth_alignment.get("status") != "aligned":
        reasons.append("market_breadth_not_temporally_aligned_with_indices")
    if breadth_component_status.get("status") not in {"live", "fresh_cache"}:
        reasons.append("market_breadth_component_not_current")
    if not breadth_market_time:
        reasons.append("market_breadth_market_time_unavailable")
    else:
        try:
            assessment_clock = datetime.fromisoformat(
                str(assessment_time or now_iso()).replace("Z", "+00:00")
            )
            if assessment_clock.tzinfo is None:
                assessment_clock = assessment_clock.replace(tzinfo=MARKET_TIMEZONE)
            else:
                assessment_clock = assessment_clock.astimezone(MARKET_TIMEZONE)
        except ValueError:
            assessment_clock = datetime.now(MARKET_TIMEZONE)
        if is_market_time_stale(breadth_market_time, assessment_clock):
            reasons.append("market_breadth_market_time_stale")
    if activity.get("rise_count") is None or activity.get("fall_count") is None:
        reasons.append("market_breadth_counts_unavailable")
    reasons = list(dict.fromkeys(reasons))
    return {
        "status": "eligible" if not reasons else "quality_hold",
        "passed": not reasons,
        "failed_conditions": reasons,
        "market_time": breadth_market_time,
        "component_status": breadth_component_status.get("status"),
        "coverage_status": coverage,
        "temporal_alignment_status": breadth_alignment.get("status"),
        "overview_structure_alignment_status": temporal_alignment.get("status"),
        "breadth_to_index_alignment": breadth_alignment,
        "boundary": (
            "Continuation and weak-breadth relative-resilience lanes may use breadth only when "
            "its timestamp is aligned with the index snapshot and its component is current."
        ),
    }


def screen_a_share_research_candidates_data(
    change_pct_min: float,
    change_pct_max: float,
    turnover_min: float,
    turnover_rate_min: float,
    market_cap_max: float,
    candidate_limit: int,
    history_pool_limit: int,
    minimum_market_rise_to_fall_ratio: float,
    required_positive_history_windows: list[int],
    minimum_history_return_pct: float,
    detail_level: str,
) -> dict[str, Any]:
    started_at = perf_counter()
    assessment_time = now_iso()
    overview_results, overview_status, overview_errors = collect_components(
        {"market_overview": lambda: get_market_overview_data(10)},
        10,
        COMPOSITE_TOOL_EXECUTOR,
    )
    overview = overview_results.get("market_overview") or {}
    activity = overview.get("market_activity_facts") or {}
    rise_to_fall_ratio = to_number(activity.get("rise_to_fall_ratio"))
    breadth_promotion_quality = market_breadth_promotion_quality(
        overview, assessment_time
    )
    market_gate = {
        "minimum_rise_to_fall_ratio": minimum_market_rise_to_fall_ratio,
        "observed_rise_to_fall_ratio": rise_to_fall_ratio,
        "rise_count": activity.get("rise_count"),
        "fall_count": activity.get("fall_count"),
        "limit_up_count": activity.get("limit_up_count"),
        "limit_down_count": activity.get("limit_down_count"),
        "passed": rise_to_fall_ratio is not None
        and rise_to_fall_ratio >= minimum_market_rise_to_fall_ratio,
        "promotion_quality": breadth_promotion_quality,
    }
    screen_conditions = {
        "exclude_st": True,
        "change_pct_min": change_pct_min,
        "change_pct_max": change_pct_max,
        "turnover_min_cny": turnover_min,
        "turnover_rate_min_pct": turnover_rate_min,
        "above_average_price": True,
        "market_cap_max_cny": market_cap_max,
        "preselection_sort": "lane_round_robin_then_turnover_desc_then_symbol",
        "minimum_market_rise_to_fall_ratio": minimum_market_rise_to_fall_ratio,
        "required_positive_history_windows": required_positive_history_windows,
        "minimum_history_return_pct": minimum_history_return_pct,
        "comparative_path_filters": {
            "controlled_pullback": {
                "change_pct_band": [-3.0, 1.0],
                "above_average_price": None,
            },
            "early_repair": {
                "change_pct_band": [0.2, 4.0],
                "above_average_price": True,
            },
            "relative_resilience_in_weak_breadth": {
                "change_pct_band": [0.2, 6.0],
                "above_average_price": True,
                "market_breadth_requirement": "observed_rise_to_fall_ratio_below_caller_threshold_with_current_aligned_breadth",
            },
        },
    }
    empty_lanes = {
        name: {"observed_count": 0, "candidates": []}
        for name in (
            "continuation",
            "controlled_pullback",
            "early_repair",
            "relative_resilience_in_weak_breadth",
        )
    }
    if not overview:
        return {
            "selection_status": "no_candidate_due_to_incomplete_base_evidence",
            "no_candidate": True,
            "research_candidates": [],
            "research_lanes": empty_lanes,
            "preselected_candidates": [],
            "preselected_count": 0,
            "accepted_count": 0,
            "market_gate": market_gate,
            "screen_conditions": screen_conditions,
            "component_status": overview_status,
            "source_errors": overview_errors,
            "missing_fields": ["market_overview"],
            "data_status": "partial_data",
            "queried_at": now_iso(),
            "latency_ms": int((perf_counter() - started_at) * 1000),
            "note": "No ticker is forced when the market snapshot or candidate universe is unavailable.",
        }

    repair_change_max = 4.0
    filter_specs = {
        "continuation_filter": {
            "change_pct_min": change_pct_min,
            "change_pct_max": change_pct_max,
            "above_average_price": True,
        },
        "controlled_pullback_filter": {
            "change_pct_min": -3.0,
            "change_pct_max": 1.0,
            "above_average_price": None,
        },
        "early_repair_filter": {
            "change_pct_min": 0.2,
            "change_pct_max": repair_change_max,
            "above_average_price": True,
        },
    }
    if not market_gate["passed"] and breadth_promotion_quality["passed"]:
        filter_specs["relative_resilience_filter"] = {
            "change_pct_min": 0.2,
            "change_pct_max": 6.0,
            "above_average_price": True,
        }
    snapshot_results, snapshot_status, snapshot_errors = collect_components(
        {"all_market_snapshot": get_cached_all_market_quote_snapshot},
        12,
        COMPOSITE_TOOL_EXECUTOR,
    )
    shared_market_snapshot = snapshot_results.get("all_market_snapshot")
    if not shared_market_snapshot:
        return {
            "selection_status": "no_candidate_due_to_incomplete_base_evidence",
            "no_candidate": True,
            "research_candidates": [],
            "research_lanes": empty_lanes,
            "preselected_candidates": [],
            "preselected_count": 0,
            "accepted_count": 0,
            "market_gate": market_gate,
            "screen_conditions": screen_conditions,
            "component_status": {**overview_status, **snapshot_status},
            "source": normalize_sources(overview.get("source")),
            "source_errors": [*overview_errors, *snapshot_errors],
            "missing_fields": ["all_market_snapshot"],
            "data_status": "partial_data",
            "market_time": overview.get("market_time"),
            "queried_at": now_iso(),
            "latency_ms": int((perf_counter() - started_at) * 1000),
            "note": "No ticker is forced when the current all-market universe is unavailable.",
        }
    filter_loaders = {
        key: lambda spec=spec: filter_a_share_securities_data(
            security_type="stock",
            exclude_st=True,
            change_pct_min=spec["change_pct_min"],
            change_pct_max=spec["change_pct_max"],
            turnover_min=turnover_min,
            turnover_rate_min=turnover_rate_min,
            above_average_price=spec["above_average_price"],
            market_cap_max=market_cap_max,
            limit=200,
            market_snapshot=shared_market_snapshot,
        )
        for key, spec in filter_specs.items()
    }
    filter_results, filter_status, filter_errors = collect_components(
        filter_loaders, 12, COMPOSITE_TOOL_EXECUTOR
    )
    base_status = {**overview_status, **snapshot_status, **filter_status}
    base_errors = [*overview_errors, *snapshot_errors, *filter_errors]
    available_filters = {key: value for key, value in filter_results.items() if value}
    if not available_filters:
        return {
            "selection_status": "no_candidate_due_to_incomplete_base_evidence",
            "no_candidate": True,
            "research_candidates": [],
            "research_lanes": empty_lanes,
            "preselected_candidates": [],
            "preselected_count": 0,
            "accepted_count": 0,
            "market_gate": market_gate,
            "screen_conditions": screen_conditions,
            "component_status": base_status,
            "source": normalize_sources(overview.get("source")),
            "source_errors": base_errors,
            "missing_fields": list(filter_specs),
            "data_status": "partial_data",
            "market_time": overview.get("market_time"),
            "queried_at": now_iso(),
            "latency_ms": int((perf_counter() - started_at) * 1000),
            "note": "No ticker is forced when the candidate universe is unavailable.",
        }

    lane_rows = {
        "continuation": (filter_results.get("continuation_filter") or {}).get("results")
        or [],
        "controlled_pullback": (
            filter_results.get("controlled_pullback_filter") or {}
        ).get("results")
        or [],
        "early_repair": (filter_results.get("early_repair_filter") or {}).get("results")
        or [],
        "relative_resilience_in_weak_breadth": (
            filter_results.get("relative_resilience_filter") or {}
        ).get("results")
        or [],
    }
    snapshot_alignment = current_snapshot_time_alignment(
        overview.get("market_time"),
        available_filters,
        enforce_live_freshness=True,
    )
    preselected = round_robin_candidate_preselection(lane_rows, history_pool_limit)
    candidate_snapshot_alignments = {
        str(item["symbol"]): current_snapshot_time_alignment(
            overview.get("market_time"),
            {"candidate_quote": {"market_time": item.get("market_time")}},
            enforce_live_freshness=True,
        )
        for item in preselected
    }
    history_loaders = (
        {
            f"history:{item['symbol']}": lambda item=item: (
                get_cached_historical_context_data(str(item["symbol"]))
            )
            for item in preselected
            if candidate_snapshot_alignments[str(item["symbol"])]["status"] == "aligned"
        }
        if snapshot_alignment["status"] == "aligned"
        else {}
    )
    histories, history_status, history_errors = (
        collect_components(history_loaders, 15, COMPOSITE_TOOL_EXECUTOR)
        if history_loaders
        else ({}, {}, [])
    )
    market_time = overview.get("market_time")
    evaluated = []
    accepted = []
    legacy_continuation_candidates = []
    rejected = []
    lane_candidates: dict[str, list[dict[str, Any]]] = {
        name: [] for name in empty_lanes
    }
    for candidate in preselected:
        symbol = str(candidate["symbol"])
        candidate_snapshot_alignment = candidate_snapshot_alignments[symbol]
        context = histories.get(f"history:{symbol}")
        persistence, rejection_reasons = candidate_history_gate(
            context,
            required_positive_history_windows,
            minimum_history_return_pct,
            clean_value(candidate.get("market_time")),
            assessment_time,
        )
        if snapshot_alignment["status"] != "aligned":
            rejection_reasons.append("current_snapshot_time_alignment_failed")
        if candidate_snapshot_alignment["status"] != "aligned":
            rejection_reasons.append("candidate_quote_time_alignment_failed")
        lane_evidence = candidate_research_lane_evidence(
            candidate,
            context,
            rejection_reasons,
            bool(market_gate["passed"]),
            bool(breadth_promotion_quality["passed"]),
        )
        observed_lanes = [
            name for name, evidence in lane_evidence.items() if evidence["observed"]
        ]
        primary_lane = primary_research_lane(observed_lanes)
        dynamic_rejection_reasons = list(
            dict.fromkeys(
                reason
                for evidence in lane_evidence.values()
                for reason in evidence["failed_conditions"]
            )
        )
        item = {
            **candidate,
            "history_persistence": persistence,
            "candidate_snapshot_time_alignment": candidate_snapshot_alignment,
            "research_lane_evidence": lane_evidence,
            "observed_research_lanes": observed_lanes,
            "primary_lane": primary_lane,
            "primary_lane_gate_passed": primary_lane is not None,
            "evidence_gate_passed": primary_lane is not None,
            "dynamic_evidence_gate_passed": bool(observed_lanes),
            "rejection_reasons": (
                []
                if primary_lane is not None
                else ["no_dynamic_research_lane_observed", *dynamic_rejection_reasons]
            ),
            "legacy_continuation_gate": {
                "passed": lane_evidence["continuation"]["observed"],
                "failed_conditions": lane_evidence["continuation"]["failed_conditions"],
                "scope": "Compatibility audit only; it does not override the primary dynamic research lane.",
            },
            "research_status": (
                "advance_to_deeper_research"
                if observed_lanes
                else "screen_rejected_or_incomplete"
            ),
        }
        evaluated.append(item)
        for lane_name in observed_lanes:
            lane_candidates[lane_name].append(item)
        if observed_lanes:
            accepted.append(item)
        else:
            rejected.append(item)
        if lane_evidence["continuation"]["observed"]:
            legacy_continuation_candidates.append(item)

    accepted = accepted[:candidate_limit]
    legacy_continuation_candidates = legacy_continuation_candidates[:candidate_limit]
    for name in lane_candidates:
        lane_candidates[name] = _candidate_turnover_sort(lane_candidates[name])[
            :candidate_limit
        ]
    research_lanes = {
        name: {
            "observed_count": len(lane_candidates[name]),
            "candidates": (
                lane_candidates[name]
                if detail_level == "raw"
                else [
                    compact_research_lane_candidate(item, name)
                    for item in lane_candidates[name]
                ]
            ),
            "promotion_semantics": ("eligible_for_dynamic_research_candidate_output"),
        }
        for name in lane_candidates
    }
    unavailable_history = any(
        "historical_context_unavailable" in item["rejection_reasons"]
        for item in rejected
    )
    history_alignment_failed = any(
        any(
            reason
            in {
                "alignment_unavailable",
                "history_after_market_snapshot",
                "history_stale_after_session_close",
                "history_stale_for_market_snapshot",
            }
            for reason in item["rejection_reasons"]
        )
        for item in rejected
    )
    caller_history_gate_failed = any(
        any(
            reason.startswith("history_window_") or reason.startswith("history_return_")
            for reason in item["rejection_reasons"]
        )
        for item in rejected
    )
    selection_status = (
        "research_candidates_available_across_dynamic_paths"
        if accepted
        else "no_candidate_due_to_current_snapshot_time_quality"
        if snapshot_alignment["status"] != "aligned"
        else "no_candidate_due_to_candidate_quote_time_quality"
        if preselected
        and all(
            alignment["status"] != "aligned"
            for alignment in candidate_snapshot_alignments.values()
        )
        else "no_candidate_due_to_incomplete_history_evidence"
        if unavailable_history or history_alignment_failed
        else "no_candidate_due_to_history_gate"
        if caller_history_gate_failed
        else "no_candidate_due_to_dynamic_research_evidence"
    )
    all_errors = [*base_errors, *history_errors]
    alignment_statuses = [
        ((item.get("history_persistence") or {}).get("as_of_alignment") or {}).get(
            "status"
        )
        for item in evaluated
    ]
    history_alignment_complete = all(
        status in {"aligned_to_snapshot", "expected_intraday_one_session_lag"}
        for status in alignment_statuses
    )
    filter_sources = {
        source
        for payload in available_filters.values()
        for source in normalize_sources(payload.get("source"))
    }
    history_sources = {
        source
        for context in histories.values()
        if context
        for source in normalize_sources(context.get("source"))
    }
    return {
        "selection_status": selection_status,
        "no_candidate": not accepted,
        "research_candidates": accepted,
        "legacy_continuation_candidates": legacy_continuation_candidates,
        "legacy_continuation_gate": {
            "market_gate_passed": market_gate["passed"],
            "market_breadth_promotion_quality": breadth_promotion_quality,
            "accepted_count": len(legacy_continuation_candidates),
            "scope": "Compatibility audit field; it no longer suppresses independently qualified pullback, repair, or weak-breadth resilience research paths.",
        },
        "research_lanes": research_lanes,
        "rejected_candidates": rejected if detail_level == "raw" else rejected[:5],
        "preselected_candidates": evaluated
        if detail_level == "raw"
        else [
            {
                "symbol": item.get("symbol"),
                "name": item.get("name"),
                "preselection_lanes": item.get("preselection_lanes"),
                "observed_research_lanes": item.get("observed_research_lanes"),
            }
            for item in evaluated
        ],
        "preselected_count": len(preselected),
        "accepted_count": len(accepted),
        "market_gate": market_gate,
        "current_market_snapshot_pattern": (
            (overview.get("current_market_structure") or {}).get("snapshot_pattern")
        ),
        "medium_term_index_background": overview.get("medium_term_index_background"),
        "screen_conditions": screen_conditions,
        "component_status": {**base_status, **history_status},
        "data_quality": {
            "lookahead_guard": "only_completed_daily_sessions_at_or_before_the_market_snapshot_are_eligible",
            "aligned_history_count": sum(
                status in {"aligned_to_snapshot", "expected_intraday_one_session_lag"}
                for status in alignment_statuses
            ),
            "future_history_count": alignment_statuses.count(
                "history_after_market_snapshot"
            ),
            "stale_history_count": sum(
                status
                in {
                    "history_stale_after_session_close",
                    "history_stale_for_market_snapshot",
                }
                for status in alignment_statuses
            ),
            "alignment_unavailable_count": alignment_statuses.count(
                "alignment_unavailable"
            ),
            "current_snapshot_time_alignment": snapshot_alignment,
            "market_breadth_promotion_quality": breadth_promotion_quality,
            "candidate_quote_time_alignment": {
                "aligned_count": sum(
                    alignment["status"] == "aligned"
                    for alignment in candidate_snapshot_alignments.values()
                ),
                "quality_hold_count": sum(
                    alignment["status"] != "aligned"
                    for alignment in candidate_snapshot_alignments.values()
                ),
                "by_symbol": candidate_snapshot_alignments
                if detail_level == "raw"
                else None,
            },
            "historical_universe_reconstruction": "unavailable_current_live_universe_only",
            "replay_boundary": (
                "This response is not a six-month point-in-time backtest. Historical prices are completed-session facts, "
                "while market breadth, tradable-universe membership, ST status, and capitalization filters are current snapshots."
            ),
        },
        "source": sorted(
            {
                *normalize_sources(overview.get("source")),
                *filter_sources,
                *history_sources,
            }
        ),
        "source_errors": all_errors,
        "missing_fields": [
            key
            for key, status in history_status.items()
            if status.get("status")
            in {"unavailable", "unavailable_within_response_budget"}
        ],
        "data_status": (
            "full_data"
            if not all_errors
            and snapshot_alignment["status"] == "aligned"
            and history_alignment_complete
            and breadth_promotion_quality["passed"]
            else "partial_data"
        ),
        "market_time": market_time,
        "queried_at": now_iso(),
        "latency_ms": int((perf_counter() - started_at) * 1000),
        "note": (
            "Research candidates may come from continuation, controlled-pullback, early-repair, or weak-breadth "
            "relative-resilience evidence after current-quote and completed-history quality holds. Breadth-dependent "
            "lanes additionally require breadth to be current and timestamp-aligned with the indices. The legacy "
            "continuation result remains separately visible for audit compatibility. Every lane is research only and "
            "never a buy/sell instruction."
        ),
    }


def get_eastmoney_fund_flow(symbol: str, limit: int) -> dict[str, Any]:
    symbol = normalize_symbol(symbol)
    query = urlencode(
        {
            "lmt": limit,
            "klt": 101,
            "secid": eastmoney_secid(symbol),
            "fields1": "f1,f2,f3,f7",
            "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61,f62,f63",
        }
    )
    payload = read_public_json(
        f"https://push2his.eastmoney.com/api/qt/stock/fflow/daykline/get?{query}",
        "https://quote.eastmoney.com/",
    )
    data = payload.get("data") or {}
    klines = data.get("klines") or []
    if not klines:
        raise HTTPException(
            status_code=404, detail=f"Fund-flow data not found: {symbol}"
        )

    items = []
    for kline in klines[-limit:]:
        values = kline.split(",")
        if len(values) < 13:
            continue
        items.append(
            {
                "date": values[0],
                "main_net_inflow": to_number(values[1]),
                "small_net_inflow": to_number(values[2]),
                "medium_net_inflow": to_number(values[3]),
                "large_net_inflow": to_number(values[4]),
                "super_large_net_inflow": to_number(values[5]),
                "main_net_inflow_pct": to_number(values[6]),
                "close": to_number(values[11]),
                "change_pct": to_number(values[12]),
            }
        )

    return {
        "symbol": symbol,
        "name": clean_value(data.get("name")),
        "count": len(items),
        "items": items,
        "source": "eastmoney",
        "latest_market_date": items[-1]["date"],
        "queried_at": now_iso(),
        "note": "Fund-flow figures are public-market estimates, for information only.",
    }


def get_sina_fund_flow(symbol: str, _: int) -> dict[str, Any]:
    symbol = normalize_symbol(symbol)
    code = market_symbol(symbol)
    payload_future = SINA_AUX_EXECUTOR.submit(
        read_sina_object,
        (
            "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
            f"MoneyFlow.ssi_ssfx_flzjtj?daima={code}"
        ),
        "https://finance.sina.com.cn/",
    )
    quote_future = SINA_AUX_EXECUTOR.submit(get_sina_quote, symbol)
    try:
        payload = payload_future.result()
        quote = quote_future.result()
    finally:
        payload_future.cancel()
        quote_future.cancel()
    trade_date = derive_quote_timestamps(quote.get("source_updated_at"))["trade_date"]
    if not payload or not trade_date:
        raise HTTPException(
            status_code=404, detail=f"Fund-flow data not found: {symbol}"
        )
    large_in = to_number(payload.get("r0_in"))
    large_out = to_number(payload.get("r0_out"))
    main_net = (
        large_in - large_out if large_in is not None and large_out is not None else None
    )
    return {
        "symbol": symbol,
        "name": clean_value(payload.get("name")),
        "count": 1,
        "items": [
            {
                "date": trade_date,
                "main_net_inflow": main_net,
                "total_net_inflow": to_number(payload.get("netamount")),
                "close": to_number(payload.get("trade")),
                "change_pct": (
                    to_number(payload.get("changeratio")) * 100
                    if to_number(payload.get("changeratio")) is not None
                    else None
                ),
                "currency_unit": "CNY",
            }
        ],
        "source": "sina",
        "data_status": "partial_data",
        "latest_market_date": trade_date,
        "queried_at": now_iso(),
        "note": "Sina Level-1 fund-flow estimate; fallback provides current-day summary only.",
    }


def get_fund_flow_data(symbol: str, limit: int) -> dict[str, Any]:
    def eastmoney_loader() -> dict[str, Any]:
        try:
            payload = get_eastmoney_fund_flow(symbol, limit)
        except Exception as exc:
            detail = exc.detail if isinstance(exc, HTTPException) else str(exc)
            record_preferred_route_health("fund_flow:eastmoney", False, str(detail))
            raise
        record_preferred_route_health("fund_flow:eastmoney", True)
        return payload

    payload, _, errors = prefer_primary_public_source(
        ("eastmoney", eastmoney_loader),
        ("sina", lambda: get_sina_fund_flow(symbol, limit)),
        5.5,
        "fund_flow:eastmoney",
    )
    payload["source_errors"] = errors
    return payload


def get_financial_data(symbol: str, limit: int) -> dict[str, Any]:
    symbol = normalize_symbol(symbol)
    security = security_metadata(symbol)
    if security["security_type"] in {"etf", "lof"}:
        raise HTTPException(
            status_code=400,
            detail="Financial statements are not applicable to exchange-listed funds.",
        )
    secucode = f"{symbol}.{security['eastmoney_suffix']}"
    query = urlencode(
        {
            "reportName": "RPT_F10_FINANCE_MAINFINADATA",
            "columns": "ALL",
            "filter": f'(SECUCODE="{secucode}")',
            "pageNumber": 1,
            "pageSize": limit,
        }
    )
    payload = read_public_json(
        f"https://datacenter.eastmoney.com/securities/api/data/v1/get?{query}",
        "https://data.eastmoney.com/",
    )
    result = payload.get("result") or {}
    rows = result.get("data") or []
    if not rows:
        raise HTTPException(
            status_code=404, detail=f"Financial data not found: {symbol}"
        )

    return {
        "symbol": symbol,
        "security_type": security["security_type"],
        "exchange": security["exchange"],
        "name": clean_value(rows[0].get("SECURITY_NAME_ABBR")),
        "count": len(rows),
        "items": [row_to_dict(row, FINANCIAL_RESPONSE_FIELDS) for row in rows],
        "source": "eastmoney",
        "latest_report_period": clean_value(rows[0].get("REPORT_DATE")),
        "queried_at": now_iso(),
        "note": "Financial figures follow the latest available public report, not real-time data.",
    }


def strip_html(value: Any) -> str | None:
    if value in (None, ""):
        return None
    return (
        unescape(re.sub(r"<[^>]+>", "", str(value)))
        .replace("\r", " ")
        .replace("\n", " ")
        .strip()
    )


ESTABLISHED_NEWS_SOURCE_MARKERS = (
    "新华社",
    "央视新闻",
    "中国证券报",
    "上海证券报",
    "证券时报",
    "财联社",
    "第一财经",
    "每日经济新闻",
    "澎湃新闻",
    "界面新闻",
    "中国基金报",
    "经济观察报",
    "21世纪经济报道",
)

OFFICIAL_NEWS_SOURCE_MARKERS = (
    "国务院",
    "中国证监会",
    "国家统计局",
    "上海证券交易所",
    "深圳证券交易所",
    "北京证券交易所",
)

EXCLUDED_CURRENT_NEWS_SOURCE_MARKERS = (
    "wikipedia",
    "维基百科",
    "百度百科",
    "互动百科",
    "arxiv",
)

ROUTINE_MARKET_TABLE_TITLE_MARKERS = (
    "股票行情快报",
    "资金流出榜",
    "资金流入榜",
    "主力动向",
    "特大单净流",
    "融资客青睐",
    "大宗交易超",
)


def get_eastmoney_news_items(keyword: str, limit: int) -> list[dict[str, Any]]:
    callback = "marketNewsCallback"
    parameters = {
        "uid": "",
        "keyword": keyword,
        "type": ["cmsArticleWebOld"],
        "client": "web",
        "clientType": "web",
        "clientVersion": "curr",
        "param": {
            "cmsArticleWebOld": {
                "searchScope": "default",
                "sort": "default",
                "pageIndex": 1,
                "pageSize": min(max(limit, 10), 30),
                "preTag": "<em>",
                "postTag": "</em>",
            }
        },
    }
    query = urlencode(
        {
            "cb": callback,
            "param": json.dumps(parameters, ensure_ascii=False, separators=(",", ":")),
            "_": "1",
        }
    )
    payload = read_public_jsonp(
        f"https://search-api-web.eastmoney.com/search/jsonp?{query}",
        f"https://so.eastmoney.com/news/s?{urlencode({'keyword': keyword})}",
    )
    result = payload.get("result") if isinstance(payload, dict) else None
    articles = result.get("cmsArticleWebOld") if isinstance(result, dict) else None
    if not isinstance(articles, list) or any(not isinstance(row, dict) for row in articles):
        raise HTTPException(status_code=502, detail="Invalid Eastmoney news result shape")
    return [
        {
            "published_at": format_market_time(article.get("date")),
            "title": strip_html(article.get("title")),
            "summary": strip_html(article.get("content")),
            "source": clean_value(article.get("mediaName")),
            "publisher_homepage": None,
            "url": clean_value(article.get("url")),
            "link_type": "eastmoney_reprint_or_hosted_copy",
            "retrieval_provider": "eastmoney_news_search",
            "matched_query": keyword,
            "event_date": None,
            "event_date_status": "not_verified_from_search_snippet",
        }
        for article in articles[:limit]
        if article.get("title") and article.get("url")
    ]


def get_google_news_items(keyword: str, limit: int) -> list[dict[str, Any]]:
    query = urlencode(
        {
            "q": keyword,
            "hl": "zh-CN",
            "gl": "CN",
            "ceid": "CN:zh-Hans",
        }
    )
    url = f"https://news.google.com/rss/search?{query}"
    request = Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0",
            "Accept": "application/rss+xml, application/xml, text/xml, */*",
        },
    )
    started_at = perf_counter()
    try:
        # The URL host is fixed and is not derived from user input.
        with urlopen(request, timeout=5, context=PUBLIC_TLS_CONTEXT) as response:  # nosec B310
            payload = response.read()
        unsafe_xml_declaration = (
            b"<!DOCTYPE" in payload.upper() or b"<!ENTITY" in payload.upper()
        )
        if len(payload) > 2_000_000 or unsafe_xml_declaration:
            raise ValueError("Google News RSS XML exceeded safety limits.")
        # DTD/entity declarations are rejected above before parsing the fixed-host RSS.
        root = ElementTree.fromstring(payload)  # nosec B314
        if root.tag != "rss" or root.find("channel") is None:
            raise ValueError("Unexpected Google News RSS document shape.")
        record_source_health(
            "google_news", True, int((perf_counter() - started_at) * 1000)
        )
    except (OSError, URLError, ValueError, ElementTree.ParseError) as exc:
        record_source_health(
            "google_news", False, int((perf_counter() - started_at) * 1000), str(exc)
        )
        raise HTTPException(
            status_code=502, detail=f"Google News RSS unavailable: {exc}"
        ) from exc

    items = []
    for item in root.findall(".//item")[:limit]:
        source_element = item.find("source")
        publisher = clean_value(
            source_element.text if source_element is not None else None
        )
        title = strip_html(item.findtext("title"))
        if title and publisher and title.endswith(f" - {publisher}"):
            title = title[: -(len(str(publisher)) + 3)].strip()
        published_at = clean_value(item.findtext("pubDate"))
        try:
            published_at = (
                parsedate_to_datetime(str(published_at))
                .astimezone(MARKET_TIMEZONE)
                .isoformat()
            )
        except (TypeError, ValueError, OverflowError):
            pass
        url_value = clean_value(item.findtext("link"))
        if not title or not url_value:
            continue
        items.append(
            {
                "published_at": published_at,
                "title": title,
                "summary": None,
                "source": publisher,
                "publisher_homepage": clean_value(
                    source_element.get("url") if source_element is not None else None
                ),
                "url": url_value,
                "link_type": "google_news_redirect_to_publisher",
                "retrieval_provider": "google_news_rss",
                "matched_query": keyword,
                "event_date": None,
                "event_date_status": "not_verified_from_rss_title",
            }
        )
    return items


def normalized_industry_news_term(value: Any) -> str | None:
    text = str(value or "").strip()
    text = re.sub(r"[ⅠⅡⅢⅣIV]+$", "", text).strip()
    return text or None


def news_source_tier(item: dict[str, Any]) -> str:
    source_text = " ".join(
        str(value or "")
        for value in (item.get("source"), item.get("publisher_homepage"))
    ).lower()
    if any(marker.lower() in source_text for marker in OFFICIAL_NEWS_SOURCE_MARKERS):
        return "official_or_regulatory"
    if any(marker.lower() in source_text for marker in ESTABLISHED_NEWS_SOURCE_MARKERS):
        return "established_financial_media"
    return "general_news_source"


def news_relevance(
    item: dict[str, Any],
    symbol: str,
    company_name: str | None,
    industry: str | None,
    include_industry_context: bool,
) -> tuple[str | None, int, list[str]]:
    title = str(item.get("title") or "")
    summary = str(item.get("summary") or "")
    title_lower = title.lower()
    combined_lower = f"{title} {summary}".lower()
    source_text = (
        f"{item.get('source') or ''} {item.get('publisher_homepage') or ''}".lower()
    )
    if any(
        marker.lower() in source_text for marker in EXCLUDED_CURRENT_NEWS_SOURCE_MARKERS
    ):
        return None, 0, ["excluded_reference_or_academic_source"]
    if any(marker in title for marker in ROUTINE_MARKET_TABLE_TITLE_MARKERS):
        return None, 0, ["excluded_routine_market_snapshot_or_table"]

    reasons = []
    score = 0
    name_lower = str(company_name or "").lower()
    if name_lower and re.search(
        rf"(?:\d+(?:\.\d+)?\s*个|相当于|堪比|市值.{{0,8}}(?:超|超过|追平)).{{0,8}}{re.escape(name_lower)}",
        title_lower,
    ):
        return None, 0, ["excluded_company_used_only_as_comparison"]
    name_position = title_lower.find(name_lower) if name_lower else -1
    late_roundup_mention = ("etf" in title_lower and name_position > 20) or (
        len(title_lower) > 50 and name_position > 30
    )
    if late_roundup_mention:
        return None, 0, ["excluded_company_mentioned_late_in_roundup_title"]
    if name_lower and name_lower in title_lower:
        score += 10
        reasons.append("company_name_in_title")
    elif name_lower and name_lower in combined_lower:
        score += 6
        reasons.append("company_name_in_summary")
    if symbol in title:
        score += 8
        reasons.append("stock_code_in_title")
    elif symbol in summary:
        score += 2
        reasons.append("stock_code_in_summary")

    if (name_lower and name_lower in combined_lower) or symbol in title:
        return "company", score, reasons

    industry_lower = str(industry or "").lower()
    if include_industry_context and industry_lower and industry_lower in combined_lower:
        reasons.append("industry_term_present")
        return "industry_context", max(score, 3), reasons
    return None, score, reasons


def normalized_news_title(value: Any) -> str:
    return re.sub(r"[^0-9a-z\u4e00-\u9fff]+", "", str(value or "").lower())


def news_datetime(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=MARKET_TIMEZONE)
        return parsed.astimezone(timezone.utc)
    except (ValueError, OverflowError, TypeError):
        return None


def get_news_data(
    symbol: str,
    limit: int,
    days: int = 30,
    include_industry_context: bool = False,
) -> dict[str, Any]:
    symbol = normalize_symbol(symbol)
    security = security_metadata(symbol)
    source_errors = []
    try:
        reference = get_resilient_security_reference_data(symbol)
    except Exception as exc:
        source_errors.append(f"security_reference: {exc.detail if isinstance(exc, HTTPException) else type(exc).__name__}")
        reference = {}
    company_name = clean_value(reference.get("name"))
    industry = normalized_industry_news_term(reference.get("industry"))
    if not company_name:
        try:
            quote, quote_source, quote_errors = get_fastest_public_quote(symbol)
            company_name = clean_value(quote.get("name"))
            source_errors.extend(quote_errors)
            reference["source"] = quote_source
        except Exception as exc:
            source_errors.append(f"company_name_fallback: {exc.detail if isinstance(exc, HTTPException) else type(exc).__name__}")

    jobs: list[tuple[str, Any]] = [(symbol, get_eastmoney_news_items)]
    if company_name:
        jobs.extend(
            [
                (str(company_name), get_eastmoney_news_items),
                (f'"{company_name}" 股票', get_google_news_items),
            ]
        )
    if include_industry_context and industry:
        jobs.append((f'"{industry}" 行业', get_google_news_items))

    candidates: list[dict[str, Any]] = []
    provider_status: dict[str, dict[str, Any]] = {}
    per_query_limit = min(max(limit * 3, 12), 30)
    futures = {
        NEWS_SOURCE_EXECUTOR.submit(loader, keyword, per_query_limit): f"{loader.__name__}:{keyword}"
        for keyword, loader in jobs
    }
    done, pending = wait(futures, timeout=NEWS_SOURCE_BUDGET_SECONDS)
    for future in done:
        status_key = futures[future]
        try:
            rows = future.result()
            if not isinstance(rows, list):
                raise HTTPException(502, "News provider result is not a list")
            valid = [dict(row) for row in rows if isinstance(row, dict)
                     and isinstance(row.get("title"), str) and row["title"].strip()
                     and isinstance(row.get("url"), str) and row["url"].strip()]
            invalid_count = len(rows) - len(valid)
            candidates.extend(valid)
            provider_status[status_key] = {"status": "partial_data" if invalid_count else "available", "count": len(valid), "invalid_row_count": invalid_count}
            if invalid_count:
                source_errors.append({"source": status_key, "error_type": "source_contract_error", "message": f"Rejected {invalid_count} malformed news rows"})
        except Exception as exc:
            provider_status[status_key] = {"status": "unavailable", "count": 0}
            message = str(exc.detail if isinstance(exc, HTTPException) else type(exc).__name__)
            contract_error = not isinstance(exc, HTTPException) or "result shape" in message or "not a list" in message
            source_errors.append({"source": status_key, "error_type": "source_contract_error" if contract_error else classify_error_type(message, exc.status_code), "message": message})
    for future in pending:
        provider_status[futures[future]] = {"status": "unavailable", "count": 0, "error_type": "timeout"}
        source_errors.append(f"{futures[future]}: news source exceeded {NEWS_SOURCE_BUDGET_SECONDS:g} second budget")
        future.add_done_callback(consume_background_future)
        future.cancel()

    evaluated_at = datetime.now(timezone.utc)
    cutoff = evaluated_at - timedelta(days=days)
    time_rejections = {"missing_or_invalid": 0, "future": 0, "outside_window": 0}
    relevant = []
    excluded_count = 0
    for item in candidates:
        published = news_datetime(item.get("published_at"))
        if published is None or published > evaluated_at or published < cutoff:
            reason = "missing_or_invalid" if published is None else "future" if published > evaluated_at else "outside_window"
            time_rejections[reason] += 1
            excluded_count += 1
            continue
        scope, score, reasons = news_relevance(
            item,
            symbol,
            str(company_name or "") or None,
            industry,
            include_industry_context,
        )
        if scope is None:
            excluded_count += 1
            continue
        item["relevance_scope"] = scope
        item["relevance_score"] = score
        item["relevance_reasons"] = reasons
        item["source_tier"] = news_source_tier(item)
        item["publication_time_status"] = "verified_within_requested_window"
        relevant.append(item)

    tier_rank = {
        "official_or_regulatory": 3,
        "established_financial_media": 2,
        "general_news_source": 1,
    }
    relevant.sort(
        key=lambda item: (
            item.get("relevance_score", 0),
            tier_rank.get(str(item.get("source_tier")), 0),
            (
                news_datetime(item.get("published_at"))
                or datetime.min.replace(tzinfo=timezone.utc)
            ).timestamp(),
        ),
        reverse=True,
    )

    deduplicated = []
    title_keys: list[str] = []
    duplicate_count = 0
    for item in relevant:
        title_key = normalized_news_title(item.get("title"))
        if not title_key:
            excluded_count += 1
            continue
        if any(
            SequenceMatcher(None, title_key, existing).ratio() >= 0.86
            for existing in title_keys
        ):
            duplicate_count += 1
            continue
        title_keys.append(title_key)
        deduplicated.append(item)

    if include_industry_context:
        company_items = [
            item for item in deduplicated if item["relevance_scope"] == "company"
        ]
        industry_items = [
            item
            for item in deduplicated
            if item["relevance_scope"] == "industry_context"
        ]
        industry_slots = min(len(industry_items), max(1, min(2, limit // 4)))
        selected_items = [
            *company_items[: max(0, limit - industry_slots)],
            *industry_items[:industry_slots],
        ]
    else:
        selected_items = deduplicated[:limit]

    providers = sorted(
        {
            str(item.get("retrieval_provider"))
            for item in selected_items
            if item.get("retrieval_provider")
        }
    )
    unverified_time_count = time_rejections["missing_or_invalid"] + time_rejections["future"]
    all_failed = bool(provider_status) and all(status["status"] == "unavailable" for status in provider_status.values())
    missing_fields = []
    if unverified_time_count:
        missing_fields.append("news_publication_time_unverified")
    if not company_name:
        missing_fields.append("company_name_search_coverage")
    return {
        "symbol": symbol,
        "name": company_name,
        "industry": industry,
        "security_type": security["security_type"],
        "exchange": security["exchange"],
        "period_days": days,
        "include_industry_context": include_industry_context,
        "count": len(selected_items),
        "items": selected_items,
        "candidate_count": len(candidates),
        "excluded_count": excluded_count,
        "duplicate_count": duplicate_count,
        "provider_status": provider_status,
        "data_status": "unavailable" if all_failed else "partial_data" if source_errors or missing_fields else "full_data" if selected_items else "no_data",
        "missing_fields": missing_fields,
        "publication_time_quality": {"evaluated_at": evaluated_at.isoformat(), "window_start": cutoff.isoformat(), "rejected_counts": time_rejections, "unverified_items_excluded": unverified_time_count},
        "source": providers,
        "source_errors": source_errors,
        "queried_at": now_iso(),
        "selection_policy": (
            "Company results require the company name in title/summary or the stock code in the title. "
            "Industry-only results are returned separately only when include_industry_context is true. "
            "Near-duplicate titles and encyclopedia/academic-reference sources are excluded mechanically."
        ),
        "time_scope": (
            "published_at is the article publication time. event_date remains null unless it can be "
            "verified separately; publication time must not be treated as event time. Missing, invalid, future, and outside-window publication times are excluded, never assigned the query time."
        ),
        "note": "Evidence retrieval only. Source tier and relevance fields are mechanical metadata, not truth, importance, sentiment, or trading judgements.",
    }


ANNOUNCEMENT_EVENT_KEYWORDS = {
    "financial_results": ("年报", "半年报", "季报", "业绩预告", "业绩快报"),
    "dividend": ("分红", "派息", "权益分派", "利润分配"),
    "buyback": ("回购",),
    "shareholder_change": ("增持", "减持", "持股变动", "股东变更"),
    "unlock": ("解禁", "限售股上市流通"),
    "suspension_resume": ("停牌", "复牌"),
    "risk_warning": ("风险警示", "退市风险", "可能被终止上市"),
    "regulatory": ("问询函", "监管函", "处罚", "立案"),
    "major_transaction": ("重大资产重组", "收购", "出售资产", "重大合同"),
    "financing": ("定向增发", "非公开发行", "可转换公司债", "配股"),
    "governance": ("董事会", "监事会", "股东会", "高管变动"),
}


def announcement_event_tags(title: Any) -> list[str]:
    text = str(title or "")
    return [
        event_type
        for event_type, keywords in ANNOUNCEMENT_EVENT_KEYWORDS.items()
        if any(keyword in text for keyword in keywords)
    ] or ["other"]


def validate_announcement_payload(payload: Any) -> dict[str, Any]:
    if not isinstance(payload, dict) or payload.get("success") is False:
        raise HTTPException(status_code=502, detail="Invalid official announcement payload")
    if payload.get("error") or payload.get("errorCode") not in (None, 0, "0"):
        raise HTTPException(status_code=502, detail="Official announcement source returned an error")
    if "code" in payload and payload["code"] not in (0, "0", 200, "200"):
        raise HTTPException(status_code=502, detail="Official announcement business status failed")
    return payload


def official_announcement_url(path: Any, host: str) -> str:
    if not isinstance(path, str) or not path.strip():
        raise HTTPException(status_code=502, detail="Official announcement document URL is missing")
    path = path.strip()
    if path.startswith(f"https://{host}/"):
        return path
    if ":" in path or path.startswith("//") or "\\" in path or ".." in path.split("/"):
        raise HTTPException(status_code=502, detail="Unexpected official announcement document host/path")
    return f"https://{host}/{path.lstrip('/')}"


def validate_announcement_identity_date(
    code: Any, title: Any, published: Any, symbol: str, start_date: str, end_date: str
) -> None:
    if str(code or "").strip() != symbol or not isinstance(title, str) or not title.strip():
        raise HTTPException(status_code=502, detail="Official announcement identity/title mismatch")
    parsed = news_datetime(published)
    if parsed is None or not start_date <= parsed.astimezone(MARKET_TIMEZONE).date().isoformat() <= end_date:
        raise HTTPException(status_code=502, detail="Official announcement publication date is invalid/outside requested range")


def validate_announcement_page_count(total: Any, returned: int, limit: int) -> None:
    if total is None:
        return  # Legacy exchange payloads may omit the optional count field.
    if isinstance(total, bool) or not isinstance(total, int) or total < 0 or returned != min(total, limit):
        raise HTTPException(status_code=502, detail="Official announcement count/list inconsistency")


def get_sse_announcements(
    symbol: str, start_date: str, end_date: str, limit: int
) -> list[dict[str, Any]]:
    query = urlencode(
        {
            "isPagination": "true",
            "pageHelp.pageSize": limit,
            "pageHelp.pageNo": 1,
            "pageHelp.beginPage": 1,
            "pageHelp.cacheSize": 1,
            "pageHelp.endPage": 1,
            "START_DATE": start_date,
            "END_DATE": end_date,
            "SECURITY_CODE": symbol,
            "TITLE": "",
            "BULLETIN_TYPE": "",
            "stockType": "",
        }
    )
    payload = read_public_json(
        f"https://query.sse.com.cn/security/stock/queryCompanyBulletinNew.do?{query}",
        "https://www.sse.com.cn/disclosure/listedinfo/announcement/",
        timeout=3,
        attempts=1,
    )
    payload = validate_announcement_payload(payload)
    groups = payload.get("result")
    page_help = payload.get("pageHelp") if isinstance(payload.get("pageHelp"), dict) else {}
    if groups is None:
        groups = page_help.get("data")
    if groups == [] and page_help.get("data"):
        raise HTTPException(status_code=502, detail="Official SSE result/pageHelp contradiction")
    if not isinstance(groups, list):
        raise HTTPException(status_code=502, detail="Official SSE announcement list is missing/invalid")
    validate_announcement_page_count(page_help.get("total"), len(groups), limit)
    items: list[dict[str, Any]] = []
    for group in groups:
        rows = group if isinstance(group, list) else [group]
        if not rows or any(not isinstance(row, dict) for row in rows):
            raise HTTPException(status_code=502, detail="Invalid official SSE announcement row")
        main_rows = [row for row in rows if row.get("ORG_FILE_TYPE") in (0, "0", None)]
        for row in (main_rows or rows)[:1]:
            title = clean_value(row.get("TITLE"))
            path = clean_value(row.get("URL"))
            validate_announcement_identity_date(row.get("SECURITY_CODE"), title, row.get("SSEDATE"), symbol, start_date, end_date)
            items.append(
                {
                    "announcement_id": clean_value(row.get("ORG_BULLETIN_ID")),
                    "symbol": symbol,
                    "name": clean_value(row.get("SECURITY_NAME")),
                    "published_at": clean_value(row.get("SSEDATE")),
                    "title": title,
                    "category": clean_value(row.get("BULLETIN_TYPE_DESC")),
                    "event_tags": announcement_event_tags(title),
                    "event_date": clean_value(row.get("SSEDATE")),
                    "event_date_type": "announcement_publication_date",
                    "url": official_announcement_url(path, "static.sse.com.cn"),
                    "official_source": "Shanghai Stock Exchange",
                }
            )
    return items[:limit]


def get_szse_announcements(
    symbol: str, start_date: str, end_date: str, limit: int
) -> list[dict[str, Any]]:
    payload = read_public_json_post(
        "https://www.szse.cn/api/disc/announcement/annList",
        "https://www.szse.cn/disclosure/listed/notice/index.html",
        {
            "seDate": [start_date, end_date],
            "stock": [symbol],
            "channelCode": ["listedNotice_disc"],
            "pageSize": limit,
            "pageNum": 1,
        },
        timeout=3,
    )
    payload = validate_announcement_payload(payload)
    rows = payload.get("data")
    if not isinstance(rows, list):
        raise HTTPException(status_code=502, detail="Official SZSE announcement list is missing/invalid")
    validate_announcement_page_count(payload.get("announceCount"), len(rows), limit)
    items = []
    for row in rows[:limit]:
        if not isinstance(row, dict):
            raise HTTPException(status_code=502, detail="Invalid official SZSE announcement row")
        title = clean_value(row.get("title"))
        path = clean_value(row.get("attachPath"))
        codes = row.get("secCode") or []
        names = row.get("secName") or []
        published_at = clean_value(row.get("publishTime"))
        if not isinstance(codes, list) or symbol not in codes or not isinstance(names, list):
            raise HTTPException(status_code=502, detail="Official SZSE announcement security mismatch")
        validate_announcement_identity_date(symbol, title, published_at, symbol, start_date, end_date)
        name_index = codes.index(symbol)
        items.append(
            {
                "announcement_id": clean_value(row.get("annId") or row.get("id")),
                "symbol": symbol,
                "name": clean_value(names[name_index]) if name_index < len(names) else None,
                "published_at": published_at,
                "title": title,
                "category": None,
                "event_tags": announcement_event_tags(title),
                "event_date": published_at.split(" ", 1)[0] if published_at else None,
                "event_date_type": "announcement_publication_date",
                "url": official_announcement_url(path, "disc.static.szse.cn"),
                "official_source": "Shenzhen Stock Exchange",
            }
        )
    return items


def read_cninfo_announcement_query(payload: dict[str, Any]) -> Any:
    """One bounded public form query to SZSE's official disclosure platform."""
    url = "https://www.cninfo.com.cn/new/hisAnnouncement/query"
    request = Request(url, data=urlencode(payload).encode("utf-8"), headers={
        "User-Agent": "Mozilla/5.0", "Referer": "https://www.cninfo.com.cn/",
        "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
    }, method="POST")
    started = perf_counter()
    try:
        with urlopen(request, timeout=3, context=PUBLIC_TLS_CONTEXT) as response:  # nosec B310
            result = json.loads(response.read().decode("utf-8"))
        record_source_health("www.cninfo.com.cn", True, int((perf_counter() - started) * 1000))
        return result
    except (OSError, URLError, ValueError) as exc:
        record_source_health("www.cninfo.com.cn", False, int((perf_counter() - started) * 1000), str(exc))
        raise HTTPException(status_code=502, detail=f"Official CNINFO disclosure query failed: {exc}") from exc


def get_cninfo_announcements(symbol: str, start_date: str, end_date: str, limit: int) -> list[dict[str, Any]]:
    # This public issuer map contains Shanghai and Shenzhen A shares. Never use a
    # loose keyword search: issuer code plus orgId constrain the filing query.
    def load_issuers() -> dict[str, str]:
        payload = read_public_json("https://www.cninfo.com.cn/new/data/szse_stock.json", "https://www.cninfo.com.cn/", timeout=2, attempts=1)
        rows = payload.get("stockList") if isinstance(payload, dict) else None
        if not isinstance(rows, list) or not rows:
            raise HTTPException(status_code=502, detail="Official CNINFO issuer map unavailable")
        result = {}
        for row in rows:
            if not isinstance(row, dict):
                continue
            code, org_id = row.get("code"), row.get("orgId")
            if isinstance(code, str) and re.fullmatch(r"\d{6}", code) and isinstance(org_id, str) and re.fullmatch(r"[A-Za-z0-9]+", org_id):
                if code in result and result[code] != org_id:
                    raise HTTPException(status_code=502, detail="Conflicting official CNINFO issuer identities")
                result[code] = org_id
        if not result:
            raise HTTPException(status_code=502, detail="Official CNINFO issuer map invalid")
        return result

    issuers, _ = get_cached_tool_data(
        cache_key("cninfo_issuer_map", {}), 21600, load_issuers,
        inflight_wait_timeout_seconds=2,
    )
    org_id = issuers.get(symbol)
    if not org_id:
        raise HTTPException(status_code=502, detail="Requested security missing from official CNINFO issuer map")
    payload = validate_announcement_payload(read_cninfo_announcement_query({
        "pageNum": 1, "pageSize": limit, "column": "szse", "tabName": "fulltext",
        "stock": f"{symbol},{org_id}", "seDate": f"{start_date}~{end_date}",
        "sortName": "time", "sortType": "desc", "isHLtitle": "false",
    }))
    total = payload.get("totalAnnouncement")
    rows = payload.get("announcements")
    if isinstance(total, bool) or not isinstance(total, int) or total < 0:
        raise HTTPException(status_code=502, detail="Official CNINFO result count invalid")
    if total == 0 and rows in (None, []):
        return []
    if not isinstance(rows, list) or not rows or total < len(rows):
        raise HTTPException(status_code=502, detail="Official CNINFO announcement list incomplete/invalid")
    validate_announcement_page_count(total, len(rows), limit)
    items = []
    for row in rows[:limit]:
        if not isinstance(row, dict) or row.get("orgId") != org_id:
            raise HTTPException(status_code=502, detail="Official CNINFO issuer mismatch")
        timestamp = row.get("announcementTime")
        if isinstance(timestamp, bool) or not isinstance(timestamp, (int, float)) or not isfinite(timestamp):
            raise HTTPException(status_code=502, detail="Official CNINFO publication timestamp invalid")
        try:
            published = datetime.fromtimestamp(timestamp / 1000, MARKET_TIMEZONE).isoformat()
        except (ValueError, OverflowError, OSError) as exc:
            raise HTTPException(status_code=502, detail="Official CNINFO publication timestamp invalid") from exc
        title = row.get("announcementTitle")
        validate_announcement_identity_date(row.get("secCode"), title, published, symbol, start_date, end_date)
        items.append({
            "announcement_id": clean_value(row.get("announcementId")), "symbol": symbol,
            "name": clean_value(row.get("secName")), "published_at": published,
            "title": title, "category": clean_value(row.get("announcementTypeName")),
            "event_tags": announcement_event_tags(title), "event_date": published[:10],
            "event_date_type": "announcement_publication_date",
            "url": official_announcement_url(row.get("adjunctUrl"), "static.cninfo.com.cn"),
            "official_source": "CNINFO (Shenzhen Stock Exchange official disclosure platform)",
        })
    return items


def get_announcement_data(symbol: str, days: int, limit: int) -> dict[str, Any]:
    symbol = normalize_symbol(symbol)
    security = security_metadata(symbol)
    if security["security_type"] in {"etf", "lof"}:
        raise HTTPException(
            status_code=400,
            detail="Company announcements are only available for ordinary listed shares.",
        )
    end = datetime.now(MARKET_TIMEZONE).date()
    start = end - timedelta(days=days)
    if security["exchange"] == "BSE":
        return {
            "symbol": symbol,
            "exchange": "BSE",
            "period": {"start": start.isoformat(), "end": end.isoformat()},
            "count": 0,
            "items": [],
            "data_status": "unavailable",
            "source": [],
            "source_errors": [
                {
                    "source": "Beijing Stock Exchange",
                    "error_type": "official_source_blocked",
                    "message": "The BSE public announcement page currently returns HTTP 403 to the service environment.",
                }
            ],
            "queried_at": now_iso(),
            "note": "No third-party announcement source is substituted for the blocked official BSE route.",
        }
    loader = (
        get_sse_announcements
        if security["exchange"] == "SSE"
        else get_szse_announcements
    )
    errors = []
    source = f"official_{security['exchange'].lower()}_announcements"
    started = perf_counter()
    recovery = "primary_source"
    try:
        items = loader(symbol, start.isoformat(), end.isoformat(), limit)
    except Exception as exc:
        errors.append({"source": source, "error_type": "official_source_failed", "message": str(exc.detail if isinstance(exc, HTTPException) else type(exc).__name__)})
        try:
            items = get_cninfo_announcements(symbol, start.isoformat(), end.isoformat(), limit)
            source = "official_cninfo_announcements"
            recovery = "official_fallback_used"
        except Exception as fallback_exc:
            detail = fallback_exc.detail if isinstance(fallback_exc, HTTPException) else type(fallback_exc).__name__
            errors.append({"source": "official_cninfo_announcements", "error_type": "official_source_failed", "message": str(detail)})
            unavailable = f"Official announcement routes unavailable: {errors[0]['message']}; CNINFO: {detail}"
            # Reserve 3s for one primary retry plus margin inside the 12s packet.
            # Never retry a denied request, issuer mismatch or malformed response.
            cause = exc.__cause__ or exc
            transient = isinstance(cause, OSError) and not isinstance(cause, HTTPError) and is_transient_public_read_error(cause)
            if not transient or perf_counter() - started >= 8:
                raise HTTPException(status_code=502, detail=unavailable) from fallback_exc
            try:
                items = loader(symbol, start.isoformat(), end.isoformat(), limit)
            except Exception as retry_exc:
                raise HTTPException(status_code=502, detail=f"{unavailable}; bounded retry failed") from retry_exc
            recovery = "primary_retry_used"
    return {
        "symbol": symbol,
        "exchange": security["exchange"],
        "period": {"start": start.isoformat(), "end": end.isoformat()},
        "count": len(items),
        "items": items,
        "data_status": "partial_data" if errors else "full_data" if items else "no_data",
        "source": [source],
        "source_errors": errors,
        "recovery_status": recovery,
        "queried_at": now_iso(),
        "note": "Event tags are mechanical title matches. Event dates are publication dates unless explicitly stated otherwise. CNINFO is SZSE's official disclosure platform; fallback provenance is explicit and failed primary coverage remains partial.",
    }


def event_timeline_date(value: Any) -> str | None:
    text = str(value or "").strip()
    if not text:
        return None
    parsed = news_datetime(text)
    if parsed is not None:
        return parsed.astimezone(MARKET_TIMEZONE).date().isoformat()
    match = re.search(r"\d{4}[-/]\d{1,2}[-/]\d{1,2}", text)
    if not match:
        return None
    try:
        return (
            datetime.strptime(match.group(0).replace("/", "-"), "%Y-%m-%d")
            .date()
            .isoformat()
        )
    except ValueError:
        return None


def event_timeline_title_key(value: Any) -> str:
    text = normalized_news_title(value)
    for marker in ("关于", "公告", "公司", "股份有限公司", "有限责任公司"):
        text = text.replace(marker, "")
    return text


def event_titles_match(left: str, right: str) -> bool:
    if not left or not right:
        return False
    shorter, longer = sorted((left, right), key=len)
    if len(shorter) >= 8 and shorter in longer:
        return True
    return SequenceMatcher(None, left, right).ratio() >= 0.72


def event_price_feedback(
    disclosure_date: str | None,
    bars: list[dict[str, Any]],
) -> dict[str, Any]:
    result = {
        "anchor_trade_date": None,
        "anchor_close": None,
        "return_after_1_session_pct": None,
        "return_after_3_sessions_pct": None,
        "return_after_5_sessions_pct": None,
        "status": "unavailable",
    }
    if not disclosure_date or not bars:
        return result
    dated = [
        bar
        for bar in bars
        if clean_value(bar.get("date")) and to_number(bar.get("close")) is not None
    ]
    anchor_index = next(
        (
            index
            for index, bar in enumerate(dated)
            if str(bar.get("date")) >= disclosure_date
        ),
        None,
    )
    if anchor_index is None:
        result["status"] = "pending_no_trading_session_yet"
        return result
    anchor = dated[anchor_index]
    anchor_close = to_number(anchor.get("close"))
    result["anchor_trade_date"] = clean_value(anchor.get("date"))
    result["anchor_close"] = anchor_close
    available = 0
    for sessions in (1, 3, 5):
        target_index = anchor_index + sessions
        if target_index >= len(dated) or anchor_close in (None, 0):
            continue
        target_close = to_number(dated[target_index].get("close"))
        if target_close is None:
            continue
        result[f"return_after_{sessions}_session{'s' if sessions > 1 else ''}_pct"] = (
            round((target_close / anchor_close - 1) * 100, 4)
        )
        available += 1
    result["status"] = "available" if available == 3 else "partial_or_pending"
    return result


def capital_activity_timeline_records(payload: dict[str, Any]) -> list[dict[str, Any]]:
    components = payload.get("components") or {}
    records: list[dict[str, Any]] = []
    dragon = components.get("dragon_tiger") or {}
    latest_seat_date = dragon.get("latest_seat_trade_date")
    for item in dragon.get("items") or []:
        records.append(
            {
                "activity_type": "dragon_tiger_disclosure",
                "activity_date": item.get("trade_date"),
                "scope": "abnormal_trading_day_only",
                "facts": {
                    "reason": item.get("reason"),
                    "total_buy_amount_cny": item.get("total_buy_amount_cny"),
                    "total_sell_amount_cny": item.get("total_sell_amount_cny"),
                    "total_net_amount_cny": item.get("total_net_amount_cny"),
                    "institution_seats": dragon.get("latest_institution_seats")
                    if item.get("trade_date") == latest_seat_date
                    else None,
                },
            }
        )
    for item in (components.get("block_trades") or {}).get(
        "institution_related_items"
    ) or []:
        records.append(
            {
                "activity_type": "institution_labelled_block_trade",
                "activity_date": item.get("trade_date"),
                "scope": "disclosed_counterparty_seat_not_ultimate_owner",
                "facts": item,
            }
        )
    for item in (components.get("institutional_research") or {}).get("items") or []:
        records.append(
            {
                "activity_type": "institutional_research_visit",
                "activity_date": item.get("research_start_date")
                or item.get("notice_date"),
                "scope": "contact_activity_not_purchase_evidence",
                "facts": item,
            }
        )
    margin_items = (components.get("margin") or {}).get("items") or []
    if margin_items:
        records.append(
            {
                "activity_type": "margin_balance_observation",
                "activity_date": margin_items[0].get("trade_date"),
                "scope": "mixed_investor_categories_not_institution_exclusive",
                "facts": margin_items[0],
            }
        )
    for item in ((components.get("shareholder_count") or {}).get("items") or [])[:2]:
        records.append(
            {
                "activity_type": "shareholder_count_disclosure",
                "activity_date": item.get("period_end"),
                "scope": "aggregate_holder_count_not_institution_position",
                "facts": item,
            }
        )
    records = [item for item in records if item.get("activity_date")]
    records.sort(key=lambda item: str(item.get("activity_date")), reverse=True)
    return records[:40]


def nearby_capital_activity(
    event_date: str | None, records: list[dict[str, Any]], window_days: int = 3
) -> list[dict[str, Any]]:
    if not event_date:
        return []
    try:
        anchor = datetime.fromisoformat(event_date).date()
    except ValueError:
        return []
    nearby = []
    for record in records:
        try:
            activity_date = datetime.fromisoformat(
                str(record.get("activity_date"))
            ).date()
        except ValueError:
            continue
        distance = (activity_date - anchor).days
        if abs(distance) <= window_days:
            nearby.append(
                {
                    **record,
                    "calendar_days_from_event": distance,
                    "relationship_status": "temporal_proximity_only_not_causation",
                }
            )
    return nearby[:10]


def get_event_timeline_data(symbol: str, days: int, limit: int) -> dict[str, Any]:
    symbol = normalize_symbol(symbol)
    # Use one stable fetch size so different timeline display limits can share
    # the same official-source cache entry.
    announcement_limit = 25
    news_limit = min(limit * 3, 10)
    kline_limit = min(max(days + 20, 40), 160)
    loaders = {
        "official_announcements": lambda: get_cached_component_with_stale(
            cache_key(
                "get_a_share_announcements",
                {"symbol": symbol, "days": days, "limit": announcement_limit},
            ),
            300,
            3600,
            lambda: get_announcement_data(symbol, days, announcement_limit),
        ),
        "news": lambda: get_cached_component_with_stale(
            cache_key(
                "get_a_share_news",
                {
                    "symbol": symbol,
                    "limit": news_limit,
                    "days": days,
                    "include_industry_context": False,
                },
            ),
            300,
            3600,
            lambda: get_news_data(symbol, news_limit, days, False),
        ),
        "daily_kline": lambda: get_cached_component_with_stale(
            cache_key(
                "event_timeline_daily_kline",
                {"symbol": symbol, "limit": kline_limit},
            ),
            300,
            86400,
            lambda: get_kline_data(symbol, "daily", kline_limit),
        ),
        "capital_activity": lambda: get_cached_component_with_stale(
            cache_key(
                "get_a_share_capital_activity",
                {
                    "symbol": symbol,
                    "lookback_days": min(max(days, 30), 365),
                    "limit": 20,
                    "detail_level": "raw",
                },
            ),
            300,
            86400,
            lambda: get_a_share_capital_activity_data(
                symbol, min(max(days, 30), 365), 20, "raw"
            ),
        ),
    }
    results, component_status, source_errors = collect_components(
        loaders, 10, COMPOSITE_TOOL_EXECUTOR
    )
    if not results.get("official_announcements") and not results.get("news"):
        raise HTTPException(
            status_code=502,
            detail="Both official announcements and news timeline sources failed.",
        )

    candidates: list[dict[str, Any]] = []
    for item in (results.get("official_announcements") or {}).get("items", []):
        candidates.append(
            {
                "record_type": "official_announcement",
                "title": clean_value(item.get("title")),
                "published_at": clean_value(item.get("published_at")),
                "event_date": event_timeline_date(
                    item.get("event_date") or item.get("published_at")
                ),
                "event_date_type": item.get("event_date_type")
                or "announcement_publication_date",
                "source": clean_value(item.get("official_source"))
                or "official_exchange_announcement",
                "source_independence": "official_primary_source",
                "event_tags": item.get("event_tags") or ["other"],
                "url": clean_value(item.get("url")),
            }
        )
    for item in (results.get("news") or {}).get("items", []):
        link_type = str(item.get("link_type") or "")
        candidates.append(
            {
                "record_type": "media_report",
                "title": clean_value(item.get("title")),
                "published_at": clean_value(item.get("published_at")),
                "event_date": event_timeline_date(
                    item.get("event_date") or item.get("published_at")
                ),
                "event_date_type": (
                    item.get("event_date_status")
                    or "media_publication_date_not_verified_event_time"
                ),
                "source": clean_value(item.get("source")) or "publisher_not_disclosed",
                "source_independence": (
                    "publisher_attributed_via_news_index"
                    if "redirect_to_publisher" in link_type
                    else "hosted_or_reprint_independence_unclear"
                ),
                "event_tags": announcement_event_tags(item.get("title")),
                "url": clean_value(item.get("url")),
            }
        )

    candidates.sort(
        key=lambda item: (
            str(item.get("event_date") or ""),
            str(item.get("published_at") or ""),
        )
    )
    clusters: list[dict[str, Any]] = []
    for item in candidates:
        key = event_timeline_title_key(item.get("title"))
        cluster = next(
            (
                candidate
                for candidate in clusters
                if event_titles_match(key, candidate["title_key"])
            ),
            None,
        )
        if cluster is None:
            clusters.append({"title_key": key, "records": [item]})
        else:
            cluster["records"].append(item)

    bars = (results.get("daily_kline") or {}).get("items", [])
    events = []
    for cluster in clusters:
        records = sorted(
            cluster["records"],
            key=lambda item: (
                0 if item["record_type"] == "official_announcement" else 1,
                str(item.get("published_at") or ""),
            ),
        )
        primary = records[0]
        dates = [str(item["event_date"]) for item in records if item.get("event_date")]
        source_names = sorted(
            {str(item.get("source")) for item in records if item.get("source")}
        )
        events.append(
            {
                "event_title": primary.get("title"),
                "event_date": min(dates) if dates else None,
                "event_date_status": (
                    "official_disclosure_date_available"
                    if any(
                        item["record_type"] == "official_announcement"
                        for item in records
                    )
                    else "media_publication_date_only"
                ),
                "event_tags": sorted(
                    {tag for item in records for tag in item.get("event_tags", [])}
                ),
                "record_count": len(records),
                "source_count": len(source_names),
                "has_official_primary_source": any(
                    item["record_type"] == "official_announcement" for item in records
                ),
                "independence_status": (
                    "official_primary_plus_multiple_publishers"
                    if any(
                        item["record_type"] == "official_announcement"
                        for item in records
                    )
                    and len(source_names) > 1
                    else "official_primary_only"
                    if any(
                        item["record_type"] == "official_announcement"
                        for item in records
                    )
                    else "multiple_attributed_publishers"
                    if len(source_names) > 1
                    else records[0]["source_independence"]
                ),
                "sources": source_names,
                "records": records,
                "price_feedback": event_price_feedback(
                    min(dates) if dates else None, bars
                ),
            }
        )
    capital_records = capital_activity_timeline_records(
        results.get("capital_activity") or {}
    )
    for event in events:
        event["nearby_disclosed_capital_activity"] = nearby_capital_activity(
            event.get("event_date"), capital_records
        )
        event["nearby_activity_count"] = len(event["nearby_disclosed_capital_activity"])
    events.sort(key=lambda item: str(item.get("event_date") or ""), reverse=True)
    events = events[:limit]
    nested_errors = [
        error
        for payload in results.values()
        if isinstance(payload, dict)
        for error in normalize_source_errors(payload.get("source_errors"))
    ]
    return {
        "symbol": symbol,
        "period_days": days,
        "count": len(events),
        "events": events,
        "capital_activity_count": len(capital_records),
        "capital_activity_timeline": capital_records,
        "capital_event_link_window_calendar_days": 3,
        "capital_event_relationship_status": "temporal_proximity_only_not_causation",
        "price_feedback_method": "Forward-adjusted close-to-close return from the first trading session on or after the disclosed/publication date.",
        "component_status": component_status,
        "source": sorted(
            {
                source
                for payload in results.values()
                if isinstance(payload, dict)
                for source in normalize_sources(payload.get("source"))
            }
        ),
        "source_errors": [*source_errors, *nested_errors],
        "data_status": (
            "full_data"
            if len(results) == 4 and not source_errors and not nested_errors
            else "partial_data"
        ),
        "queried_at": now_iso(),
        "note": "Records are clustered mechanically by title similarity. Nearby capital activity means date proximity only, not causation or event impact. Publication time is not silently relabelled as event time, and price feedback is not a trading judgement.",
    }


HISTORICAL_CONTEXT_WINDOWS = (20, 60, 120, 250)
HISTORICAL_PATH_WINDOWS = (1, 3, 5, 10, 20)
CORPORATE_ACTION_EVENT_TAGS = {
    "dividend",
    "buyback",
    "shareholder_change",
    "unlock",
    "suspension_resume",
    "major_transaction",
    "financing",
}


def mean_or_none(values: list[float]) -> float | None:
    return round(sum(values) / len(values), 6) if values else None


def percentile_rank(value: float | None, values: list[float]) -> float | None:
    if value is None or not values:
        return None
    return round(sum(item <= value for item in values) / len(values) * 100, 2)


def annualized_volatility_pct(closes: list[float]) -> float | None:
    returns = [
        (current - previous) / previous
        for previous, current in zip(closes, closes[1:])
        if previous != 0
    ]
    if len(returns) < 2:
        return None
    average = sum(returns) / len(returns)
    variance = sum((value - average) ** 2 for value in returns) / (len(returns) - 1)
    return round(sqrt(variance) * sqrt(252) * 100, 4)


def maximum_drawdown_pct(closes: list[float]) -> float | None:
    if not closes:
        return None
    peak = closes[0]
    drawdown = 0.0
    for close in closes:
        peak = max(peak, close)
        if peak:
            drawdown = min(drawdown, (close - peak) / peak * 100)
    return round(drawdown, 4)


def historical_window_metrics(
    items: list[dict[str, Any]], window: int
) -> dict[str, Any]:
    window_items = items[-window:]
    path_items = items[-(window + 1) :]

    def valid_price(value: Any) -> float | None:
        if isinstance(value, bool):
            return None
        number = to_number(value)
        return (
            number if number is not None and isfinite(number) and number > 0 else None
        )

    parsed_dates = []
    for item in path_items:
        try:
            parsed_dates.append(date.fromisoformat(str(item.get("date"))))
        except (TypeError, ValueError):
            parsed_dates.append(None)
    dates_valid = all(value is not None for value in parsed_dates)
    dates_unique = dates_valid and len(set(parsed_dates)) == len(parsed_dates)
    dates_ordered = dates_valid and all(
        previous < current for previous, current in zip(parsed_dates, parsed_dates[1:])
    )
    path_closes = [valid_price(item.get("close")) for item in path_items]
    quality_reasons = []
    if len(items) < window + 1:
        quality_reasons.append("insufficient_sessions")
    if not dates_valid:
        quality_reasons.append("invalid_session_date")
    elif not dates_unique:
        quality_reasons.append("duplicate_session_date")
    if dates_valid and not dates_ordered:
        quality_reasons.append("session_dates_not_strictly_increasing")
    if any(value is None for value in path_closes):
        quality_reasons.append("missing_or_invalid_close")
    window_complete = not quality_reasons
    closes = [
        value
        for item in window_items
        if (value := valid_price(item.get("close"))) is not None
    ]
    highs = [
        value
        for item in window_items
        if (value := valid_price(item.get("high"))) is not None
    ]
    lows = [
        value
        for item in window_items
        if (value := valid_price(item.get("low"))) is not None
    ]
    latest = window_items[-1] if window_items else {}
    latest_close = valid_price(latest.get("close"))
    comparison_close = (
        valid_price(items[-(window + 1)].get("close"))
        if len(items) >= window + 1
        else None
    )
    metrics: dict[str, Any] = {
        "requested_sessions": window,
        "available_sessions": len(window_items),
        "window_complete": window_complete,
        "valid_close_observations": len(closes),
        "data_quality": {
            "reasons": quality_reasons,
            "session_dates_valid": dates_valid,
            "session_dates_unique": dates_unique,
            "session_dates_strictly_increasing": dates_ordered,
            "valid_path_close_observations": sum(
                value is not None for value in path_closes
            ),
            "required_path_close_observations": window + 1,
            "field_observations": {
                "close": len(closes),
                "high": len(highs),
                "low": len(lows),
            },
            "continuity_scope": "Consecutive valid source rows with unique increasing dates; exchange-calendar gaps and suspensions are not inferred.",
        },
        "start_date": clean_value(window_items[0].get("date"))
        if window_items
        else None,
        "end_date": clean_value(latest.get("date")),
        "return_pct": percentage_change(latest_close, comparison_close)
        if window_complete
        else None,
        "annualized_volatility_pct": annualized_volatility_pct(closes)
        if window_complete
        else None,
        "maximum_drawdown_pct": maximum_drawdown_pct(closes)
        if window_complete
        else None,
        "range_complete": window_complete
        and len(highs) == window
        and len(lows) == window,
        "range_scope": (
            "complete_requested_window"
            if window_complete and len(highs) == window and len(lows) == window
            else "observed_valid_prices_only"
        ),
        "high": max(highs) if highs else None,
        "low": min(lows) if lows else None,
        "distance_from_high_pct": percentage_change(
            latest_close, max(highs) if highs else None
        ),
        "distance_from_low_pct": percentage_change(
            latest_close, min(lows) if lows else None
        ),
    }
    for field in ("turnover", "volume", "turnover_rate", "amplitude"):
        values = [
            value
            for item in window_items
            if (value := to_number(item.get(field))) is not None
        ]
        latest_value = to_number(latest.get(field))
        prior_values = [
            value
            for item in window_items[:-1]
            if (value := to_number(item.get(field))) is not None
        ]
        prior_average = mean_or_none(prior_values)
        metrics[field] = {
            "latest": latest_value,
            "prior_sessions_average": prior_average,
            "latest_vs_prior_average_ratio": (
                round(latest_value / prior_average, 4)
                if latest_value is not None and prior_average not in (None, 0)
                else None
            ),
            "percentile_rank_in_window": percentile_rank(latest_value, values),
            "available_observations": len(values),
        }
        metrics["data_quality"]["field_observations"][field] = len(values)
    return metrics


def historical_path_facts(
    items: list[dict[str, Any]],
    windows: tuple[int, ...] = HISTORICAL_PATH_WINDOWS,
) -> dict[str, Any]:
    """Describe completed-session price paths without predicting continuation."""
    metrics = {
        str(window): historical_window_metrics(items, window) for window in windows
    }
    available_returns = {
        window: to_number(metrics[str(window)].get("return_pct"))
        for window in windows
        if metrics[str(window)].get("window_complete")
    }
    positive_windows = [
        window
        for window, value in available_returns.items()
        if value is not None and value > 0
    ]
    negative_windows = [
        window
        for window, value in available_returns.items()
        if value is not None and value < 0
    ]
    if not available_returns:
        shape = "insufficient_completed_sessions"
    elif positive_windows and not negative_windows:
        shape = "positive_across_available_windows"
    elif negative_windows and not positive_windows:
        shape = "negative_across_available_windows"
    elif 1 in positive_windows and 20 in negative_windows:
        shape = "short_repair_with_negative_20_session_path"
    elif 1 in negative_windows and 20 in positive_windows:
        shape = "current_pullback_with_positive_20_session_path"
    else:
        shape = "mixed_path"
    return {
        "windows": metrics,
        "available_windows": list(available_returns),
        "positive_windows": positive_windows,
        "negative_windows": negative_windows,
        "path_shape": shape,
        "boundary": "Completed-session path facts only; no continuation, reversal, holding-period, or trade prediction is implied.",
    }


def daily_history_without_future_bars(
    items: list[dict[str, Any]],
    now: datetime | None = None,
) -> tuple[list[dict[str, Any]], int]:
    """Remove source rows dated after the local assessment date."""
    assessment = (now or datetime.now(MARKET_TIMEZONE)).astimezone(MARKET_TIMEZONE)
    assessment_date = assessment.date()
    eligible: list[dict[str, Any]] = []
    future_bar_count = 0
    for item in items:
        item_date = clean_value(item.get("date"))
        try:
            parsed_date = date.fromisoformat(str(item_date))
        except (TypeError, ValueError):
            eligible.append(item)
            continue
        if parsed_date > assessment_date:
            future_bar_count += 1
            continue
        eligible.append(item)
    return eligible, future_bar_count


def completed_daily_history(
    items: list[dict[str, Any]],
    now: datetime | None = None,
) -> tuple[list[dict[str, Any]], bool]:
    """Exclude future bars and today's bar until the session has safely closed."""
    now = (now or datetime.now(MARKET_TIMEZONE)).astimezone(MARKET_TIMEZONE)
    eligible, _ = daily_history_without_future_bars(items, now)
    if not eligible:
        return eligible, False
    latest_date = clean_value(eligible[-1].get("date"))
    if latest_date != now.date().isoformat():
        return eligible, False
    trading_day = is_confirmed_a_share_trading_day(now.date())
    session_is_complete = trading_day is True and (now.hour, now.minute) >= (15, 5)
    return (eligible if session_is_complete else eligible[:-1]), not session_is_complete


def get_historical_context_data(symbol: str) -> dict[str, Any]:
    symbol = normalize_symbol(symbol)
    payload, _, source_errors = race_public_sources(
        (
            (
                "tencent",
                lambda: get_tencent_kline(symbol, "daily", 260),
            ),
            (
                "eastmoney",
                lambda: get_eastmoney_kline(
                    symbol,
                    "daily",
                    KLINE_PERIODS["daily"],
                    260,
                ),
            ),
        ),
        6,
    )
    payload["source_errors"] = [
        *normalize_source_errors(payload.get("source_errors")),
        *normalize_source_errors(source_errors),
    ]
    security = security_metadata(symbol)
    payload.update(
        {
            "security_type": security["security_type"],
            "exchange": security["exchange"],
        }
    )
    items = payload["items"]
    if not items:
        raise HTTPException(
            status_code=404, detail=f"Historical context not found: {symbol}"
        )
    historical_now = datetime.now(MARKET_TIMEZONE)
    eligible_observations, future_bar_count = daily_history_without_future_bars(
        items, historical_now
    )
    if not eligible_observations:
        raise HTTPException(
            status_code=502,
            detail="No non-future daily observation is available for historical metrics.",
        )
    latest_observation = eligible_observations[-1]
    latest_observation_date = clean_value(latest_observation.get("date"))
    completed_items, is_incomplete_session = completed_daily_history(
        eligible_observations, historical_now
    )
    if not completed_items:
        raise HTTPException(
            status_code=502,
            detail="No completed daily session is available for historical metrics.",
        )
    latest = completed_items[-1]
    latest_date = clean_value(latest.get("date"))
    windows = {
        str(window): historical_window_metrics(completed_items, window)
        for window in HISTORICAL_CONTEXT_WINDOWS
    }
    path_facts = historical_path_facts(completed_items)
    return {
        "symbol": symbol,
        "security_type": payload.get("security_type"),
        "exchange": payload.get("exchange"),
        "period": "daily",
        "adjustment": payload.get("adjustment", "forward_adjusted"),
        "adjustment_source_parameter": payload.get("adjustment_source_parameter"),
        "latest_trade_date": latest_date,
        "latest_close": to_number(latest.get("close")),
        "latest_complete_trade_date": latest_date,
        "latest_complete_close": to_number(latest.get("close")),
        "latest_observation_trade_date": latest_observation_date,
        "latest_observation_close": to_number(latest_observation.get("close")),
        "latest_session_may_be_incomplete": is_incomplete_session,
        "excluded_incomplete_session": is_incomplete_session,
        "source_sessions": len(items),
        "eligible_observation_sessions": len(eligible_observations),
        "complete_sessions_used": len(completed_items),
        "windows": windows,
        "path_facts": path_facts,
        "data_quality": {
            "lookahead_guard": "future_and_current_incomplete_daily_bars_excluded_before_metric_calculation",
            "metrics_end_date": latest_date,
            "latest_observation_date": latest_observation_date,
            "future_bar_count": future_bar_count,
            "future_bar_used": False,
            "point_in_time_universe_status": "single_security_price_history_only",
        },
        "source": payload.get("source"),
        "source_errors": payload.get("source_errors", []),
        "queried_at": now_iso(),
        "data_status": (
            "full_data"
            if future_bar_count == 0
            and all(item["window_complete"] for item in windows.values())
            else "partial_data"
        ),
        "note": "Historical values use completed forward-adjusted daily sessions only. Future-dated source rows are discarded. A current-day bar observed before 15:05 Asia/Shanghai is disclosed but excluded from exact return and percentile metrics. Percentiles are not scores or recommendations.",
    }


def historical_context_cache_scope(now: datetime | None = None) -> dict[str, str]:
    cache_now = (now or datetime.now(MARKET_TIMEZONE)).astimezone(MARKET_TIMEZONE)
    completion_phase = (
        "after_1505" if (cache_now.hour, cache_now.minute) >= (15, 5) else "before_1505"
    )
    return {
        "trade_date": cache_now.date().isoformat(),
        "completion_phase": completion_phase,
    }


def get_cached_historical_context_data(symbol: str) -> dict[str, Any]:
    normalized_symbol = normalize_symbol(symbol)
    cache_scope = historical_context_cache_scope()
    return get_cached_component_with_stale(
        cache_key(
            "historical_context_internal",
            {
                "symbol": normalized_symbol,
                "adjust": "forward",
                "sessions": 260,
                **cache_scope,
            },
        ),
        300,
        604800,
        lambda: get_historical_context_data(normalized_symbol),
    )


def parse_yyyymmdd(value: Any) -> str | None:
    text = str(value or "").strip()
    if not re.fullmatch(r"\d{8}", text):
        return None
    try:
        return datetime.strptime(text, "%Y%m%d").date().isoformat()
    except ValueError:
        return None


def consume_background_future(future: Any) -> None:
    try:
        future.exception()
    except Exception:
        return


def get_sina_security_reference_data(symbol: str) -> dict[str, Any]:
    from sina_reference import parse_company_industry, parse_company_profile

    symbol = normalize_symbol(symbol)
    security = security_metadata(symbol)
    if security["security_type"] != "a_share":
        raise HTTPException(502, "Sina company reference applies only to ordinary A-shares")
    root = "https://vip.stock.finance.sina.com.cn/corp/go.php/"
    profile_url = f"{root}vCI_CorpInfo/stockid/{symbol}.phtml"
    industry_url = f"{root}vCI_CorpOtherInfo/stockid/{symbol}/menu_num/2.phtml"

    def profile():
        return parse_company_profile(read_market_text(profile_url, "https://finance.sina.com.cn/", 3), symbol, security["exchange"])

    def industry():
        return parse_company_industry(read_market_text(industry_url, "https://finance.sina.com.cn/", 3), symbol)

    results, _, errors = collect_components(
        {"sina_company_profile": profile, "sina_company_industry": industry},
        3, executor=SECURITY_REFERENCE_SOURCE_EXECUTOR,
    )
    data = results.get("sina_company_profile")
    if not data:
        raise HTTPException(502, "Sina company reference unavailable: " + "; ".join(str(item["message"]) for item in errors))
    industry_data = results.get("sina_company_industry") or {}
    return {
        **data, **industry_data,
        "industry": industry_data.get("industry"),
        "region": None, "total_shares": None, "circulating_shares": None,
        "source_security_status_code": None,
        "source": "sina_company_reference",
        "source_errors": errors,
        "field_sources": {
            "name": profile_url, "company_name": profile_url, "listing_date": profile_url,
            **({"industry": industry_url} if industry_data else {}),
        },
        "source_updated_at": None,
        "source_time_scope": "undated_slow_changing_reference_not_a_live_market_observation",
        "missing_fields": ["region", "total_shares", "circulating_shares", "source_security_status_code", *([] if industry_data else ["industry"])],
        "data_status": "partial_data",
        "queried_at": now_iso(),
    }


def get_security_reference_data(symbol: str) -> dict[str, Any]:
    symbol = normalize_symbol(symbol)
    fields = "f57,f58,f43,f47,f48,f60,f124,f189,f292,f84,f85,f127,f128"
    query = urlencode({"secid": eastmoney_secid(symbol), "fields": fields})
    hosts = (
        "push2.eastmoney.com",
        "push2delay.eastmoney.com",
        "82.push2.eastmoney.com",
    )
    executor = SECURITY_REFERENCE_SOURCE_EXECUTOR
    futures = {
        executor.submit(
            read_public_json,
            f"https://{host}/api/qt/stock/get?{query}",
            "https://quote.eastmoney.com/",
            2,
            1,
        ): host
        for host in hosts
    }
    pending = set(futures)
    data: dict[str, Any] = {}
    selected_host: str | None = None
    errors: list[str] = []
    deadline = perf_counter() + 2.5
    try:
        while pending and not data:
            remaining = deadline - perf_counter()
            if remaining <= 0:
                break
            completed, pending = wait(
                pending,
                timeout=remaining,
                return_when=FIRST_COMPLETED,
            )
            if not completed:
                break
            for future in completed:
                host = futures[future]
                try:
                    payload = future.result()
                    candidate = payload.get("data") if isinstance(payload, dict) else None
                    if not isinstance(candidate, dict) or candidate.get("f57") != symbol:
                        raise HTTPException(
                            status_code=502,
                            detail="security reference response identity/shape mismatch",
                        )
                    data = candidate
                    selected_host = host
                    break
                except HTTPException as exc:
                    errors.append(f"{host}: {exc.detail}")
                except Exception as exc:  # pragma: no cover - defensive source boundary
                    errors.append(f"{host}: {exc}")
        for future in pending:
            if not data:
                errors.append(
                    f"{futures[future]}: security reference primary exceeded the 2.5 second budget"
                )
            future.add_done_callback(consume_background_future)
            future.cancel()
    finally:
        for future in pending:
            future.cancel()
    if not data or not selected_host:
        try:
            fallback = get_sina_security_reference_data(symbol)
            fallback["source_errors"] = [*errors, *fallback.get("source_errors", [])]
            fallback["recovery_status"] = "independent_reference_fallback"
            return fallback
        except HTTPException as exc:
            raise HTTPException(
                status_code=502,
                detail="Security reference unavailable from all public hosts: "
                + "; ".join([*errors, str(exc.detail)]),
            ) from exc
    return {
        "symbol": symbol,
        "name": clean_value(data.get("f58")),
        "listing_date": parse_yyyymmdd(data.get("f189")),
        "source_security_status_code": clean_value(data.get("f292")),
        "industry": clean_value(data.get("f127")),
        "region": clean_value(data.get("f128")),
        "total_shares": to_number(data.get("f84")),
        "circulating_shares": to_number(data.get("f85")),
        "source": f"eastmoney_security_reference:{selected_host}",
        "source_errors": errors,
        "queried_at": now_iso(),
    }


def get_resilient_security_reference_data(symbol: str) -> dict[str, Any]:
    symbol = normalize_symbol(symbol)
    key = cache_key("security_reference_internal", {"symbol": symbol})

    def valid_identity(data: Any) -> bool:
        return isinstance(data, dict) and data.get("symbol") == symbol

    def load_verified() -> dict[str, Any]:
        data = get_security_reference_data(symbol)
        if not valid_identity(data):
            raise HTTPException(502, "Security reference identity mismatch; not cached")
        return data

    # Retire only this in-memory invalid cache entry; no historical ledger is touched.
    with TOOL_CACHE_LOCK:
        cached = TOOL_CACHE.get(key)
        if cached is not None and not valid_identity(cached.get("data")):
            TOOL_CACHE.pop(key, None)
    try:
        data, _ = get_cached_tool_data(
            key,
            21600,
            load_verified,
            inflight_wait_timeout_seconds=6,
            partial_ttl_seconds=300,
        )
        if not valid_identity(data):
            raise HTTPException(502, "Cached security reference identity mismatch")
        return data
    except HTTPException as exc:
        stale = get_cached_tool_snapshot(key, 604800)
        if stale is None:
            raise
        data, cache = stale
        if not valid_identity(data):
            raise HTTPException(502, "Stale security reference identity mismatch; unavailable") from exc
        data.setdefault("source_errors", []).append(
            f"live_refresh: {exc.detail}; using cached slow-changing security reference"
        )
        data["cache_hit"] = True
        data["cache_age_seconds"] = cache["cache_age_seconds"]
        data["reference_stale_reason"] = (
            "live_sources_failed_using_slow_changing_reference_cache"
        )
        return data


def collect_components(
    loaders: dict[str, Any],
    response_budget_seconds: float,
    executor: ThreadPoolExecutor | None = None,
) -> tuple[dict[str, Any], dict[str, dict[str, Any]], list[dict[str, Any]]]:
    def timed_load(loader: Any) -> tuple[Any, int]:
        started = perf_counter()
        return loader(), int((perf_counter() - started) * 1000)

    owns_executor = executor is None
    selected_executor = executor or ThreadPoolExecutor(max_workers=max(1, len(loaders)))
    futures = {
        selected_executor.submit(timed_load, loader): name
        for name, loader in loaders.items()
    }
    done, pending = wait(futures, timeout=response_budget_seconds)
    results: dict[str, Any] = {}
    statuses: dict[str, dict[str, Any]] = {}
    errors: list[dict[str, Any]] = []
    for future in done:
        name = futures[future]
        try:
            result, latency_ms = future.result()
            results[name] = result
            statuses[name] = {
                "status": (
                    "stale_cache"
                    if isinstance(result, dict)
                    and result.get("served_from_stale_cache")
                    else "available"
                ),
                "latency_ms": latency_ms,
            }
        except HTTPException as exc:
            statuses[name] = {"status": "unavailable", "latency_ms": None}
            errors.append(
                {
                    "source": name,
                    "error_type": classify_error_type(exc.detail, exc.status_code),
                    "message": str(exc.detail),
                }
            )
        except Exception as exc:  # pragma: no cover - defensive component boundary
            statuses[name] = {"status": "unavailable", "latency_ms": None}
            errors.append(
                {"source": name, "error_type": "unexpected_error", "message": str(exc)}
            )
    for future in pending:
        name = futures[future]
        future.cancel()
        statuses[name] = {
            "status": "unavailable_within_response_budget",
            "latency_ms": None,
        }
        errors.append(
            {
                "source": name,
                "error_type": "timeout",
                "message": f"Component exceeded the {response_budget_seconds:g} second response budget.",
            }
        )
    if owns_executor:
        selected_executor.shutdown(wait=False, cancel_futures=True)
    return results, statuses, errors


def build_security_status_data(
    symbol: str,
    quote_payload: dict[str, Any] | None,
    reference: dict[str, Any] | None,
    announcements: dict[str, Any] | None,
    component_status: dict[str, Any] | None = None,
    source_errors: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    security = security_metadata(symbol)
    quote = (quote_payload or {}).get("quote") or {}
    reference = reference or {}
    name = quote.get("name") or reference.get("name")
    listing_date = reference.get("listing_date")
    listing_age_days = None
    if listing_date:
        listing_age_days = (
            datetime.now(MARKET_TIMEZONE).date()
            - datetime.fromisoformat(listing_date).date()
        ).days
    announcement_items = (announcements or {}).get("items") or []
    corporate_actions = [
        item
        for item in announcement_items
        if has_corporate_action_tag(item.get("event_tags"))
    ]
    is_st = is_st_security(name)
    standard_limit = price_limit_pct(symbol, is_st)
    return {
        "symbol": symbol,
        "name": name,
        "security_type": security["security_type"],
        "exchange": security["exchange"],
        "industry": reference.get("industry"),
        "industry_classification": reference.get("industry_classification"),
        "reference_field_sources": reference.get("field_sources", {}),
        "reference_source_updated_at": reference.get("source_updated_at"),
        "region": reference.get("region"),
        "listing_date": listing_date,
        "listing_age_calendar_days": listing_age_days,
        "is_st_name_flag": is_st,
        "is_delisting_arrangement_name_flag": "退" in str(name or ""),
        "current_quote_observation": {
            "status": "quote_available"
            if quote.get("price") is not None
            else "unavailable",
            "price": quote.get("price"),
            "trade_date": quote.get("trade_date"),
            "quote_time": quote.get("quote_time"),
            "volume": quote.get("volume"),
            "source_updated_at": quote.get("source_updated_at"),
        },
        "suspension_status": "not_confirmed_by_current_data_contract",
        "recent_suspension_resume_announcements": [
            item
            for item in announcement_items
            if "suspension_resume" in (item.get("event_tags") or [])
        ],
        "source_security_status_code": reference.get("source_security_status_code"),
        "source_security_status_code_interpretation": "raw_source_code_not_mapped_to_an_official_exchange_status",
        "price_limit_reference": {
            "standard_daily_limit_pct": standard_limit,
            "scope": "mechanical_standard_rule_from_security_code_and_ST_name_flag",
            "exceptions": "IPO initial no-limit sessions, relisting, resumed trading, and product-specific rules require separate official confirmation.",
        },
        "price_history_adjustment": {
            "mode": "forward_adjusted",
            "eastmoney_parameter": "fqt=1",
            "tencent_parameter": "qfq",
            "intraday_adjustment": "not_applicable_to_same-day_minutes",
        },
        "recent_corporate_action_announcements": corporate_actions,
        "corporate_action_date_scope": "announcement_publication_dates_only_unless_the_title_explicitly_states_an_effective_date",
        "component_status": component_status or {},
        "source": [
            source
            for source in (
                (quote_payload or {}).get("source"),
                reference.get("source"),
                *((announcements or {}).get("source") or []),
            )
            if source
        ],
        "source_errors": [
            *(source_errors or []),
            *(reference.get("source_errors") or []),
        ],
        "queried_at": now_iso(),
        "data_status": "full_data" if quote_payload and reference and reference.get("data_status") != "partial_data" else "partial_data",
        "note": "This tool reports observable status facts and standard rule references. It does not infer whether a security should be traded.",
    }


def has_corporate_action_tag(tags: Any) -> bool:
    return bool(CORPORATE_ACTION_EVENT_TAGS & set(tags or []))


def get_security_status_data(symbol: str) -> dict[str, Any]:
    symbol = normalize_symbol(symbol)
    security = security_metadata(symbol)
    loaders: dict[str, Any] = {
        "quote": lambda: get_quote_data(symbol),
        "security_reference": lambda: get_resilient_security_reference_data(symbol),
    }
    if security["security_type"] not in {"etf", "lof"}:
        loaders["official_announcements"] = lambda: get_announcement_data(
            symbol, 180, 20
        )
    results, statuses, errors = collect_components(loaders, 8)
    if not results.get("quote") and not results.get("security_reference"):
        raise HTTPException(
            status_code=502, detail="Security status sources were unavailable."
        )
    return build_security_status_data(
        symbol,
        results.get("quote"),
        results.get("security_reference"),
        results.get("official_announcements"),
        statuses,
        errors,
    )


def compact_intraday_context(payload: dict[str, Any]) -> dict[str, Any]:
    return {
        key: payload.get(key)
        for key in (
            "symbol",
            "name",
            "security_type",
            "exchange",
            "previous_close",
            "open",
            "high",
            "low",
            "count",
            "latest_market_time",
            "market_time",
            "mechanical_indicators",
            "source",
            "source_errors",
            "data_status",
            "served_from_stale_cache",
            "cache_hit",
            "cache_created_at",
            "cache_age_seconds",
        )
    } | {"latest_minutes": (payload.get("items") or [])[-10:]}


def last_completed_session(now: datetime, *, close_minute: int) -> str | None:
    trading_day = is_confirmed_a_share_trading_day(now.date())
    if trading_day is None:
        return None
    if trading_day and (now.hour, now.minute) >= (15, close_minute):
        return now.date().isoformat()
    return nearest_confirmed_trading_day(now.date(), -1)


def decision_time_issue(component: str, data: dict[str, Any], now: datetime) -> str | None:
    """Check exchange clocks, never the request time or an issuer's report date."""
    if component == "historical_context":
        expected = last_completed_session(now, close_minute=5)
        if not expected or data.get("latest_complete_trade_date") != expected:
            return "unverified_completed_session"
        return None
    if component == "quote":
        times = [(data.get("quote") or {}).get("quote_time")]
    elif component == "intraday":
        times = [data.get("market_time") or data.get("latest_market_time")]
    elif component == "relative_strength":
        times = [
            row.get("market_time") or row.get("quote_time")
            for row in (data.get("target") or {}, data.get("benchmark") or {})
        ]
    elif component == "market_overview":
        times = [data.get("market_time")]
        times.extend(row.get("market_time") for row in data.get("indices") or [])
        if (data.get("market_breadth") or {}).get("all_market"):
            alignment = (data.get("current_market_structure") or {}).get("temporal_alignment") or {}
            times.append((alignment.get("component_market_times") or {}).get("market_breadth"))
    else:
        return None
    if any(parse_market_datetime(value) is None for value in times):
        return "unverified_market_time"
    if any(is_market_time_stale(value, now) for value in times):
        return "market_time_outside_current_session"
    return None


def decision_component_quality(component: str, payload: Any, *, now: datetime | None = None) -> dict[str, Any]:
    """Separate evidence availability, completeness and reported cache freshness."""
    data = payload if isinstance(payload, dict) else {}

    def numeric(value: Any, *, positive: bool = False) -> bool:
        if isinstance(value, bool):
            return False
        number = to_number(value)
        return number is not None and isfinite(number) and (not positive or number > 0)

    rows = data.get("items") or []
    windows = list((data.get("windows") or {}).values())
    has_data = {
        "quote": lambda: numeric((data.get("quote") or {}).get("price"), positive=True),
        "intraday": lambda: any(
            numeric(row.get("price"), positive=True) for row in rows
        ),
        "historical_context": lambda: (
            numeric(
                data.get("latest_complete_close", data.get("latest_close")),
                positive=True,
            )
            or any(numeric(row.get("return_pct")) for row in windows)
        ),
        "security_reference": lambda: (
            any(
                data.get(key) not in (None, "")
                for key in ("name", "listing_date", "industry", "region")
            )
            or numeric(data.get("total_shares"), positive=True)
        ),
        "relative_strength": lambda: any(
            numeric(data.get(key))
            for key in (
                "target_change_pct",
                "benchmark_change_pct",
                "relative_to_benchmark_pct_points",
            )
        ),
        "market_overview": lambda: (
            any(
                numeric(row.get("price"), positive=True)
                for row in data.get("indices") or []
            )
            or any(
                numeric(value) for value in (data.get("market_breadth") or {}).values()
            )
        ),
        "news": lambda: any(row.get("title") for row in rows),
        "official_announcements": lambda: any(row.get("title") for row in rows),
        "financials": lambda: any(
            numeric(value)
            for row in rows
            for key, value in row.items()
            if key
            not in {"symbol", "code", "report_period", "report_date", "published_at"}
        ),
    }[component]()
    reported_status = str(data.get("data_status") or "")
    reasons = []
    # A successful search with no records is not a failed source or a retry target.
    successful_empty = (
        component in {"news", "official_announcements"}
        and data.get("items") == []
        and data.get("count") == 0
        and not data.get("source_errors")
        and reported_status not in {"partial_data", "unavailable"}
        and (
            bool(data.get("source") and data.get("period"))
            if component == "official_announcements"
            else bool(data.get("provider_status"))
            and all(
                value.get("status") == "available"
                for value in data["provider_status"].values()
            )
        )
    )
    if reported_status in {"no_data", "unavailable"}:
        has_data = False
        if not successful_empty:
            reasons.append(f"reported_{reported_status}")
    elif reported_status == "partial_data":
        reasons.append("reported_partial_data")
    if component == "news" and any(
        value.get("status") == "unavailable"
        for value in (data.get("provider_status") or {}).values()
    ):
        reasons.append("news_provider_unavailable")
    if not has_data and not successful_empty:
        reasons.append("no_valid_component_evidence")
    if component == "historical_context" and any(
        row.get("window_complete") is False for row in windows
    ):
        reasons.append("incomplete_history_window")
    if component == "relative_strength" and has_data:
        if data.get("relative_to_benchmark_pct_points") is None:
            reasons.append("benchmark_comparison_unavailable")
    is_stale = bool(
        data.get("served_from_stale_cache")
        or data.get("is_stale")
        or data.get("reference_stale_reason")
    )
    is_complete = (has_data or successful_empty) and not reasons
    if is_stale:
        reasons.append("reported_stale_data")
    issue = decision_time_issue(component, data, now or datetime.now(MARKET_TIMEZONE)) if has_data else None
    if issue:
        reasons.append(issue)
    status = (
        "empty_result"
        if successful_empty and not is_stale
        else "unavailable"
        if reported_status == "unavailable" and not has_data
        else "no_data"
        if not has_data and not successful_empty
        else "stale_cache"
        if is_stale
        else "unverified_time"
        if issue
        else "partial_data"
        if not is_complete
        else "available"
    )
    return {
        "status": status,
        "data_status": "partial_data" if issue else reported_status or ("full_data" if is_complete else status),
        "has_data": has_data,
        "no_records": successful_empty,
        "is_complete": is_complete,
        "is_fresh": (has_data or successful_empty) and not is_stale and not issue,
        "quality_reasons": reasons,
        **{
            key: data[key]
            for key in (
                "cache_hit",
                "cache_created_at",
                "cache_age_seconds",
                "stale_cache_age_seconds",
            )
            if key in data
        },
    }


def decision_context_follow_up_tools(
    symbol: str,
    benchmark: str,
    component_status: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    specifications = (
        ("quote", "get_a_share_quote", {"symbol": symbol}),
        ("intraday", "get_a_share_intraday", {"symbol": symbol, "limit": 60}),
        (
            "historical_context",
            "get_a_share_historical_context",
            {"symbol": symbol},
        ),
        (
            "security_reference",
            "get_a_share_security_status",
            {"symbol": symbol},
        ),
        (
            "relative_strength",
            "get_a_share_relative_strength",
            {"symbol": symbol, "benchmark_symbol": benchmark},
        ),
        ("market_overview", "get_a_share_market_overview", {"limit": 5}),
        (
            "news",
            "get_a_share_news",
            {
                "symbol": symbol,
                "limit": 8,
                "days": 30,
                "include_industry_context": False,
            },
        ),
        (
            "official_announcements",
            "get_a_share_announcements",
            {"symbol": symbol, "days": 180, "limit": 10},
        ),
        ("financials", "get_a_share_financials", {"symbol": symbol, "limit": 4}),
    )
    recommendations = []
    for component, tool, arguments in specifications:
        status = str((component_status.get(component) or {}).get("status") or "")
        if status not in {
            "unavailable",
            "unavailable_within_response_budget",
            "partial_data",
            "no_data",
            "stale_cache",
            "unverified_time",
        }:
            continue
        recommendations.append(
            {
                "missing_component": component,
                "tool": tool,
                "arguments": arguments,
                "reason": status,
            }
        )
    return recommendations


def cached_research_component(
    tool_name: str, parameters: dict[str, Any], ttl_seconds: int, loader: Any
) -> dict[str, Any]:
    # Only identical payload shapes may share public-tool cache keys. The public
    # quote tool flattens its response; packets require the nested provider payload.
    cache_namespace = (
        "research_quote_payload" if tool_name == "get_a_share_quote" else tool_name
    )
    data, cache = get_cached_tool_data(
        cache_key(cache_namespace, parameters),
        ttl_seconds,
        loader,
        inflight_wait_timeout_seconds=4,
        partial_ttl_seconds=min(ttl_seconds, 2),
    )
    return {**data, **cache}


def build_evidence_snapshot(
    decision_inputs: dict[str, Any],
    component_status: dict[str, dict[str, Any]],
    *,
    snapshot_id: str,
    symbol: str,
    benchmark: str,
    captured_at: str,
) -> dict[str, Any]:
    """Project already-collected facts; never fetch, infer a trade, or store state."""
    facts: dict[str, Any] = {}

    def mapping(value: Any) -> dict[str, Any]:
        return value if isinstance(value, dict) else {}

    def effective_time(value: Any) -> tuple[str | None, str]:
        if not isinstance(value, str):
            return None, "unavailable"
        try:
            if re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
                return date.fromisoformat(value).isoformat(), "trading_date"
            if "T" not in value and " " not in value:
                return None, "unavailable"
            timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if timestamp.tzinfo is None:
                return None, "unavailable"
            return timestamp.astimezone(MARKET_TIMEZONE).isoformat(), "market_timestamp"
        except ValueError:
            return None, "unavailable"

    def sources(value: Any) -> list[str]:
        # Provider labels only: no raw exceptions, URLs, query strings or tokens.
        return sorted(
            {
                item
                for item in normalize_sources(value)
                if re.fullmatch(r"[a-zA-Z][a-zA-Z0-9_.:-]{0,95}", item)
            }
        )[:3]

    def add(
        key: str,
        value: Any,
        component: str,
        source: Any,
        as_of: Any,
        unit: str,
        period: str,
        adjustment: str | None = "not_applicable",
        *,
        window: int | None = None,
        complete: bool | None = None,
        extra_reasons: tuple[str, ...] = (),
        categorical: bool = False,
        positive: bool = False,
        basis: dict[str, Any] | None = None,
    ) -> None:
        status = mapping(component_status.get(component))
        if categorical:
            normalized = value if isinstance(value, str) and len(value) <= 96 else None
        else:
            normalized = None if isinstance(value, bool) else to_number(value)
            if normalized is not None and (
                not isfinite(normalized) or (positive and normalized <= 0)
                or (unit == "security_count" and (normalized < 0 or normalized != int(normalized)))
            ):
                normalized = None
        if status.get("status") in {"timeout", "error", "unavailable", "no_data", "data_unavailable"}:
            normalized = None
        timestamp, timestamp_kind = effective_time(as_of)
        provider_labels = sources(source)
        reasons = list(extra_reasons)
        if normalized is None:
            reasons.append("missing_or_invalid_fact")
        if timestamp is None:
            reasons.append("effective_time_unavailable")
        if not provider_labels:
            reasons.append("source_unavailable")
        if status.get("is_complete") is not True:
            reasons.append("component_not_complete")
        if status.get("is_fresh") is not True:
            reasons.append("component_freshness_not_confirmed")
        if complete is False:
            reasons.append("requested_window_incomplete")
        if adjustment is None:
            reasons.append("adjustment_unavailable")
        reasons = list(dict.fromkeys(reasons))
        quality = (
            "no_data"
            if normalized is None
            else "stale_cache"
            if status.get("status") == "stale_cache"
            else "partial_data"
            if reasons
            else "available"
        )
        comparison_basis = {
            "unit": unit,
            "period": period,
            "adjustment": adjustment,
            **({"window_sessions": window} if window is not None else {}),
            **(basis or {}),
        }
        facts[key] = {
            "value": normalized,
            "component": component,
            "source": provider_labels,
            "as_of": timestamp,
            "effective_at_kind": timestamp_kind,
            "unit": unit,
            "period": period,
            "adjustment": adjustment,
            "comparison_basis": comparison_basis,
            "quality": {
                "status": quality,
                "has_data": normalized is not None,
                "is_complete": not reasons,
                "is_fresh": status.get("is_fresh") is True,
                "quality_reasons": reasons,
            },
        }

    quote_payload = mapping(decision_inputs.get("quote"))
    quote = mapping(quote_payload.get("quote"))
    quote_time = quote.get("quote_time")
    for name, unit in (
        ("price", "CNY_per_share"),
        ("previous_close", "CNY_per_share"),
        ("high", "CNY_per_share"),
        ("low", "CNY_per_share"),
        ("change_pct", "percent"),
    ):
        add(
            f"quote.{name}", quote.get(name), "quote", quote_payload.get("source"),
            quote_time, unit, "current_session", "unadjusted_quote",
            positive=unit == "CNY_per_share",
            basis={"instrument_identifier": symbol},
        )

    history = mapping(decision_inputs.get("historical_context"))
    history_time = history.get("latest_complete_trade_date")
    history_adjustment = history.get("adjustment")
    if history_adjustment not in {"forward_adjusted", "backward_adjusted", "unadjusted"}:
        history_adjustment = None
    add(
        "history.latest_complete_close", history.get("latest_complete_close"),
        "historical_context", history.get("source"), history_time,
        "CNY_per_share", "completed_daily_session", history_adjustment, positive=True,
        basis={"instrument_identifier": symbol},
    )
    for prefix, windows, requested in (
        ("history", mapping(history.get("windows")), HISTORICAL_CONTEXT_WINDOWS),
        ("path", mapping(mapping(history.get("path_facts")).get("windows")), HISTORICAL_PATH_WINDOWS),
    ):
        for window in requested:
            metrics = mapping(windows.get(str(window)))
            fields = ("return_pct", "high", "low") if prefix == "path" else (
                "return_pct", "high", "low", "distance_from_high_pct",
                "distance_from_low_pct", "annualized_volatility_pct", "maximum_drawdown_pct",
            )
            for name in fields:
                range_metric = name in {"high", "low", "distance_from_high_pct", "distance_from_low_pct"}
                complete = metrics.get("window_complete") is True and (
                    not range_metric or metrics.get("range_complete") is True
                )
                add(
                    f"{prefix}.{window}.{name}", metrics.get(name), "historical_context",
                    history.get("source"), metrics.get("end_date") or history_time,
                    "CNY_per_share" if name in {"high", "low"} else "percent",
                    "completed_daily_sessions", history_adjustment,
                    window=window, complete=complete, positive=name in {"high", "low"},
                    basis={"instrument_identifier": symbol},
                )

    relative = mapping(decision_inputs.get("relative_strength"))
    target = mapping(relative.get("target"))
    benchmark_quote = mapping(relative.get("benchmark"))
    relative_time = target.get("market_time") or target.get("quote_time")
    benchmark_time = benchmark_quote.get("market_time") or benchmark_quote.get("quote_time")
    alignment = current_snapshot_time_alignment(
        relative_time, {"benchmark": {"market_time": benchmark_time}},
        reference_label="target",
    )
    for name in ("target_change_pct", "benchmark_change_pct", "relative_to_benchmark_pct_points"):
        add(
            f"relative.{name}", relative.get(name), "relative_strength", relative.get("source"),
            relative_time, "percentage_points" if name.endswith("pct_points") else "percent",
            "current_session", "unadjusted_quote",
            extra_reasons=() if alignment["status"] == "aligned" else ("relative_times_not_aligned",),
            basis={"benchmark_identifier": relative.get("benchmark_identifier") or benchmark},
        )

    overview = mapping(decision_inputs.get("market_overview"))
    structure = mapping(overview.get("current_market_structure"))
    temporal_alignment = mapping(structure.get("temporal_alignment"))
    component_times = mapping(temporal_alignment.get("component_market_times"))
    breadth = mapping(mapping(overview.get("market_breadth")).get("all_market"))
    breadth_coverage = overview.get("market_breadth_coverage_status")
    breadth_incomplete = bool(breadth_coverage and not str(breadth_coverage).startswith("complete"))
    for name in ("rise_count", "fall_count", "flat_count", "limit_up_count", "limit_down_count"):
        add(
            f"market.breadth.{name}", breadth.get(name), "market_overview",
            overview.get("market_breadth_source"), component_times.get("market_breadth"),
            "security_count", "current_session",
            extra_reasons=("market_breadth_coverage_incomplete",) if breadth_incomplete else (),
            basis={"universe": "ordinary_a_shares", "coverage_status": breadth_coverage},
        )
    indices = overview.get("indices")
    for index in (indices if isinstance(indices, list) else [])[:3]:
        index = mapping(index)
        code = str(index.get("symbol") or "")
        if not re.fullmatch(r"\d{6}", code):
            continue
        add(
            f"market.index.{code}.change_pct", index.get("change_pct"), "market_overview",
            index.get("source") or overview.get("index_source"), index.get("market_time"),
            "percent", "current_session", basis={"index_identifier": f"index:{code}"},
        )

    gaps = sorted(key for key, fact in facts.items() if fact["quality"]["status"] != "available")
    # Intern repeated provenance/quality metadata rather than repeating it for every metric.
    contexts: dict[str, Any] = {}
    context_keys: dict[str, str] = {}
    compact_facts = {}
    for key, fact in facts.items():
        metadata = {name: value for name, value in fact.items() if name != "value"}
        signature = json.dumps(metadata, sort_keys=True, ensure_ascii=False)
        context_id = context_keys.get(signature)
        if context_id is None:
            context_id = f"c{len(contexts) + 1}"
            context_keys[signature] = context_id
            contexts[context_id] = metadata
        compact_facts[key] = {"value": fact["value"], "context_id": context_id}
    return {
        "schema_version": "sentinel_evidence_snapshot_v1",
        "snapshot_id": snapshot_id,
        "symbol": symbol,
        "benchmark_identifier": benchmark,
        "as_of": effective_time(quote_time)[0],
        "captured_at": captured_at,
        "facts": compact_facts,
        "contexts": contexts,
        "ledger_storage_format": "When recording authorized evidence, copy this whole object to record_trading_snapshot.candidates[].evidence_snapshot beside code=symbol, then explicitly link the returned Ledger snapshot_id to the decision. This response itself saves nothing.",
        "coverage": {
            "status": "complete" if not gaps else "partial",
            "fact_count": len(facts),
            "comparable_fact_count": len(facts) - len(gaps),
            "quality_gap_fields": gaps,
            "scope": "Whitelisted price, completed-session paths, benchmark-relative and market participation facts only; not all research inputs.",
        },
        "boundary": "Facts only, no decision or trade. Resolve each fact.context_id in contexts for its source, effective time, comparison basis and quality. captured_at is not market time. No new source request or ledger write is performed.",
    }


def get_decision_context_data(
    symbol: str, benchmark_symbol: str | None
) -> dict[str, Any]:
    started_at = perf_counter()
    started_iso = now_iso()
    symbol = normalize_symbol(symbol)
    security = security_metadata(symbol)
    benchmark = benchmark_symbol or default_benchmark_identifier(symbol)
    loaders: dict[str, Any] = {
        "quote": lambda: cached_research_component(
            "get_a_share_quote", {"symbol": symbol}, 2, lambda: get_quote_data(symbol)
        ),
        "intraday": lambda: cached_research_component(
            "get_a_share_intraday",
            {"symbol": symbol, "limit": 60},
            15,
            lambda: get_intraday_data(symbol, 60),
        ),
        "historical_context": lambda: get_cached_historical_context_data(symbol),
        "security_reference": lambda: get_resilient_security_reference_data(symbol),
        "relative_strength": lambda: cached_research_component(
            "get_a_share_relative_strength",
            {"symbol": symbol, "benchmark_symbol": benchmark, "peer_symbols": []},
            2,
            lambda: get_relative_strength_data(symbol, benchmark, None),
        ),
        "market_overview": lambda: cached_research_component(
            "get_a_share_market_overview",
            {"limit": 5},
            5,
            lambda: get_market_overview_data(5),
        ),
        "news": lambda: cached_research_component(
            "get_a_share_news",
            {
                "symbol": symbol,
                "limit": 8,
                "days": 30,
                "include_industry_context": False,
            },
            300,
            lambda: get_news_data(symbol, 8, 30, False),
        ),
    }
    if security["security_type"] not in {"etf", "lof"}:
        loaders["official_announcements"] = lambda: cached_research_component(
            "get_a_share_announcements",
            {"symbol": symbol, "days": 180, "limit": 10},
            300,
            lambda: get_announcement_data(symbol, 180, 10),
        )
        loaders["financials"] = lambda: cached_research_component(
            "get_a_share_financials",
            {"symbol": symbol, "limit": 4},
            21600,
            lambda: get_financial_data(symbol, 4),
        )
    results, statuses, errors = collect_components(
        loaders, 12, DECISION_COMPONENT_EXECUTOR
    )
    assessment_time = datetime.now(MARKET_TIMEZONE)
    for name, payload in results.items():
        statuses[name].update(decision_component_quality(name, payload, now=assessment_time))
    if security["security_type"] in {"etf", "lof"}:
        statuses["official_announcements"] = {
            "status": "not_applicable_to_exchange_listed_fund",
            "latency_ms": None,
        }
        statuses["financials"] = {
            "status": "not_applicable_to_exchange_listed_fund",
            "latency_ms": None,
        }
    quote_payload = results.get("quote")
    security_status = build_security_status_data(
        symbol,
        quote_payload,
        results.get("security_reference"),
        results.get("official_announcements"),
        {
            key: statuses.get(key)
            for key in ("quote", "security_reference", "official_announcements")
            if key in statuses
        },
        [
            error
            for error in errors
            if error["source"]
            in {"quote", "security_reference", "official_announcements"}
        ],
    )
    security_dependencies = [
        statuses.get(key, {}) for key in ("quote", "security_reference")
    ]
    security_has_data = any(value.get("has_data") for value in security_dependencies)
    security_complete = all(value.get("is_complete") for value in security_dependencies)
    security_fresh = all(value.get("is_fresh") for value in security_dependencies)
    statuses["security_status"] = {
        "status": "no_data"
        if not security_has_data
        else "partial_data"
        if not security_complete
        else "stale_cache"
        if not security_fresh
        else "available",
        "has_data": security_has_data,
        "is_complete": security_complete,
        "is_fresh": security_fresh,
        "depends_on": ["quote", "security_reference"],
    }
    if isinstance(security_status, dict):
        security_status["data_status"] = (
            "full_data" if security_complete and security_fresh else "partial_data"
        )
    completed_iso = now_iso()
    snapshot_id = f"{symbol}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')}"
    decision_inputs = {
        "quote": quote_payload,
        "intraday": (
            compact_intraday_context(results["intraday"])
            if "intraday" in results
            else None
        ),
        "historical_context": results.get("historical_context"),
        "security_status": security_status,
        "relative_strength": results.get("relative_strength"),
        "official_announcements": results.get("official_announcements"),
        "financials": results.get("financials"),
        "market_overview": results.get("market_overview"),
        "news": results.get("news"),
    }
    applicable_component_names = set(decision_inputs)
    if security["security_type"] in {"etf", "lof"}:
        applicable_component_names -= {"official_announcements", "financials"}
    component_names = {name: name for name in applicable_component_names}
    available_count = sum(
        bool(statuses.get(name, {}).get("has_data"))
        for name in component_names.values()
    )
    complete_count = sum(
        bool(statuses.get(name, {}).get("is_complete"))
        for name in component_names.values()
    )
    fresh_count = sum(
        bool(statuses.get(name, {}).get("is_fresh"))
        for name in component_names.values()
    )
    complete_fresh_count = sum(
        bool(statuses.get(name, {}).get("is_complete"))
        and bool(statuses.get(name, {}).get("is_fresh"))
        for name in component_names.values()
    )
    requested_count = len(applicable_component_names)
    recommended_follow_ups = decision_context_follow_up_tools(
        symbol, benchmark, statuses
    )
    market_cross_checks = (decision_inputs.get("market_overview") or {}).get(
        "market_cross_checks"
    )
    current_market_structure = (decision_inputs.get("market_overview") or {}).get(
        "current_market_structure"
    )
    return {
        "snapshot_id": snapshot_id,
        "symbol": symbol,
        "benchmark_identifier": benchmark,
        "snapshot_started_at": started_iso,
        "snapshot_completed_at": completed_iso,
        "market_time": ((quote_payload or {}).get("quote") or {}).get("quote_time"),
        "is_stale": not statuses.get("quote", {}).get("is_fresh", False),
        "stale_reason": None if statuses.get("quote", {}).get("is_fresh") else "quote_freshness_unverified",
        "snapshot_span_ms": int((perf_counter() - started_at) * 1000),
        "component_status": statuses,
        "available_component_count": available_count,
        "returned_component_count": sum(
            (name in results)
            or (
                name == "security_status"
                and any(key in results for key in ("quote", "security_reference"))
            )
            for name in component_names.values()
        ),
        "complete_component_count": complete_count,
        "fresh_component_count": fresh_count,
        "complete_fresh_component_count": complete_fresh_count,
        "component_count_scope": "Available means nonempty evidence, not completeness. Confirmed empty searches have no records. Fresh checks cache flags and session times for market components, not real-time delivery; report publication age is not cache age.",
        "requested_component_count": requested_count,
        "applicable_components": sorted(applicable_component_names),
        "recommended_follow_up_tools": recommended_follow_ups,
        "follow_up_note": (
            "Call only the listed read-only tools to refresh unavailable, partial, no-data or stale evidence. "
            "Unavailable means not returned within this request; empty results can be legitimate, and a retry is not guaranteed to supply new data."
            if recommended_follow_ups
            else None
        ),
        "market_cross_checks": market_cross_checks,
        "current_market_structure": current_market_structure,
        "decision_inputs": decision_inputs,
        "evidence_snapshot": build_evidence_snapshot(
            decision_inputs,
            statuses,
            snapshot_id=snapshot_id,
            symbol=symbol,
            benchmark=benchmark,
            captured_at=completed_iso,
        ),
        "excluded_components": {},
        "source": sorted(
            {
                str(source)
                for value in results.values()
                if isinstance(value, dict)
                for source in normalize_sources(value.get("source"))
            }
        ),
        "source_errors": errors,
        "queried_at": completed_iso,
        "data_status": (
            "full_data"
            if complete_fresh_count == requested_count and not errors
            else "partial_data"
        ),
        "note": "Evidence packet only. It contains facts, comparisons, timestamps, provenance, and missing-data reasons; GPT remains responsible for interpretation and judgement.",
    }


def default_benchmark_identifier(symbol: str) -> str:
    security = security_metadata(symbol)
    if security["security_type"] in {"etf", "lof"}:
        return "index:000300"
    return {
        "SSE": "index:000001",
        "SZSE": "index:399001",
        "BSE": "index:899050",
    }[security["exchange"]]


def day_range_position_pct(quote: dict[str, Any]) -> float | None:
    price = to_number(quote.get("price"))
    high = to_number(quote.get("high"))
    low = to_number(quote.get("low"))
    if price is None or high is None or low is None or high <= low:
        return None
    return round((price - low) / (high - low) * 100, 2)


def get_relative_strength_data(
    symbol: str,
    benchmark_symbol: str | None,
    peer_symbols: list[str] | None,
) -> dict[str, Any]:
    symbol = normalize_symbol(symbol)
    benchmark = (benchmark_symbol or default_benchmark_identifier(symbol)).strip()
    peers = peer_symbols or []
    requested = list(dict.fromkeys([symbol, benchmark, *peers]))
    if len(requested) > 20:
        raise HTTPException(
            status_code=400,
            detail="Target, benchmark, and peers support at most 20 identifiers.",
        )
    payload = get_batch_quote_data(requested)
    quotes = {
        item.get("identifier", item.get("symbol")): item for item in payload["results"]
    }
    target = quotes.get(symbol)
    if target is None:
        raise HTTPException(
            status_code=502,
            detail="The target quote was unavailable in the batch snapshot.",
        )
    benchmark_quote = quotes.get(benchmark)
    def finite_change(quote: dict[str, Any] | None) -> float | None:
        value = (quote or {}).get("change_pct")
        value = None if isinstance(value, bool) else to_number(value)
        return value if value is not None and isfinite(value) else None

    target_change = finite_change(target)
    benchmark_change = finite_change(benchmark_quote)
    target_time = target.get("market_time") or target.get("quote_time")
    benchmark_alignment = current_snapshot_time_alignment(
        target_time,
        {"benchmark": {"market_time": (benchmark_quote or {}).get("market_time") or (benchmark_quote or {}).get("quote_time")}},
        reference_label="target",
    )
    peer_quotes = [quotes[peer] for peer in peers if peer in quotes]
    peer_alignment = {
        peer: current_snapshot_time_alignment(
            target_time,
            {"peer": {"market_time": quotes.get(peer, {}).get("market_time") or quotes.get(peer, {}).get("quote_time")}},
            reference_label="target",
        )
        for peer in peers
    }
    peer_changes = [
        value
        for peer in dict.fromkeys(peers)
        if peer_alignment[peer]["status"] == "aligned"
        and (value := finite_change(quotes.get(peer))) is not None
    ]
    peer_average = (
        round(sum(peer_changes) / len(peer_changes), 3) if peer_changes else None
    )
    relative_to_benchmark = (
        round(target_change - benchmark_change, 3)
        if target_change is not None and benchmark_change is not None
        and benchmark_alignment["status"] == "aligned"
        else None
    )
    relative_to_peers = (
        round(target_change - peer_average, 3)
        if target_change is not None and peer_average is not None
        else None
    )
    missing_fields = list(payload.get("missing_fields") or [])
    if relative_to_benchmark is None:
        missing_fields.append("aligned_target_benchmark_change")
    if len(peer_changes) != len(set(peers)):
        missing_fields.append("aligned_peer_changes")
    errors = payload.get("errors", [])
    return {
        "symbol": symbol,
        "target": target,
        "benchmark_identifier": benchmark,
        "benchmark": benchmark_quote,
        "peer_count": len(peer_quotes),
        "comparable_peer_count": len(peer_changes),
        "peers": peer_quotes,
        "target_change_pct": target_change,
        "benchmark_change_pct": benchmark_change,
        "relative_to_benchmark_pct_points": relative_to_benchmark,
        "peer_average_change_pct": peer_average,
        "relative_to_peer_average_pct_points": relative_to_peers,
        "day_range_position_pct": day_range_position_pct(target),
        "relative_status": (
            "outperforming_benchmark"
            if relative_to_benchmark is not None and relative_to_benchmark > 0
            else "underperforming_benchmark"
            if relative_to_benchmark is not None and relative_to_benchmark < 0
            else "matching_or_unavailable"
        ),
        "market_time": payload.get("market_time"),
        "time_alignment": {"benchmark": benchmark_alignment, "peers": peer_alignment},
        "errors": errors,
        "missing_fields": list(dict.fromkeys(missing_fields)),
        "data_status": "partial_data" if missing_fields or errors or payload.get("data_status") in {"partial_data", "no_data"} else "full_data",
        "source": payload.get("source", []),
        "source_errors": payload.get("source_errors", []),
        "queried_at": now_iso(),
        "note": "Relative strength is the current percentage-point difference, not a prediction or trading recommendation.",
    }


def scan_intraday_anomalies_data(
    symbols: list[str],
    benchmark_symbol: str | None,
    change_pct_min: float,
    volume_ratio_min: float,
    turnover_rate_min: float,
    gap_pct_min: float,
    near_extreme_pct: float,
    relative_strength_min: float,
    include_untriggered: bool,
) -> dict[str, Any]:
    benchmark = benchmark_symbol.strip() if benchmark_symbol else None
    requested = list(dict.fromkeys([*symbols, *([benchmark] if benchmark else [])]))
    if not requested or len(requested) > 20:
        raise HTTPException(
            status_code=400,
            detail="symbols plus benchmark must contain 1 to 20 identifiers.",
        )
    thresholds = (
        change_pct_min,
        volume_ratio_min,
        turnover_rate_min,
        gap_pct_min,
        near_extreme_pct,
        relative_strength_min,
    )
    if any(value < 0 for value in thresholds):
        raise HTTPException(
            status_code=400,
            detail="Anomaly thresholds must be non-negative.",
        )
    payload = get_batch_quote_data(requested)
    quotes = {
        item.get("identifier", item.get("symbol")): item for item in payload["results"]
    }
    benchmark_quote = quotes.get(benchmark) if benchmark else None
    benchmark_change = (
        to_number(benchmark_quote.get("change_pct")) if benchmark_quote else None
    )
    results = []
    for identifier in symbols:
        quote = quotes.get(identifier)
        if quote is None:
            continue
        change_pct = to_number(quote.get("change_pct"))
        volume_ratio = to_number(quote.get("volume_ratio"))
        turnover_rate = to_number(quote.get("turnover_rate"))
        gap_pct = percentage_change(
            to_number(quote.get("open")),
            to_number(quote.get("previous_close")),
        )
        relative = (
            round(change_pct - benchmark_change, 3)
            if change_pct is not None and benchmark_change is not None
            else None
        )
        price = to_number(quote.get("price"))
        high = to_number(quote.get("high"))
        low = to_number(quote.get("low"))
        distance_to_high = (
            round((high - price) / high * 100, 3)
            if price is not None and high not in (None, 0)
            else None
        )
        distance_to_low = (
            round((price - low) / low * 100, 3)
            if price is not None and low not in (None, 0)
            else None
        )
        triggers: list[dict[str, Any]] = []

        def add_trigger(
            condition: bool,
            trigger_type: str,
            value: Any,
            threshold: Any,
        ) -> None:
            if condition:
                triggers.append(
                    {"type": trigger_type, "value": value, "threshold": threshold}
                )

        add_trigger(
            change_pct is not None and abs(change_pct) >= change_pct_min,
            "large_daily_move",
            change_pct,
            change_pct_min,
        )
        add_trigger(
            volume_ratio is not None and volume_ratio >= volume_ratio_min,
            "high_daily_volume_ratio",
            volume_ratio,
            volume_ratio_min,
        )
        add_trigger(
            turnover_rate is not None and turnover_rate >= turnover_rate_min,
            "high_turnover_rate",
            turnover_rate,
            turnover_rate_min,
        )
        add_trigger(
            gap_pct is not None and abs(gap_pct) >= gap_pct_min,
            "opening_gap",
            gap_pct,
            gap_pct_min,
        )
        add_trigger(
            distance_to_high is not None and distance_to_high <= near_extreme_pct,
            "near_intraday_high",
            distance_to_high,
            near_extreme_pct,
        )
        add_trigger(
            distance_to_low is not None and distance_to_low <= near_extreme_pct,
            "near_intraday_low",
            distance_to_low,
            near_extreme_pct,
        )
        add_trigger(
            relative is not None and abs(relative) >= relative_strength_min,
            "benchmark_relative_move",
            relative,
            relative_strength_min,
        )
        if triggers or include_untriggered:
            results.append(
                {
                    "identifier": identifier,
                    "symbol": quote.get("symbol"),
                    "name": quote.get("name"),
                    "change_pct": change_pct,
                    "volume_ratio": volume_ratio,
                    "turnover_rate": turnover_rate,
                    "opening_gap_pct": gap_pct,
                    "relative_to_benchmark_pct_points": relative,
                    "day_range_position_pct": day_range_position_pct(quote),
                    "trigger_count": len(triggers),
                    "triggers": triggers,
                }
            )
    results.sort(
        key=lambda item: (
            item["trigger_count"],
            abs(item.get("change_pct") or 0),
        ),
        reverse=True,
    )
    return {
        "requested_count": len(symbols),
        "evaluated_count": len([symbol for symbol in symbols if symbol in quotes]),
        "triggered_count": len([item for item in results if item["trigger_count"] > 0]),
        "benchmark_identifier": benchmark,
        "benchmark": benchmark_quote,
        "thresholds": {
            "change_pct_min": change_pct_min,
            "volume_ratio_min": volume_ratio_min,
            "turnover_rate_min": turnover_rate_min,
            "gap_pct_min": gap_pct_min,
            "near_extreme_pct": near_extreme_pct,
            "relative_strength_min": relative_strength_min,
        },
        "results": results,
        "market_time": payload.get("market_time"),
        "source": payload.get("source", []),
        "source_errors": payload.get("source_errors", []),
        "queried_at": now_iso(),
        "note": "Triggers are caller-controlled mechanical conditions. Daily volume ratio is not a five-minute volume surge signal.",
    }


def get_eastmoney_indices() -> list[dict[str, Any]]:
    index_query = urlencode(
        {
            "fltt": 2,
            "invt": 2,
            "fields": "f12,f14,f2,f3,f4,f5,f6,f15,f16,f17,f18,f124",
            "secids": INDEX_SECIDS,
        }
    )
    index_payload = read_public_json(
        f"https://push2.eastmoney.com/api/qt/ulist.np/get?{index_query}",
        "https://quote.eastmoney.com/",
    )
    index_rows = ((index_payload.get("data") or {}).get("diff")) or []
    if not index_rows:
        raise HTTPException(
            status_code=502, detail="Eastmoney returned no major-index rows."
        )
    return [
        enrich_index_identity(
            {
                "symbol": clean_value(row.get("f12")),
                "name": clean_value(row.get("f14")),
                "price": to_number(row.get("f2")),
                "change_pct": to_number(row.get("f3")),
                "change": to_number(row.get("f4")),
                "open": to_number(row.get("f17")),
                "high": to_number(row.get("f15")),
                "low": to_number(row.get("f16")),
                "previous_close": to_number(row.get("f18")),
                "turnover": to_number(row.get("f6")),
                "source_updated_at": format_unix_market_time(row.get("f124")),
                "market_time": market_time_from_source_update(
                    format_unix_market_time(row.get("f124"))
                ),
            }
        )
        for row in index_rows
    ]


def get_tencent_indices() -> list[dict[str, Any]]:
    try:
        text = read_market_text(
            f"https://qt.gtimg.cn/q={TENCENT_INDEX_CODES}",
            "https://stockapp.finance.qq.com/",
        )
    except OSError as exc:
        raise HTTPException(
            status_code=502, detail=f"Failed to fetch Tencent indices: {exc}"
        ) from exc
    indices = []
    for match in re.finditer(r'v_\w+="([^"]*)"', text):
        values = match.group(1).split("~")
        if len(values) < 33:
            continue
        indices.append(
            enrich_index_identity(
                {
                    "symbol": clean_value(values[2]),
                    "name": clean_value(values[1]),
                    "price": to_number(values[3]),
                    "change_pct": to_number(values[32]),
                    "change": to_number(values[31]),
                    "open": to_number(values[5]),
                    "high": to_number(values[33]) if len(values) > 33 else None,
                    "low": to_number(values[34]) if len(values) > 34 else None,
                    "previous_close": to_number(values[4]),
                    "source_updated_at": format_market_time(values[30]),
                    "market_time": market_time_from_source_update(
                        format_market_time(values[30])
                    ),
                }
            )
        )
    if not indices:
        raise HTTPException(
            status_code=502, detail="Unexpected Tencent index response."
        )
    return indices


def get_sina_indices() -> list[dict[str, Any]]:
    try:
        text = read_market_text(
            "https://hq.sinajs.cn/list=s_sh000001,s_sz399001,s_sz399006",
            "https://finance.sina.com.cn/",
        )
    except OSError as exc:
        raise HTTPException(
            status_code=502, detail=f"Failed to fetch Sina indices: {exc}"
        ) from exc
    indices = []
    for match in re.finditer(r'var hq_str_s_(?:sh|sz)(\d+)="([^"]*)";', text):
        values = match.group(2).split(",")
        if len(values) < 4 or not values[0]:
            continue
        indices.append(
            enrich_index_identity(
                {
                    "symbol": match.group(1),
                    "name": clean_value(values[0]),
                    "price": to_number(values[1]),
                    "change": to_number(values[2]),
                    "change_pct": to_number(values[3]),
                    "open": None,
                    "high": None,
                    "low": None,
                    "previous_close": None,
                    "market_time": None,
                }
            )
        )
    if not indices:
        raise HTTPException(status_code=502, detail="Unexpected Sina index response.")
    return indices


def _to_int(value: Any) -> int | None:
    number = to_number(value)
    return int(number) if number is not None else None


def get_eastmoney_sector_boards(
    sector_type: str, candidate_limit: int = 500
) -> list[dict[str, Any]]:
    if sector_type not in SECTOR_TYPE_CONFIG:
        raise HTTPException(
            status_code=400, detail="sector_type must be industry or concept."
        )
    query = urlencode(
        {
            "pn": 1,
            "pz": max(30, min(candidate_limit, 500)),
            "po": 1,
            "np": 1,
            "fltt": 2,
            "invt": 2,
            "fid": "f3",
            "fs": SECTOR_TYPE_CONFIG[sector_type],
            "fields": "f12,f14,f2,f3,f4,f5,f6,f15,f16,f17,f18,f22,f104,f105,f128,f136,f140",
        }
    )
    errors = []
    futures = {
        PUBLIC_SOURCE_EXECUTOR.submit(
            read_public_json,
            f"https://{host}/api/qt/clist/get?{query}",
            "https://quote.eastmoney.com/",
            3,
            2,
        ): host
        for host in (
            "push2.eastmoney.com",
            "push2delay.eastmoney.com",
            "82.push2.eastmoney.com",
        )
    }
    for future in as_completed(futures):
        host = futures[future]
        try:
            payload = future.result()
            rows = ((payload.get("data") or {}).get("diff")) or []
            if not rows:
                raise HTTPException(
                    status_code=502,
                    detail=f"{host} returned no industry-board rows.",
                )
            boards = []
            for row in rows:
                name = clean_value(row.get("f14"))
                if not name:
                    continue
                metadata = (
                    industry_name_metadata(name) if sector_type == "industry" else {}
                )
                rise_count = _to_int(row.get("f104"))
                fall_count = _to_int(row.get("f105"))
                leader_symbol = clean_value(row.get("f140"))
                leader_name = clean_value(row.get("f128"))
                top_constituents = []
                if leader_symbol not in (None, "-") and leader_name not in (None, "-"):
                    top_constituents.append(
                        {
                            "symbol": str(leader_symbol).zfill(6),
                            "name": leader_name,
                            "change_pct": to_number(row.get("f136")),
                            "criterion": "highest_change_pct_reported_by_source",
                        }
                    )
                boards.append(
                    {
                        "symbol": clean_value(row.get("f12")),
                        "name": name,
                        "sector_type": sector_type,
                        "level": INDUSTRY_LEVEL_RANK.get(
                            metadata.get("industry_level")
                        ),
                        **metadata,
                        "price": to_number(row.get("f2")),
                        "current": to_number(row.get("f2")),
                        "change_pct": to_number(row.get("f3")),
                        "change": to_number(row.get("f4")),
                        "turnover": to_number(row.get("f6")),
                        "rise_count": rise_count,
                        "fall_count": fall_count,
                        "flat_count": None,
                        "rise_ratio": (
                            round(rise_count / (rise_count + fall_count), 4)
                            if rise_count is not None
                            and fall_count is not None
                            and rise_count + fall_count
                            else None
                        ),
                        "rise_ratio_scope": "rising_vs_falling_constituents_only; flat count unavailable",
                        "limit_up_count": None,
                        "momentum_5m": None,
                        "momentum_15m": None,
                        "momentum_30m": None,
                        "momentum_status": "unavailable_from_current_public_snapshot",
                        "source_speed": to_number(row.get("f22")),
                        "high": to_number(row.get("f15")),
                        "low": to_number(row.get("f16")),
                        "open": to_number(row.get("f17")),
                        "previous_close": to_number(row.get("f18")),
                        "top_constituents": top_constituents,
                    }
                )
            if boards:
                for pending in futures:
                    if pending is future:
                        continue
                    pending.add_done_callback(consume_background_future)
                    pending.cancel()
                return boards
            errors.append(f"{host}: no usable industry-board rows")
        except HTTPException as exc:
            errors.append(f"{host}: {exc.detail}")
    raise HTTPException(status_code=502, detail="; ".join(errors))


def get_eastmoney_industry_boards(limit: int) -> list[dict[str, Any]]:
    boards = get_eastmoney_sector_boards("industry", max(limit * 4, 100))
    return deduplicate_industry_boards(boards, limit)


def industry_name_metadata(name: Any) -> dict[str, str | None]:
    text = str(name).strip() if name else ""
    match = INDUSTRY_LEVEL_PATTERN.fullmatch(text)
    if not match:
        return {"industry_name": text or None, "industry_level": None}
    return {
        "industry_name": match.group("industry_name"),
        "industry_level": match.group("industry_level"),
    }


def deduplicate_industry_boards(
    boards: list[dict[str, Any]], limit: int
) -> list[dict[str, Any]]:
    selected: dict[str, dict[str, Any]] = {}
    for board in boards:
        industry_name = str(board.get("industry_name") or board.get("name") or "")
        existing = selected.get(industry_name)
        if existing is None:
            selected[industry_name] = board
            continue

        current_rank = INDUSTRY_LEVEL_RANK.get(board.get("industry_level"), 99)
        existing_rank = INDUSTRY_LEVEL_RANK.get(existing.get("industry_level"), 99)
        if current_rank < existing_rank:
            selected[industry_name] = board
        elif current_rank == existing_rank:
            current_change = board.get("change_pct")
            existing_change = existing.get("change_pct")
            if (current_change if current_change is not None else float("-inf")) > (
                existing_change if existing_change is not None else float("-inf")
            ):
                selected[industry_name] = board

    return sorted(
        selected.values(),
        key=lambda item: (
            item.get("change_pct")
            if item.get("change_pct") is not None
            else float("-inf")
        ),
        reverse=True,
    )[:limit]


def select_industry_level_boards(
    boards: list[dict[str, Any]], requested_level: str
) -> tuple[list[dict[str, Any]], str]:
    if requested_level == "all":
        return boards, "all_provider_industry_levels"
    expected = int(requested_level)
    exact = [board for board in boards if board.get("level") == expected]
    unlabeled = [board for board in boards if board.get("level") is None]
    if unlabeled:
        selected = []
        for board in [*exact, *unlabeled]:
            item = deepcopy(board)
            item["level_match_status"] = (
                "requested_level_exact"
                if board.get("level") == expected
                else "provider_level_unlabeled_included_for_coverage"
            )
            selected.append(item)
        selected.sort(
            key=lambda item: (
                item.get("change_pct")
                if item.get("change_pct") is not None
                else float("-inf")
            ),
            reverse=True,
        )
        return selected, "partial_level_metadata_unlabeled_boards_included"
    return exact, "requested_level_exact"


def get_calculated_industry_boards(limit: int) -> list[dict[str, Any]]:
    data = get_all_realtime_quotes()
    industry_column = next(
        (
            column
            for column in ("所属行业", "所处行业", "行业")
            if column in data.columns
        ),
        None,
    )
    if not industry_column or "涨跌幅" not in data.columns:
        raise HTTPException(
            status_code=502, detail="Realtime quotes did not include industry data."
        )

    grouped: dict[str, list[float]] = {}
    for _, row in data.iterrows():
        industry = clean_value(row.get(industry_column))
        change_pct = to_number(row.get("涨跌幅"))
        if industry and change_pct is not None:
            grouped.setdefault(str(industry), []).append(change_pct)
    boards = [
        {
            "name": name,
            "sector_type": "industry",
            "level": None,
            "industry_name": name,
            "industry_level": None,
            "change_pct": round(sum(changes) / len(changes), 2),
            "average_change_pct": round(sum(changes) / len(changes), 2),
            "stock_count": len(changes),
        }
        for name, changes in grouped.items()
    ]
    boards.sort(key=lambda item: item["change_pct"], reverse=True)
    if not boards:
        raise HTTPException(
            status_code=502, detail="Realtime quotes produced no industry-board data."
        )
    return boards[:limit]


def get_eastmoney_market_quotes() -> list[dict[str, Any]]:
    page_size = 100
    hosts = (
        "push2.eastmoney.com",
        "push2delay.eastmoney.com",
        "82.push2.eastmoney.com",
    )

    def fetch_page(host: str, page: int) -> tuple[int, dict[str, Any]]:
        query = urlencode(
            {
                "pn": page,
                "pz": page_size,
                "po": 1,
                "np": 1,
                "fltt": 2,
                "invt": 2,
                "fid": "f3",
                "fs": MARKET_QUOTE_FS,
                "fields": MARKET_QUOTE_FIELDS,
            }
        )
        return (
            page,
            read_public_json_pooled(
                f"https://{host}/api/qt/clist/get?{query}",
                "https://quote.eastmoney.com/",
            ),
        )

    errors = []
    for host in hosts:
        try:
            _, first_payload = fetch_page(host, 1)
            first_data = first_payload.get("data") or {}
            first_rows = first_data.get("diff") or []
            if not first_rows:
                raise HTTPException(
                    status_code=502, detail=f"{host} returned no stock rows."
                )
            total = _to_int(first_data.get("total")) or len(first_rows)
            page_count = ceil(total / page_size)
            pages: dict[int, list[dict[str, Any]]] = {1: first_rows}
            if page_count > 1:
                fallback_hosts = (
                    host,
                    *(candidate for candidate in hosts if candidate != host),
                )

                def fetch_page_with_fallback(
                    page: int,
                ) -> tuple[int, list[dict[str, Any]]]:
                    page_errors = []
                    for candidate_host in fallback_hosts:
                        try:
                            _, payload = fetch_page(candidate_host, page)
                            rows = ((payload.get("data") or {}).get("diff")) or []
                            if not rows:
                                raise HTTPException(
                                    status_code=502,
                                    detail=f"{candidate_host} returned no stock rows for page {page}.",
                                )
                            return page, rows
                        except HTTPException as exc:
                            page_errors.append(f"{candidate_host}: {exc.detail}")
                    raise HTTPException(
                        status_code=502,
                        detail=f"page {page} failed on every Eastmoney host: {'; '.join(page_errors)}",
                    )

                with ThreadPoolExecutor(max_workers=16) as executor:
                    futures = [
                        executor.submit(fetch_page_with_fallback, page)
                        for page in range(2, page_count + 1)
                    ]
                    for future in as_completed(futures):
                        page, rows = future.result()
                        pages[page] = rows

            raw_rows = [row for page in range(1, page_count + 1) for row in pages[page]]
            if len(raw_rows) < total:
                raise HTTPException(
                    status_code=502,
                    detail=f"{host} returned {len(raw_rows)} of {total} expected stock rows.",
                )
            return [
                {
                    "symbol": str(row.get("f12") or "").zfill(6),
                    "name": clean_value(row.get("f14")),
                    "price": to_number(row.get("f2")),
                    "change_pct": to_number(row.get("f3")),
                    "volume": to_number(row.get("f5")),
                    "turnover": to_number(row.get("f6")),
                    "turnover_rate": to_number(row.get("f8")),
                    "high": to_number(row.get("f15")),
                    "low": to_number(row.get("f16")),
                    "open": to_number(row.get("f17")),
                    "previous_close": to_number(row.get("f18")),
                    "total_market_value": to_number(row.get("f20")),
                    "source_updated_at": format_unix_market_time(row.get("f124")),
                    "market_time": market_time_from_source_update(
                        format_unix_market_time(row.get("f124"))
                    ),
                }
                for row in raw_rows
                if row.get("f12") and row.get("f14")
            ]
        except HTTPException as exc:
            errors.append(f"{host}: {exc.detail}")
    raise HTTPException(status_code=502, detail="; ".join(errors))


def load_all_market_quote_snapshot() -> dict[str, Any]:
    source_errors = []
    try:
        rows = get_eastmoney_market_quotes()
        source = ["eastmoney_all_a_share_snapshot"]
        data_status = "full_data"
    except HTTPException as exc:
        source_errors.append(f"eastmoney_all_a_share_snapshot: {exc.detail}")
        try:
            sina = get_sina_market_quotes()
            rows = sina["rows"]
            source_errors.extend(sina.get("source_errors") or [])
        except HTTPException as fallback_exc:
            raise HTTPException(
                status_code=502,
                detail=(
                    f"{source_errors[0]}; sina_all_a_share_snapshot: "
                    f"{fallback_exc.detail}"
                ),
            ) from fallback_exc
        source = ["sina_all_a_share_snapshot"]
        data_status = "partial_data"
    if not rows:
        raise HTTPException(
            status_code=502, detail="All-market quote snapshot returned no rows."
        )
    market_times = sorted(row["market_time"] for row in rows if row.get("market_time"))
    return {
        "rows": rows,
        "row_count": len(rows),
        "source": source,
        "source_errors": source_errors,
        "market_time": market_times[-1] if market_times else None,
        "timestamp_coverage_count": len(market_times),
        "promotion_time_status": (
            "source_timestamp_available"
            if market_times
            else "descriptive_only_source_timestamp_unavailable"
        ),
        "queried_at": now_iso(),
        "data_status": data_status,
    }


def get_cached_all_market_quote_snapshot() -> dict[str, Any]:
    return get_cached_component_with_stale(
        cache_key("all_market_quote_snapshot", {}),
        15,
        300,
        load_all_market_quote_snapshot,
        inflight_wait_timeout_seconds=12,
    )


def get_sina_market_quotes() -> dict[str, Any]:
    count_url = (
        "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
        "Market_Center.getHQNodeStockCount?node=hs_a"
    )
    try:
        count_text = read_market_text(
            count_url,
            "https://vip.stock.finance.sina.com.cn/",
            timeout=3,
        )
    except OSError as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Failed to fetch Sina market count: {exc}",
        ) from exc
    match = re.search(r"\d+", count_text)
    if match is None:
        raise HTTPException(
            status_code=502, detail="Unexpected Sina market-count response."
        )

    expected_count = int(match.group(0))
    page_size = 100
    page_count = ceil(expected_count / page_size)

    def fetch_page(page: int) -> tuple[int, list[dict[str, Any]]]:
        query = urlencode(
            {
                "page": page,
                "num": page_size,
                "sort": "changepercent",
                "asc": 0,
                "node": "hs_a",
                "symbol": "",
                "_s_r_a": "page",
            }
        )
        payload = read_public_json_pooled(
            "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
            f"Market_Center.getHQNodeData?{query}",
            "https://vip.stock.finance.sina.com.cn/",
        )
        if not isinstance(payload, list):
            raise HTTPException(
                status_code=502,
                detail=f"Unexpected Sina market page {page} response.",
            )
        return page, payload

    executor = ThreadPoolExecutor(max_workers=20)
    futures = {
        executor.submit(fetch_page, page): page for page in range(1, page_count + 1)
    }
    done, pending = wait(futures, timeout=5)
    pages: dict[int, list[dict[str, Any]]] = {}
    errors: list[str] = []
    for future in done:
        page = futures[future]
        try:
            page_number, rows = future.result()
            pages[page_number] = rows
        except (HTTPException, OSError, ValueError, TypeError) as exc:
            detail = exc.detail if isinstance(exc, HTTPException) else str(exc)
            errors.append(f"sina page {page}: {detail}")
    for future in pending:
        future.cancel()
        errors.append(
            f"sina page {futures[future]}: request exceeded the 5 second budget"
        )
    executor.shutdown(wait=False, cancel_futures=True)

    raw_rows = [row for page in sorted(pages) for row in pages[page]]
    minimum_acceptable_rows = ceil(expected_count * 0.8)
    if len(raw_rows) < minimum_acceptable_rows:
        raise HTTPException(
            status_code=502,
            detail=(
                f"Sina returned only {len(raw_rows)} of about {expected_count} market rows; "
                + "; ".join(errors)
            ),
        )

    rows = [
        {
            "symbol": str(row.get("code") or "").zfill(6),
            "name": clean_value(row.get("name")),
            "price": to_number(row.get("trade")),
            "change_pct": to_number(row.get("changepercent")),
            "volume": (
                to_number(row.get("volume")) / 100
                if to_number(row.get("volume")) is not None
                else None
            ),
            "turnover": to_number(row.get("amount")),
            "turnover_rate": to_number(row.get("turnoverratio")),
            "high": to_number(row.get("high")),
            "low": to_number(row.get("low")),
            "open": to_number(row.get("open")),
            "previous_close": to_number(row.get("settlement")),
            "total_market_value": (
                to_number(row.get("mktcap")) * 10_000
                if to_number(row.get("mktcap")) is not None
                else None
            ),
            "market_time": None,
        }
        for row in raw_rows
        if row.get("code") and row.get("name")
    ]
    return {
        "rows": rows,
        "expected_count": expected_count,
        "returned_count": len(rows),
        "coverage_status": "complete"
        if not errors and len(raw_rows) >= expected_count
        else "partial",
        "source_errors": errors,
    }


def exchange_for_symbol(symbol: str) -> str | None:
    if symbol.startswith("6"):
        return "SSE"
    if symbol.startswith(("0", "2", "3")):
        return "SZSE"
    if symbol.startswith(("4", "8", "9")):
        return "BSE"
    return None


def is_st_security(name: Any) -> bool:
    normalized = str(name or "").strip().upper().lstrip("*")
    return normalized.startswith("ST")


def price_limit_pct(symbol: str, is_st: bool) -> float:
    if is_st:
        return 5.0
    if symbol.startswith(("300", "301", "688", "689")):
        return 20.0
    if exchange_for_symbol(symbol) == "BSE":
        return 30.0
    return 10.0


def empty_breadth_counts() -> dict[str, Any]:
    return {
        "stock_count": 0,
        "rise_count": 0,
        "fall_count": 0,
        "flat_count": 0,
        "rise_over_3_count": 0,
        "rise_over_5_count": 0,
        "rise_over_7_count": 0,
        "fall_over_3_count": 0,
        "fall_over_5_count": 0,
        "fall_over_7_count": 0,
        "limit_up_count": 0,
        "limit_down_count": 0,
        "open_board_count": 0,
        "consecutive_limit_up_count": None,
        "st_limit_up_count": 0,
        "st_limit_down_count": 0,
    }


def add_breadth_row(counts: dict[str, Any], row: dict[str, Any]) -> None:
    change_pct = row.get("change_pct")
    if change_pct is None:
        return
    counts["stock_count"] += 1
    if change_pct > 0:
        counts["rise_count"] += 1
    elif change_pct < 0:
        counts["fall_count"] += 1
    else:
        counts["flat_count"] += 1
    for threshold in (3, 5, 7):
        if change_pct > threshold:
            counts[f"rise_over_{threshold}_count"] += 1
        elif change_pct < -threshold:
            counts[f"fall_over_{threshold}_count"] += 1

    symbol = str(row["symbol"])
    is_st = is_st_security(row.get("name"))
    limit_pct = price_limit_pct(symbol, is_st)
    at_limit_up = change_pct >= limit_pct - 0.15
    at_limit_down = change_pct <= -limit_pct + 0.15
    if at_limit_up:
        counts["limit_up_count"] += 1
        if is_st:
            counts["st_limit_up_count"] += 1
    if at_limit_down:
        counts["limit_down_count"] += 1
        if is_st:
            counts["st_limit_down_count"] += 1

    previous_close = row.get("previous_close")
    high = row.get("high")
    if previous_close and high:
        high_change_pct = (high - previous_close) / previous_close * 100
        if high_change_pct >= limit_pct - 0.15 and not at_limit_up:
            counts["open_board_count"] += 1


def calculate_market_breadth(rows: list[dict[str, Any]]) -> dict[str, Any]:
    all_market = empty_breadth_counts()
    by_exchange = {
        exchange: empty_breadth_counts() for exchange in ("SSE", "SZSE", "BSE")
    }
    for row in rows:
        exchange = exchange_for_symbol(str(row.get("symbol") or ""))
        name = str(row.get("name") or "")
        if not exchange or "退" in name or row.get("price") is None:
            continue
        add_breadth_row(all_market, row)
        add_breadth_row(by_exchange[exchange], row)
    return {
        "scope": "Ordinary A shares only; excludes ETFs, funds, B shares, delisting-arrangement securities, and rows without a current price.",
        "all_market": all_market,
        "by_exchange": by_exchange,
        "consecutive_limit_up_status": "unavailable_without_a_historical_limit-up_pool",
    }


def parse_market_datetime(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        result = datetime.fromisoformat(str(value))
    except ValueError:
        return None
    return (
        result.replace(tzinfo=MARKET_TIMEZONE)
        if result.tzinfo is None
        else result.astimezone(MARKET_TIMEZONE)
    )


def parse_calendar_date(value: str, field: str) -> date:
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except (TypeError, ValueError) as exc:
        raise HTTPException(
            status_code=400, detail=f"{field} must use YYYY-MM-DD format."
        ) from exc


def a_share_calendar_day(day: date) -> dict[str, Any]:
    if day.year not in A_SHARE_SUPPORTED_CALENDAR_YEARS:
        status, kind, closure = None, "calendar_year_not_loaded", None
    elif day.weekday() >= 5:
        status, kind, closure = False, "closed_weekend", "Weekend"
    elif day in A_SHARE_2026_HOLIDAYS:
        status, kind, closure = (
            False,
            "closed_official_holiday",
            A_SHARE_2026_HOLIDAYS[day],
        )
    else:
        status, kind, closure = True, "full_day", None
    sessions = []
    if status:
        sessions = [
            {"phase": "opening_call_auction", "start": "09:15", "end": "09:25"},
            {"phase": "continuous_trading", "start": "09:30", "end": "11:30"},
            {"phase": "continuous_trading", "start": "13:00", "end": "14:57"},
            {"phase": "closing_call_auction", "start": "14:57", "end": "15:00"},
        ]
    return {
        "date": day.isoformat(),
        "weekday": day.strftime("%A"),
        "is_trading_day": status,
        "session_type": kind,
        "closure_name": closure,
        "sessions": sessions,
    }


def is_confirmed_a_share_trading_day(day: date) -> bool | None:
    return a_share_calendar_day(day)["is_trading_day"]


def nearest_confirmed_trading_day(day: date, direction: int) -> str | None:
    for _ in range(370):
        day += timedelta(days=direction)
        status = is_confirmed_a_share_trading_day(day)
        if status is True:
            return day.isoformat()
        if status is None:
            return None
    return None


def get_a_share_trading_calendar_data(
    start_date: str | None, end_date: str | None, detail_level: str
) -> dict[str, Any]:
    today = datetime.now(MARKET_TIMEZONE).date()
    start = (
        parse_calendar_date(start_date, "start_date")
        if start_date
        else today - timedelta(days=7)
    )
    end = (
        parse_calendar_date(end_date, "end_date")
        if end_date
        else today + timedelta(days=14)
    )
    if end < start or (end - start).days > 366:
        raise HTTPException(
            status_code=400,
            detail="Calendar range must be ordered and no longer than 366 days.",
        )
    items = [
        a_share_calendar_day(start + timedelta(days=i))
        for i in range((end - start).days + 1)
    ]
    unsupported = sorted(
        {int(item["date"][:4]) for item in items if item["is_trading_day"] is None}
    )
    if detail_level == "summary":
        items = [
            {
                key: item[key]
                for key in (
                    "date",
                    "weekday",
                    "is_trading_day",
                    "session_type",
                    "closure_name",
                )
            }
            for item in items
        ]
    return {
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "calendar_revision": A_SHARE_CALENDAR_REVISION,
        "supported_years": sorted(A_SHARE_SUPPORTED_CALENDAR_YEARS),
        "unsupported_years": unsupported,
        "trading_day_count": sum(item["is_trading_day"] is True for item in items),
        "closed_day_count": sum(item["is_trading_day"] is False for item in items),
        "items": items,
        "previous_trading_day_before_range": nearest_confirmed_trading_day(start, -1),
        "next_trading_day_after_range": nearest_confirmed_trading_day(end, 1),
        "source": ["sse_official_closure_schedule", "sse_official_trading_rules"],
        "source_urls": A_SHARE_CALENDAR_SOURCES,
        "source_updated_at": "2025-12-22",
        "source_errors": [],
        "data_status": "partial_data" if unsupported else "full_data",
        "detail_level": detail_level,
        "queried_at": now_iso(),
        "note": "Exchange calendar only; it does not establish an individual security suspension. Unsupported years remain unknown.",
    }


def market_status_at(now: datetime | None = None) -> str:
    now = now or datetime.now(MARKET_TIMEZONE)
    if now.tzinfo is not None:
        now = now.astimezone(MARKET_TIMEZONE)
    trading_day = is_confirmed_a_share_trading_day(now.date())
    if trading_day is None:
        return "unknown"
    if trading_day is False:
        return "closed"
    minute = now.hour * 60 + now.minute
    if minute < 9 * 60 + 30:
        return "pre_open"
    if 9 * 60 + 30 <= minute < 11 * 60 + 30 or 13 * 60 <= minute < 15 * 60:
        return "open"
    if 11 * 60 + 30 <= minute < 13 * 60:
        return "lunch_break"
    return "closed"


def trading_minutes_elapsed(market_time: str | None) -> int | None:
    timestamp = parse_market_datetime(market_time)
    if timestamp is None:
        return None
    minute = timestamp.hour * 60 + timestamp.minute
    if minute < 9 * 60 + 30:
        return 0
    if minute <= 11 * 60 + 30:
        return minute - (9 * 60 + 30)
    if minute < 13 * 60:
        return 120
    if minute <= 15 * 60:
        return 120 + minute - (13 * 60)
    return 240


def market_turnover_summary(
    rows: list[dict[str, Any]], market_time: str | None
) -> dict[str, Any]:
    eligible_rows = [
        row
        for row in rows
        if exchange_for_symbol(str(row.get("symbol") or ""))
        and "退" not in str(row.get("name") or "")
        and row.get("turnover") is not None
    ]
    by_exchange = {
        exchange: sum(
            row["turnover"]
            for row in eligible_rows
            if exchange_for_symbol(str(row["symbol"])) == exchange
        )
        for exchange in ("SSE", "SZSE", "BSE")
    }
    current = sum(row["turnover"] for row in eligible_rows)
    elapsed = trading_minutes_elapsed(market_time)
    estimated = (
        round(current / elapsed * 240, 2)
        if elapsed and 0 < elapsed < 240
        else current
        if elapsed == 240
        else None
    )
    top_rows = sorted(eligible_rows, key=lambda item: item["turnover"], reverse=True)[
        :10
    ]
    return {
        "current": current,
        "unit": "CNY",
        "previous_trade_day_same_time": None,
        "change": None,
        "change_pct": None,
        "comparison_status": "unavailable_without_a_reliable_prior-day_market-wide_intraday_series",
        "estimated_full_day": estimated,
        "estimated_full_day_status": "mechanical_elapsed-time_extrapolation"
        if estimated is not None
        else "unavailable_before_open",
        "by_exchange": by_exchange,
        "top_turnover_securities": [
            {
                "symbol": row["symbol"],
                "name": row["name"],
                "price": row["price"],
                "change_pct": row["change_pct"],
                "turnover": row["turnover"],
                "exchange": exchange_for_symbol(str(row["symbol"])),
            }
            for row in top_rows
        ],
        "scope": "Ordinary A shares only; this public all-market source does not include exchange-traded funds in the ranking.",
    }


LIMIT_POOL_CONFIG = {
    "limit_up": ("getTopicZTPool", "fbt:asc"),
    "open_board": ("getTopicZBPool", "fbt:asc"),
    "limit_down": ("getTopicDTPool", "fund:asc"),
}


def eastmoney_pool_price(value: Any) -> float | None:
    number = to_number(value)
    return round(number / 1000, 3) if number is not None else None


def format_pool_time(trade_date: str, value: Any) -> str | None:
    if value in (None, "", 0, "0"):
        return None
    digits = re.sub(r"\D", "", str(value)).zfill(6)[-6:]
    if not re.fullmatch(r"\d{6}", digits):
        return None
    try:
        timestamp = datetime.strptime(f"{trade_date}{digits}", "%Y%m%d%H%M%S").replace(
            tzinfo=MARKET_TIMEZONE
        )
    except ValueError:
        return None
    return timestamp.isoformat()


def fetch_eastmoney_limit_pool(pool_type: str, trade_date: str) -> dict[str, Any]:
    endpoint, sort = LIMIT_POOL_CONFIG[pool_type]
    query = urlencode(
        {
            "ut": "7eea3edcaed734bea9cbfc24409ed989",
            "dpt": "wz.ztzt",
            "Pageindex": 0,
            "pagesize": 200,
            "sort": sort,
            "date": trade_date,
        }
    )
    payload = read_public_json(
        f"https://push2ex.eastmoney.com/{endpoint}?{query}",
        "https://quote.eastmoney.com/ztb/",
        timeout=5,
        attempts=1,
    )
    data = payload.get("data") or {}
    qdate = str(data.get("qdate") or "")
    if not re.fullmatch(r"\d{8}", qdate):
        raise HTTPException(
            status_code=404, detail=f"No {pool_type} pool for {trade_date}."
        )
    return {
        "pool_type": pool_type,
        "trade_date": qdate,
        "source_count": _to_int(data.get("tc")),
        "rows": data.get("pool") or [],
    }


def parse_limit_pool_item(
    pool_type: str, row: dict[str, Any], trade_date: str
) -> dict[str, Any] | None:
    symbol = str(row.get("c") or "").zfill(6)
    if not SYMBOL_PATTERN.fullmatch(symbol):
        return None
    common = {
        "symbol": symbol,
        "name": clean_value(row.get("n")),
        "exchange": exchange_for_symbol(symbol),
        "pool_type": pool_type,
        "price": eastmoney_pool_price(row.get("p")),
        "change_pct": to_number(row.get("zdp")),
        "turnover": to_number(row.get("amount")),
        "turnover_unit": "CNY",
        "circulating_market_value": to_number(row.get("ltsz")),
        "turnover_rate": to_number(row.get("hs")),
        "industry": clean_value(row.get("hybk")),
    }
    if pool_type == "limit_up":
        recent_stats = row.get("zttj") if isinstance(row.get("zttj"), dict) else {}
        return {
            **common,
            "consecutive_limit_up": _to_int(row.get("lbc")),
            "recent_limit_up_days": _to_int(recent_stats.get("days")),
            "recent_limit_up_count": _to_int(recent_stats.get("ct")),
            "first_seal_time": format_pool_time(trade_date, row.get("fbt")),
            "last_seal_time": format_pool_time(trade_date, row.get("lbt")),
            "seal_fund": to_number(row.get("fund")),
            "open_board_count": _to_int(row.get("zbc")),
        }
    if pool_type == "open_board":
        return {
            **common,
            "limit_up_price": eastmoney_pool_price(row.get("ztp")),
            "first_seal_time": format_pool_time(trade_date, row.get("fbt")),
            "open_board_count": _to_int(row.get("zbc")),
            "amplitude_pct": to_number(row.get("zf")),
            "consecutive_limit_up": _to_int((row.get("zttj") or {}).get("ct")),
        }
    return {
        **common,
        "consecutive_limit_down_days": _to_int(row.get("days")),
        "last_limit_down_time": format_pool_time(trade_date, row.get("lbt")),
        "open_count": _to_int(row.get("oc")),
        "sealed_order_amount": to_number(row.get("fba") or row.get("fund")),
    }


def limit_activity_statistics(
    limit_up_items: list[dict[str, Any]],
    open_board_items: list[dict[str, Any]],
    limit_down_items: list[dict[str, Any]],
) -> dict[str, Any]:
    limit_up_count = len(limit_up_items)
    open_board_count = len(open_board_items)
    limit_down_count = len(limit_down_items)
    attempts = limit_up_count + open_board_count
    consecutive = [
        item for item in limit_up_items if (item.get("consecutive_limit_up") or 0) >= 2
    ]
    board_distribution: dict[str, int] = {}
    for item in limit_up_items:
        boards = item.get("consecutive_limit_up") or 1
        key = "4_or_more" if boards >= 4 else str(boards)
        board_distribution[key] = board_distribution.get(key, 0) + 1
    return {
        "limit_up_count": limit_up_count,
        "limit_down_count": limit_down_count,
        "open_board_count": open_board_count,
        "seal_success_rate_pct": round(limit_up_count / attempts * 100, 2)
        if attempts
        else None,
        "consecutive_limit_up_count": len(consecutive),
        "max_consecutive_limit_up": max(
            (item.get("consecutive_limit_up") or 1 for item in limit_up_items),
            default=None,
        ),
        "limit_up_board_distribution": board_distribution,
        "st_limit_up_count": sum(
            is_st_security(item.get("name")) for item in limit_up_items
        ),
        "st_limit_down_count": sum(
            is_st_security(item.get("name")) for item in limit_down_items
        ),
        "total_seal_fund": sum(
            to_number(item.get("seal_fund")) or 0 for item in limit_up_items
        ),
        "currency_unit": "CNY",
    }


def limit_activity_by_exchange(
    limit_up_items: list[dict[str, Any]],
    open_board_items: list[dict[str, Any]],
    limit_down_items: list[dict[str, Any]],
) -> dict[str, dict[str, int]]:
    result = {
        exchange: {
            "limit_up_count": 0,
            "limit_down_count": 0,
            "open_board_count": 0,
            "consecutive_limit_up_count": 0,
            "st_limit_up_count": 0,
            "st_limit_down_count": 0,
        }
        for exchange in ("SSE", "SZSE", "BSE")
    }
    for key, items in (
        ("limit_up_count", limit_up_items),
        ("open_board_count", open_board_items),
        ("limit_down_count", limit_down_items),
    ):
        for item in items:
            exchange = item.get("exchange")
            if exchange in result:
                result[exchange][key] += 1
    for item in limit_up_items:
        exchange = item.get("exchange")
        if exchange in result and (item.get("consecutive_limit_up") or 0) >= 2:
            result[exchange]["consecutive_limit_up_count"] += 1
        if exchange in result and is_st_security(item.get("name")):
            result[exchange]["st_limit_up_count"] += 1
    for item in limit_down_items:
        exchange = item.get("exchange")
        if exchange in result and is_st_security(item.get("name")):
            result[exchange]["st_limit_down_count"] += 1
    return result


def get_limit_activity_data(limit: int) -> dict[str, Any]:
    last_errors: list[str] = []
    pool_results: dict[str, dict[str, Any]] = {}
    requested_date = None
    for offset in range(8):
        candidate = datetime.now(MARKET_TIMEZONE).date() - timedelta(days=offset)
        if candidate.weekday() >= 5:
            continue
        requested_date = candidate.strftime("%Y%m%d")
        executor = ThreadPoolExecutor(max_workers=3)
        futures = {
            executor.submit(
                fetch_eastmoney_limit_pool, pool_type, requested_date
            ): pool_type
            for pool_type in LIMIT_POOL_CONFIG
        }
        pool_results = {}
        errors = []
        for future in as_completed(futures):
            pool_type = futures[future]
            try:
                pool_results[pool_type] = future.result()
            except HTTPException as exc:
                errors.append(f"{pool_type}: {exc.detail}")
            except Exception as exc:  # pragma: no cover - defensive source boundary
                errors.append(f"{pool_type}: {exc}")
        executor.shutdown(wait=False, cancel_futures=True)
        qdates = {result["trade_date"] for result in pool_results.values()}
        if qdates:
            last_errors = errors
            break
        last_errors.extend(errors)
    if not pool_results:
        raise HTTPException(
            status_code=502,
            detail="Eastmoney limit-activity pools unavailable: "
            + "; ".join(last_errors),
        )

    trade_date = max(result["trade_date"] for result in pool_results.values())
    parsed: dict[str, list[dict[str, Any]]] = {}
    source_counts: dict[str, int | None] = {}
    for pool_type in LIMIT_POOL_CONFIG:
        result = pool_results.get(pool_type) or {}
        source_counts[pool_type] = result.get("source_count")
        parsed[pool_type] = [
            item
            for row in result.get("rows", [])
            if (item := parse_limit_pool_item(pool_type, row, trade_date)) is not None
        ]

    parsed["limit_up"].sort(
        key=lambda item: (
            item.get("consecutive_limit_up") or 0,
            item.get("seal_fund") or 0,
        ),
        reverse=True,
    )
    parsed["open_board"].sort(
        key=lambda item: (item.get("open_board_count") or 0, item.get("turnover") or 0),
        reverse=True,
    )
    parsed["limit_down"].sort(
        key=lambda item: (
            item.get("consecutive_limit_down_days") or 0,
            item.get("sealed_order_amount") or 0,
        ),
        reverse=True,
    )
    statistics = limit_activity_statistics(
        parsed["limit_up"], parsed["open_board"], parsed["limit_down"]
    )
    return {
        "trade_date": datetime.strptime(trade_date, "%Y%m%d").date().isoformat(),
        "requested_date": requested_date,
        "statistics": statistics,
        "by_exchange": limit_activity_by_exchange(
            parsed["limit_up"], parsed["open_board"], parsed["limit_down"]
        ),
        "source_counts": source_counts,
        "limit_up_items": parsed["limit_up"][:limit],
        "open_board_items": parsed["open_board"][:limit],
        "limit_down_items": parsed["limit_down"][:limit],
        "source": [
            "eastmoney_limit_up_pool",
            "eastmoney_open_board_pool",
            "eastmoney_limit_down_pool",
        ],
        "source_errors": last_errors,
        "data_status": "full_data"
        if len(pool_results) == 3 and not last_errors
        else "partial_data",
        "queried_at": now_iso(),
        "note": "Mechanical public limit-pool facts only. Counts, seal rate, and board height are not sentiment labels or trading signals.",
    }


def latest_market_time(indices: list[dict[str, Any]]) -> str | None:
    timestamps = [
        timestamp
        for index in indices
        if (timestamp := index.get("market_time") or index.get("source_updated_at"))
    ]
    return max(timestamps) if timestamps else None


def is_market_time_stale(market_time: str | None, now: datetime | None = None) -> bool:
    now = now or datetime.now(MARKET_TIMEZONE)
    now = (
        now.replace(tzinfo=MARKET_TIMEZONE)
        if now.tzinfo is None
        else now.astimezone(MARKET_TIMEZONE)
    )
    status = market_status_at(now)
    source_time = parse_market_datetime(market_time)
    if source_time is None or status == "unknown" or source_time > now + timedelta(seconds=60):
        return True
    if status in {"closed", "pre_open"}:
        expected = last_completed_session(now, close_minute=0)
        return source_time.date().isoformat() != expected or (source_time.hour, source_time.minute) < (15, 0)
    if source_time.date() != now.date():
        return True
    freshness_reference = (
        now.replace(hour=11, minute=30, second=0, microsecond=0)
        if status == "lunch_break"
        else now
    )
    return freshness_reference - source_time > timedelta(minutes=10)


def get_cached_sector_board_component(sector_type: str) -> dict[str, Any]:
    return get_cached_component_with_stale(
        cache_key("sector_board_snapshot", {"sector_type": sector_type}),
        30,
        300,
        lambda: {
            "items": get_eastmoney_sector_boards(sector_type),
            "source_errors": [],
        },
    )


def get_sector_rankings_data(
    sector_type: str, level: str, sort_by: str, limit: int
) -> dict[str, Any]:
    normalized_type = sector_type.strip().lower()
    if normalized_type not in SECTOR_TYPE_CONFIG:
        raise HTTPException(
            status_code=400, detail="sector_type must be industry or concept."
        )
    normalized_level = str(level).strip().lower()
    if normalized_level not in {"1", "2", "3", "all"}:
        raise HTTPException(status_code=400, detail="level must be 1, 2, 3, or all.")
    if sort_by not in {
        "change_pct",
        "turnover",
        "momentum_5m",
        "momentum_15m",
        "momentum_30m",
    }:
        raise HTTPException(
            status_code=400,
            detail="sort_by must be change_pct, turnover, momentum_5m, momentum_15m, or momentum_30m.",
        )
    if sort_by.startswith("momentum_"):
        raise HTTPException(
            status_code=400,
            detail=(
                "Minute momentum is not returned because the public board K-line source is not stable enough "
                "to calculate a complete ranking without gaps. Use change_pct or turnover."
            ),
        )

    board_component = get_cached_sector_board_component(normalized_type)
    boards = board_component.get("items") or []
    level_coverage_status = None
    if normalized_type == "industry":
        boards = deduplicate_industry_boards(boards, len(boards))
        boards, level_coverage_status = select_industry_level_boards(
            boards, normalized_level
        )
    boards.sort(
        key=lambda item: (
            item.get(sort_by) if item.get(sort_by) is not None else float("-inf")
        ),
        reverse=True,
    )
    items = boards[:limit]
    return {
        "sector_type": normalized_type,
        "level": normalized_level if normalized_type == "industry" else None,
        "level_coverage_status": level_coverage_status,
        "sort_by": sort_by,
        "count": len(items),
        "items": items,
        "source": ["eastmoney_sector_snapshot"],
        "source_errors": normalize_source_errors(board_component.get("source_errors")),
        "queried_at": now_iso(),
        "note": "Mechanical ranking of public sector quotes only. When the provider omits industry level metadata, unlabeled boards remain visible with level_match_status instead of being silently dropped; no theme, trading, or investment judgement is generated.",
    }


def get_eastmoney_generic_daily_kline(secid: str, limit: int) -> dict[str, Any]:
    query = urlencode(
        {
            "secid": secid,
            "klt": 101,
            "fqt": 1,
            "lmt": limit,
            "beg": 0,
            "end": "20500101",
            "fields1": "f1,f2,f3,f4,f5,f6",
            "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
        }
    )

    def load_host(host: str) -> dict[str, Any]:
        payload = read_public_json(
            f"https://{host}/api/qt/stock/kline/get?{query}",
            "https://quote.eastmoney.com/",
            timeout=4,
            attempts=1,
        )
        data = payload.get("data") or {}
        rows = []
        for raw in data.get("klines") or []:
            values = str(raw).split(",")
            if len(values) < 11:
                continue
            rows.append(
                {
                    "date": clean_value(values[0]),
                    "open": to_number(values[1]),
                    "close": to_number(values[2]),
                    "high": to_number(values[3]),
                    "low": to_number(values[4]),
                    "volume": to_number(values[5]),
                    "turnover": to_number(values[6]),
                    "change_pct": to_number(values[8]),
                    "turnover_rate": to_number(values[10]),
                }
            )
        if not rows:
            raise HTTPException(status_code=502, detail=f"{host}: no daily rows")
        return {"name": clean_value(data.get("name")), "items": rows, "source": host}

    errors = []
    for host in ("91.push2his.eastmoney.com", "7.push2his.eastmoney.com"):
        try:
            payload = load_host(host)
            payload["source_errors"] = errors
            return payload
        except HTTPException as exc:
            errors.append(f"{host}: {exc.detail}")
    raise HTTPException(status_code=502, detail="; ".join(errors))


def get_10jqka_industry_code_map() -> dict[str, str]:
    key = cache_key("10jqka_industry_code_map", {})

    def load() -> dict[str, Any]:
        text = read_market_text(
            "https://q.10jqka.com.cn/thshy/",
            "https://q.10jqka.com.cn/thshy/",
            timeout=4,
        )
        mapping = {
            unescape(name).strip(): code
            for code, name in re.findall(
                r"/thshy/detail/code/(\d+)/[^>]*>([^<]+)", text
            )
        }
        if not mapping:
            raise HTTPException(
                status_code=502, detail="No 10jqka industry mapping rows."
            )
        return {"mapping": mapping}

    component, _ = get_cached_tool_data(key, 21600, load)
    return component["mapping"]


def read_swsresearch_json(path: str, parameters: dict[str, Any]) -> dict[str, Any]:
    """Read a fixed official public endpoint whose server omits an intermediate certificate."""
    if not path.startswith("/institute-sw/api/"):
        raise HTTPException(
            status_code=400, detail="Invalid SWS Research public endpoint path."
        )
    url = f"https://www.swsresearch.com{path}?{urlencode(parameters)}"
    request = Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (compatible; MarketSentinel/0.14)",
            "Referer": "https://www.swsresearch.com/institute_sw/allIndex/releasedIndex",
            "Accept": "application/json",
        },
    )
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    started_at = perf_counter()
    try:
        with urlopen(request, timeout=6, context=context) as response:  # nosec B310
            payload = json.loads(response.read().decode("utf-8"))
        if str(payload.get("code")) != "200":
            raise ValueError(str(payload.get("message") or "unexpected response code"))
        record_source_health(
            "swsresearch", True, int((perf_counter() - started_at) * 1000)
        )
        return payload
    except (URLError, OSError, ValueError, json.JSONDecodeError) as exc:
        record_source_health(
            "swsresearch", False, int((perf_counter() - started_at) * 1000), str(exc)
        )
        raise HTTPException(
            status_code=502,
            detail=f"Failed to fetch official SWS Research public data: {exc}",
        ) from exc


def get_swsresearch_recent_level2_history(limit: int) -> dict[str, Any]:
    key = cache_key("swsresearch_recent_level2_history", {"limit": limit})

    def load() -> dict[str, Any]:
        today = datetime.now(MARKET_TIMEZONE).date()
        queried_dates = [
            today - timedelta(days=offset)
            for offset in range(max(42, limit * 2))
            if (today - timedelta(days=offset)).weekday() < 5
        ][: limit + 8]

        def load_date(day: date) -> tuple[str, list[dict[str, Any]]]:
            value = day.isoformat()
            payload = read_swsresearch_json(
                "/institute-sw/api/index_analysis/index_analysis_report/",
                {
                    "page": 1,
                    "page_size": 200,
                    "index_type": "二级行业",
                    "start_date": value,
                    "end_date": value,
                    "type": "DAY",
                    "swindexcode": "all",
                },
            )
            return value, ((payload.get("data") or {}).get("results") or [])

        dated_rows: dict[str, list[dict[str, Any]]] = {}
        errors = []
        with ThreadPoolExecutor(max_workers=12) as executor:
            futures = {executor.submit(load_date, day): day for day in queried_dates}
            for future in as_completed(futures):
                day = futures[future]
                try:
                    value, rows = future.result()
                    dated_rows[value] = rows
                except HTTPException as exc:
                    errors.append(f"{day.isoformat()}: {exc.detail}")

        histories: dict[str, dict[str, Any]] = {}
        for day in sorted(dated_rows):
            for row in dated_rows[day]:
                provider_name = str(row.get("swindexname") or "").strip()
                normalized_name = re.sub(r"[ⅠⅡⅢ]$", "", provider_name).strip()
                code = str(row.get("swindexcode") or "").strip()
                close = to_number(row.get("closeindex"))
                if not normalized_name or not code or close is None:
                    continue
                history = histories.setdefault(
                    normalized_name,
                    {
                        "provider_name": provider_name,
                        "provider_identifier": code,
                        "items": [],
                    },
                )
                history["items"].append(
                    {
                        "date": str(row.get("bargaindate") or day)[:10],
                        "open": None,
                        "close": close,
                        "high": None,
                        "low": None,
                        "volume": to_number(row.get("bargainamount")),
                        "turnover": None,
                        "change_pct": to_number(row.get("markup")),
                        "turnover_rate": to_number(row.get("turnoverrate")),
                    }
                )
        if not histories:
            raise HTTPException(
                status_code=502,
                detail="No recent official SWS Research level-2 industry history rows.",
            )
        return {"histories": histories, "source_errors": errors}

    return get_cached_component_with_stale(key, 300, 3600, load)


def get_swsresearch_industry_daily_kline(board_name: str, limit: int) -> dict[str, Any]:
    normalized_name = re.sub(r"[ⅠⅡⅢ]$", "", str(board_name or "")).strip()
    component = get_swsresearch_recent_level2_history(limit)
    matched = (component.get("histories") or {}).get(normalized_name)
    if not matched:
        raise HTTPException(
            status_code=404,
            detail=f"No exact official SWS Research industry match: {normalized_name}",
        )
    rows = matched.get("items") or []
    if len(rows) <= max(5, limit - 6):
        raise HTTPException(
            status_code=502,
            detail=f"Insufficient recent official SWS Research history rows: {normalized_name}",
        )
    return {
        "name": normalized_name,
        "matched_provider_name": matched.get("provider_name"),
        "provider_identifier": matched.get("provider_identifier"),
        "items": rows[-limit:],
        "source": "swsresearch_official_index_history",
        "source_errors": component.get("source_errors") or [],
        "transport_security_note": (
            "Fixed official public host; certificate-chain verification unavailable at source; "
            "response schema, code, and exact industry name are validated."
        ),
    }


def matched_10jqka_industry_code(board_name: str) -> tuple[str, str] | None:
    normalized_name = re.sub(r"[ⅠⅡⅢ]$", "", str(board_name or "")).strip()
    mapping = get_10jqka_industry_code_map()
    if normalized_name in mapping:
        return normalized_name, mapping[normalized_name]
    matches = [
        (name, code)
        for name, code in mapping.items()
        if len(normalized_name) >= 3
        and len(name) >= 3
        and (normalized_name in name or name in normalized_name)
    ]
    return min(matches, key=lambda item: len(item[0])) if matches else None


def get_10jqka_industry_daily_kline(board_name: str, limit: int) -> dict[str, Any]:
    normalized_name = re.sub(r"[ⅠⅡⅢ]$", "", str(board_name or "")).strip()
    matched = matched_10jqka_industry_code(board_name)
    if not matched:
        raise HTTPException(
            status_code=404,
            detail=f"No matched 10jqka industry code: {normalized_name}",
        )
    matched_name, code = matched
    rows = []
    current_year = datetime.now(MARKET_TIMEZONE).year
    for year in (current_year, current_year - 1):
        text = read_market_text(
            f"https://d.10jqka.com.cn/v4/line/bk_{code}/01/{year}.js",
            "http://q.10jqka.com.cn",
            timeout=4,
        )
        start, end = text.find("{"), text.rfind("}")
        if start < 0 or end <= start:
            continue
        try:
            data = json.loads(text[start : end + 1]).get("data") or ""
        except json.JSONDecodeError:
            continue
        for raw in str(data).split(";"):
            values = raw.split(",")
            if len(values) < 7:
                continue
            try:
                trade_date = datetime.strptime(values[0], "%Y%m%d").date().isoformat()
            except ValueError:
                continue
            rows.append(
                {
                    "date": trade_date,
                    "open": to_number(values[1]),
                    "high": to_number(values[2]),
                    "low": to_number(values[3]),
                    "close": to_number(values[4]),
                    "volume": to_number(values[5]),
                    "turnover": to_number(values[6]),
                    "turnover_rate": None,
                }
            )
        if len(rows) >= limit + 1:
            break
    rows.sort(key=lambda item: str(item.get("date")))
    previous_close = None
    for row in rows:
        row["change_pct"] = value_change_pct(row.get("close"), previous_close)
        previous_close = row.get("close")
    if not rows:
        raise HTTPException(
            status_code=502, detail=f"No 10jqka history rows: {normalized_name}"
        )
    return {
        "name": normalized_name,
        "matched_provider_name": matched_name,
        "items": rows[-limit:],
        "source": "10jqka_industry_daily_history",
    }


def get_tencent_index_daily_kline(symbol: str, limit: int) -> dict[str, Any]:
    market_code = "sh" if symbol.startswith("000") else "sz"
    url = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?" + urlencode(
        {"param": f"{market_code}{symbol},day,,,{limit},qfq"}
    )
    payload = read_public_json(
        url, "https://stockapp.finance.qq.com/", timeout=4, attempts=1
    )
    data = (payload.get("data") or {}).get(f"{market_code}{symbol}") or {}
    raw_rows = data.get("qfqday") or data.get("day") or []
    rows = []
    for values in raw_rows:
        if not isinstance(values, list) or len(values) < 6:
            continue
        rows.append(
            {
                "date": clean_value(values[0]),
                "open": to_number(values[1]),
                "close": to_number(values[2]),
                "high": to_number(values[3]),
                "low": to_number(values[4]),
                "volume": to_number(values[5]),
                "turnover": None,
                "turnover_rate": None,
            }
        )
    previous_close = None
    for row in rows:
        row["change_pct"] = value_change_pct(row.get("close"), previous_close)
        previous_close = row.get("close")
    if not rows:
        raise HTTPException(
            status_code=502, detail=f"No Tencent index history rows: {symbol}"
        )
    return {
        "name": clean_value(
            (data.get("qt") or {}).get(f"{market_code}{symbol}", [None, None])[1]
        ),
        "items": rows,
        "source": "tencent_index_daily_history",
    }


def sector_history_cache_key(secid: str, limit: int) -> str:
    return cache_key("sector_daily_history", {"secid": secid, "limit": limit})


def get_cached_sector_daily_kline(
    secid: str,
    limit: int,
    board_name: str | None = None,
    sector_type: str | None = None,
) -> dict[str, Any]:
    def load() -> dict[str, Any]:
        if secid == "1.000300":
            payload, _, errors = race_public_sources(
                (
                    (
                        "eastmoney_index_history",
                        lambda: get_eastmoney_generic_daily_kline(secid, limit),
                    ),
                    (
                        "tencent_index_history",
                        lambda: get_tencent_index_daily_kline("000300", limit),
                    ),
                ),
                5,
            )
            payload["source_errors"] = [
                *normalize_source_errors(payload.get("source_errors")),
                *errors,
            ]
            return payload
        if board_name and sector_type == "industry":
            try:
                return get_swsresearch_industry_daily_kline(board_name, limit)
            except HTTPException as official_error:
                payload, _, errors = race_public_sources(
                    (
                        (
                            "eastmoney_sector_history",
                            lambda: get_eastmoney_generic_daily_kline(secid, limit),
                        ),
                        (
                            "10jqka_industry_history",
                            lambda: get_10jqka_industry_daily_kline(board_name, limit),
                        ),
                    ),
                    5,
                )
                payload["source_errors"] = [
                    *normalize_source_errors(payload.get("source_errors")),
                    f"swsresearch_official_history: {official_error.detail}",
                    *errors,
                ]
                return payload
        return get_eastmoney_generic_daily_kline(secid, limit)

    return get_cached_component_with_stale(
        sector_history_cache_key(secid, limit),
        300,
        3600,
        load,
    )


def get_recent_sector_history_snapshot(secid: str, limit: int) -> dict[str, Any] | None:
    snapshot = get_cached_tool_snapshot(sector_history_cache_key(secid, limit), 3600)
    if snapshot is None:
        return None
    data, cache = snapshot
    data["served_from_stale_cache"] = True
    data["stale_cache_age_seconds"] = cache["cache_age_seconds"]
    return data


def kline_lookback_returns(
    items: list[dict[str, Any]], lookbacks: list[int]
) -> dict[str, float | None]:
    closes = [to_number(item.get("close")) for item in items]
    valid = [value for value in closes if value is not None]
    latest = valid[-1] if valid else None
    return {
        str(window): (
            round((latest / valid[-window - 1] - 1) * 100, 4)
            if latest is not None
            and len(valid) > window
            and valid[-window - 1] not in (None, 0)
            else None
        )
        for window in lookbacks
    }


def median_number(values: list[float]) -> float | None:
    ordered = sorted(values)
    if not ordered:
        return None
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return round(ordered[middle], 4)
    return round((ordered[middle - 1] + ordered[middle]) / 2, 4)


def summarize_change_participation(rows: list[dict[str, Any]]) -> dict[str, Any]:
    changes = [
        value for row in rows if (value := to_number(row.get("change_pct"))) is not None
    ]
    return {
        "observed_count": len(changes),
        "positive_count": sum(value > 0 for value in changes),
        "negative_count": sum(value < 0 for value in changes),
        "flat_count": sum(value == 0 for value in changes),
        "positive_share_pct": round(
            sum(value > 0 for value in changes) / len(changes) * 100, 4
        )
        if changes
        else None,
        "median_change_pct": median_number(changes),
        "dispersion_range_pct": round(max(changes) - min(changes), 4)
        if changes
        else None,
    }


def sector_path_facts(
    current_change_pct: float | None,
    returns: dict[str, float | None],
    relative_returns: dict[str, float | None],
    lookbacks: list[int],
) -> dict[str, Any]:
    available_windows = [
        str(window) for window in lookbacks if returns.get(str(window)) is not None
    ]
    positive_windows = [window for window in available_windows if returns[window] > 0]
    positive_relative_windows = [
        window
        for window in available_windows
        if relative_returns.get(window) is not None and relative_returns[window] > 0
    ]
    multi_session_windows = [window for window in available_windows if int(window) >= 3]
    positive_multi_session_windows = [
        window for window in multi_session_windows if returns[window] > 0
    ]
    confirmed = (
        len(multi_session_windows) >= 2
        and len(positive_multi_session_windows) >= 2
        and len(positive_relative_windows) >= 2
    )
    medium_return = returns.get("20")
    if current_change_pct is None:
        current_vs_history = "current_snapshot_unavailable"
    elif current_change_pct > 0 and confirmed:
        current_vs_history = "current_strength_with_multi_session_confirmation"
    elif current_change_pct > 0 and medium_return is not None and medium_return < 0:
        current_vs_history = "current_repair_after_negative_20_session_path"
    elif current_change_pct > 0:
        current_vs_history = "current_strength_without_multi_session_confirmation"
    elif current_change_pct < 0 and confirmed:
        current_vs_history = "current_weakness_despite_positive_multi_session_path"
    else:
        current_vs_history = "current_and_history_mixed_or_flat"
    return {
        "available_windows": available_windows,
        "positive_windows": positive_windows,
        "positive_relative_windows": positive_relative_windows,
        "multi_session_confirmation": confirmed,
        "current_vs_completed_history": current_vs_history,
        "interpretation_boundary": (
            "Mechanical current-versus-completed-session comparison only; it does not predict continuation."
        ),
    }


def summarize_sector_paths(
    items: list[dict[str, Any]], lookbacks: list[int], coverage_scope: str
) -> dict[str, Any]:
    window_distribution: dict[str, Any] = {}
    for window in lookbacks:
        key = str(window)
        values = [
            value
            for item in items
            if (value := to_number((item.get("returns_pct") or {}).get(key)))
            is not None
        ]
        relative_values = [
            value
            for item in items
            if (value := to_number((item.get("relative_to_csi300_pct") or {}).get(key)))
            is not None
        ]
        window_distribution[key] = {
            "available_count": len(values),
            "positive_count": sum(value > 0 for value in values),
            "negative_count": sum(value < 0 for value in values),
            "positive_share_pct": round(
                sum(value > 0 for value in values) / len(values) * 100, 4
            )
            if values
            else None,
            "median_return_pct": median_number(values),
            "median_relative_to_csi300_pct": median_number(relative_values),
            "dispersion_range_pct": round(max(values) - min(values), 4)
            if values
            else None,
        }
    path_counts: dict[str, int] = {}
    for item in items:
        path = str(
            (item.get("path_facts") or {}).get("current_vs_completed_history")
            or "unavailable"
        )
        path_counts[path] = path_counts.get(path, 0) + 1
    confirmed = [
        item
        for item in items
        if (item.get("path_facts") or {}).get("multi_session_confirmation")
    ]
    return {
        "coverage_scope": coverage_scope,
        "observed_count": len(items),
        "window_distribution": window_distribution,
        "path_counts": path_counts,
        "multi_session_confirmed_count": len(confirmed),
        "multi_session_confirmed_names": [item.get("name") for item in confirmed[:10]],
        "boundary": (
            "These are cross-sectional completed-session and current-snapshot facts. "
            "They do not assign a market regime or imply that a path will continue."
        ),
    }


def get_sector_rotation_data(
    sector_type: str,
    level: str,
    lookbacks: list[int],
    limit: int,
) -> dict[str, Any]:
    normalized_type = sector_type.strip().lower()
    if normalized_type not in SECTOR_TYPE_CONFIG:
        raise HTTPException(
            status_code=400, detail="sector_type must be industry or concept."
        )
    normalized_level = str(level).strip().lower()
    if normalized_level not in {"1", "2", "3", "all"}:
        raise HTTPException(status_code=400, detail="level must be 1, 2, 3, or all.")
    normalized_lookbacks = sorted({int(value) for value in lookbacks})
    if not normalized_lookbacks or any(
        value < 1 or value > 20 for value in normalized_lookbacks
    ):
        raise HTTPException(
            status_code=400, detail="lookbacks must contain integers from 1 through 20."
        )

    board_component = get_cached_sector_board_component(normalized_type)
    boards = board_component.get("items") or []
    level_coverage_status = None
    if normalized_type == "industry":
        boards = deduplicate_industry_boards(boards, len(boards))
        boards, level_coverage_status = select_industry_level_boards(
            boards, normalized_level
        )
    candidate_count = min(max(limit + 3, 8), 12)
    by_change = sorted(
        boards,
        key=lambda item: (
            item.get("change_pct")
            if item.get("change_pct") is not None
            else float("-inf")
        ),
        reverse=True,
    )
    by_turnover = sorted(
        boards, key=lambda item: item.get("turnover") or 0, reverse=True
    )
    candidates = []
    seen_board_symbols = set()
    for board in [
        *by_change[: candidate_count // 2],
        *by_turnover[: candidate_count // 2],
    ]:
        board_symbol = str(board.get("symbol") or "")
        if not board_symbol or board_symbol in seen_board_symbols:
            continue
        seen_board_symbols.add(board_symbol)
        candidates.append(board)
    history_results: dict[str, dict[str, Any]] = {}
    source_errors: list[str | dict[str, Any]] = normalize_source_errors(
        board_component.get("source_errors")
    )
    history_limit = max(normalized_lookbacks) + 6
    history_loaders: dict[str, Any] = {
        "market_turnover": lambda: get_cached_component_with_stale(
            cache_key("sector_rotation_market_turnover", {}),
            15,
            300,
            get_overview_breadth_component,
        ),
        "benchmark_history": lambda: get_cached_sector_daily_kline(
            "1.000300", history_limit
        ),
        **{
            f"sector_history:{board['symbol']}": lambda board=board: (
                get_cached_sector_daily_kline(
                    f"90.{board['symbol']}",
                    history_limit,
                    board.get("name"),
                    normalized_type,
                )
            )
            for board in candidates
            if board.get("symbol")
        },
    }
    history_components, _, history_errors = collect_components(
        history_loaders, 7, COMPOSITE_TOOL_EXECUTOR
    )
    source_errors.extend(
        f"{error['source']}: {error['message']}" for error in history_errors
    )
    market_component = history_components.get("market_turnover") or {}
    total_market_turnover = to_number(
        (market_component.get("turnover") or {}).get("current")
    )
    benchmark_history = history_components.get("benchmark_history") or {
        "items": [],
        "source": None,
    }
    for key, payload in history_components.items():
        if key.startswith("sector_history:"):
            history_results[key.split(":", 1)[1]] = payload
    recovered_symbols = set()
    if normalized_type == "industry":
        for board in candidates:
            board_symbol = str(board.get("symbol") or "")
            if not board_symbol or board_symbol in history_results:
                continue
            try:
                history_results[board_symbol] = get_swsresearch_industry_daily_kline(
                    str(board.get("name") or ""), history_limit
                )
                recovered_symbols.add(board_symbol)
            except HTTPException:
                pass
    if recovered_symbols:
        source_errors = [
            error
            for error in source_errors
            if not (
                isinstance(error, str)
                and any(
                    f"sector_history:{symbol}:" in error for symbol in recovered_symbols
                )
            )
        ]
    if not benchmark_history.get("items"):
        benchmark_history = (
            get_recent_sector_history_snapshot("1.000300", history_limit)
            or benchmark_history
        )
    for board in candidates:
        board_symbol = str(board.get("symbol") or "")
        if not board_symbol or board_symbol in history_results:
            continue
        snapshot = get_recent_sector_history_snapshot(
            f"90.{board_symbol}", history_limit
        )
        if snapshot:
            history_results[board_symbol] = snapshot

    benchmark_returns = kline_lookback_returns(
        benchmark_history.get("items", []), normalized_lookbacks
    )
    official_universe_histories: dict[str, dict[str, Any]] = {}
    if normalized_type == "industry" and normalized_level == "2":
        try:
            official_universe_component = get_swsresearch_recent_level2_history(
                history_limit
            )
            official_universe_histories = (
                official_universe_component.get("histories") or {}
            )
        except HTTPException as exc:
            source_errors.append(f"swsresearch_official_universe: {exc.detail}")

    # The old route only studied boards already leading today's change/turnover lists.
    # Add a bounded set of multi-session leaders from the official completed-session
    # universe so a single hot day cannot define the entire research sample.
    historical_additions = []
    if official_universe_histories:
        for board in boards:
            normalized_name = re.sub(
                r"[ⅠⅡⅢ]$", "", str(board.get("name") or "")
            ).strip()
            history = official_universe_histories.get(normalized_name)
            if not history:
                continue
            rows = history.get("items") or []
            returns = kline_lookback_returns(rows, normalized_lookbacks)
            relative_returns = {
                str(window): (
                    round(returns[str(window)] - benchmark_returns[str(window)], 4)
                    if returns.get(str(window)) is not None
                    and benchmark_returns.get(str(window)) is not None
                    else None
                )
                for window in normalized_lookbacks
            }
            relative_values = [
                value for value in relative_returns.values() if value is not None
            ]
            historical_additions.append(
                (
                    sum(value > 0 for value in relative_values),
                    median_number(relative_values) or float("-inf"),
                    to_number(board.get("turnover")) or 0,
                    board,
                    history,
                )
            )
        historical_additions.sort(key=lambda entry: entry[:3], reverse=True)
        addition_limit = max(4, candidate_count // 2)
        for _, _, _, board, history in historical_additions:
            board_symbol = str(board.get("symbol") or "")
            if not board_symbol or board_symbol in seen_board_symbols:
                continue
            seen_board_symbols.add(board_symbol)
            candidates.append(board)
            history_results[board_symbol] = {
                "name": re.sub(r"[ⅠⅡⅢ]$", "", str(board.get("name") or "")).strip(),
                "matched_provider_name": history.get("provider_name"),
                "provider_identifier": history.get("provider_identifier"),
                "items": (history.get("items") or [])[-history_limit:],
                "source": "swsresearch_official_index_history",
                "source_errors": [],
                "transport_security_note": (
                    "Fixed official public host; certificate-chain verification unavailable at source; "
                    "response schema, code, and exact industry name are validated."
                ),
            }
            if len(candidates) >= candidate_count + addition_limit:
                break

    items = []
    for board in candidates:
        history = history_results.get(str(board.get("symbol")), {"items": []})
        rows = history.get("items", [])
        returns = kline_lookback_returns(rows, normalized_lookbacks)
        relative_returns = {
            window: (
                round(value - benchmark_returns[window], 4)
                if value is not None and benchmark_returns.get(window) is not None
                else None
            )
            for window, value in returns.items()
        }
        recent_changes = [to_number(row.get("change_pct")) for row in rows[-5:]]
        recent_changes = [value for value in recent_changes if value is not None]
        recent_closes = [to_number(row.get("close")) for row in rows[-20:]]
        recent_closes = [value for value in recent_closes if value is not None]
        path_facts = sector_path_facts(
            to_number(board.get("change_pct")),
            returns,
            relative_returns,
            normalized_lookbacks,
        )
        item = deepcopy(board)
        item.update(
            {
                "returns_pct": returns,
                "benchmark_returns_pct": benchmark_returns,
                "relative_to_csi300_pct": relative_returns,
                "positive_sessions_last_5": sum(value > 0 for value in recent_changes)
                if recent_changes
                else None,
                "available_sessions_last_5": len(recent_changes),
                "at_20_session_closing_high": (
                    recent_closes[-1] == max(recent_closes) if recent_closes else None
                ),
                "history_status": "available" if rows else "unavailable",
                "history_source": history.get("source"),
                "history_provider_name": history.get("matched_provider_name")
                or history.get("name"),
                "history_provider_identifier": history.get("provider_identifier"),
                "history_transport_security_note": history.get(
                    "transport_security_note"
                ),
                "history_name_match_status": (
                    "exact_name_match_to_official_sw_industry_index"
                    if history.get("source") == "swsresearch_official_index_history"
                    else "cross_provider_normalized_name_match_definitions_may_differ"
                    if history.get("source") == "10jqka_industry_daily_history"
                    else "same_provider_identifier"
                    if rows
                    else "unavailable"
                ),
                "history_is_stale": bool(history.get("served_from_stale_cache")),
                "history_cache_age_seconds": history.get("stale_cache_age_seconds"),
                "turnover_share_of_a_share_market_pct": (
                    round(
                        (to_number(board.get("turnover")) or 0)
                        / total_market_turnover
                        * 100,
                        6,
                    )
                    if total_market_turnover not in (None, 0)
                    and to_number(board.get("turnover")) is not None
                    else None
                ),
                "leader_continuity": None,
                "leader_continuity_status": "unavailable_without_reliable_daily_constituent-leader_history",
                "path_facts": path_facts,
            }
        )
        items.append(item)

    ranking_window = (
        "5"
        if "5" in {str(value) for value in normalized_lookbacks}
        else str(normalized_lookbacks[0])
    )
    items.sort(
        key=lambda item: (
            item["relative_to_csi300_pct"].get(ranking_window)
            if item["relative_to_csi300_pct"].get(ranking_window) is not None
            else item.get("change_pct")
            if item.get("change_pct") is not None
            else float("-inf")
        ),
        reverse=True,
    )
    items = items[:limit]
    histories_available = sum(item["history_status"] == "available" for item in items)
    returned_sample_structure = summarize_sector_paths(
        items, normalized_lookbacks, "returned_rotation_sample"
    )
    industry_universe_items = []
    if official_universe_histories:
        current_board_by_name = {
            re.sub(r"[ⅠⅡⅢ]$", "", str(board.get("name") or "")).strip(): board
            for board in boards
        }
        for normalized_name, history in official_universe_histories.items():
            rows = history.get("items") or []
            returns = kline_lookback_returns(rows, normalized_lookbacks)
            relative_returns = {
                str(window): (
                    round(returns[str(window)] - benchmark_returns[str(window)], 4)
                    if returns.get(str(window)) is not None
                    and benchmark_returns.get(str(window)) is not None
                    else None
                )
                for window in normalized_lookbacks
            }
            current_board = current_board_by_name.get(normalized_name) or {}
            industry_universe_items.append(
                {
                    "name": normalized_name,
                    "returns_pct": returns,
                    "relative_to_csi300_pct": relative_returns,
                    "path_facts": sector_path_facts(
                        to_number(current_board.get("change_pct")),
                        returns,
                        relative_returns,
                        normalized_lookbacks,
                    ),
                }
            )
    industry_universe_structure = (
        summarize_sector_paths(
            industry_universe_items,
            normalized_lookbacks,
            "official_sw_level2_completed_session_universe_with_current_snapshot_when_matched",
        )
        if industry_universe_items
        else None
    )
    return {
        "sector_type": normalized_type,
        "level": normalized_level if normalized_type == "industry" else None,
        "level_coverage_status": level_coverage_status,
        "lookbacks": normalized_lookbacks,
        "benchmark": {
            "identifier": "index:000300",
            "name": "CSI 300",
            "returns_pct": benchmark_returns,
        },
        "a_share_market_turnover": total_market_turnover,
        "a_share_market_turnover_unit": "CNY"
        if total_market_turnover is not None
        else None,
        "ranking_basis": f"{ranking_window}-session relative return when available, otherwise current change_pct",
        "count": len(items),
        "history_available_count": histories_available,
        "cross_provider_history_count": sum(
            item.get("history_source") == "10jqka_industry_daily_history"
            for item in items
        ),
        "official_sw_history_count": sum(
            item.get("history_source") == "swsresearch_official_index_history"
            for item in items
        ),
        "rotation_structure": {
            "returned_sample": returned_sample_structure,
            "official_industry_universe": industry_universe_structure,
            "selection_sources": [
                "current_change_leaders",
                "current_turnover_leaders",
                *(
                    ["official_multi_session_relative_leaders"]
                    if official_universe_histories
                    else []
                ),
            ],
            "current_session_and_completed_history_are_separate": True,
        },
        "items": items,
        "source": sorted(
            {
                "eastmoney_sector_snapshot",
                *[
                    str(item.get("history_source"))
                    for item in items
                    if item.get("history_source")
                ],
                *(
                    [str(benchmark_history.get("source"))]
                    if benchmark_history.get("source")
                    else []
                ),
                *(
                    [str(market_component.get("source"))]
                    if market_component.get("source")
                    else []
                ),
            }
        ),
        "source_errors": source_errors,
        "data_status": (
            "full_data"
            if histories_available == len(items)
            and all(value is not None for value in benchmark_returns.values())
            else "partial_data"
        ),
        "queried_at": now_iso(),
        "note": "Rotation fields separate the current snapshot from completed-session history and include a bounded historical-leader route so today's hot boards do not define the whole sample. They remain mechanical facts; missing leader continuity is explicit and no continuation or trading label is inferred.",
    }


OVERNIGHT_SINA_INSTRUMENTS = {
    "shanghai_copper_continuous": ("nf_CU0", "domestic_futures"),
    "lme_copper": ("hf_CAD", "global_futures"),
    "comex_copper": ("hf_HG", "global_futures"),
    "usd_cny_onshore": ("fx_susdcny", "fx"),
    "nasdaq_100_futures": ("hf_NQ", "global_futures"),
    "ftse_china_a50_futures": ("hf_CHA50CFD", "global_futures"),
    "hang_seng_index_futures": ("hf_HSI", "global_futures"),
    "nasdaq_composite": ("gb_ixic", "global_index"),
}

OVERNIGHT_INSTRUMENT_METADATA = {
    "shanghai_copper_continuous": {
        "venue": "SHFE",
        "instrument_type": "futures_continuous_quote",
        "quote_currency": "CNY",
        "price_unit": "CNY_per_metric_tonne",
        "contract_size": 5,
        "contract_size_unit": "metric_tonne",
        "contract_spec_status": "standard_contract_spec_continuous_provider_quote",
        "contract_spec_source": "https://www.shfe.com.cn/regulation/exchangerules/productrules/202512/t20251231_829954.html",
    },
    "lme_copper": {
        "venue": "LME",
        "instrument_type": "futures_provider_quote",
        "quote_currency": "USD",
        "price_unit": "USD_per_metric_tonne",
        "contract_size": 25,
        "contract_size_unit": "metric_tonne",
        "contract_spec_status": "standard_contract_spec_provider_code_has_no_expiry",
        "contract_spec_source": "https://www.lme.com/en/metals/non-ferrous/lme-copper",
    },
    "comex_copper": {
        "venue": "COMEX",
        "instrument_type": "futures_provider_quote",
        "quote_currency": "USD",
        "price_unit": "US_cent_per_pound",
        "contract_size": 25_000,
        "contract_size_unit": "pound",
        "contract_spec_status": "standard_HG_contract_spec_provider_code_has_no_expiry",
        "contract_spec_source": "https://www.cmegroup.com/trading/metals/files/copper-futures-and-options.pdf",
    },
    "usd_cny_onshore": {
        "venue": "onshore_fx",
        "instrument_type": "foreign_exchange",
        "base_currency": "USD",
        "quote_currency": "CNY",
        "price_unit": "CNY_per_USD",
        "contract_spec_status": "not_applicable",
    },
    "nasdaq_100_futures": {
        "venue": "provider_global_futures_feed",
        "instrument_type": "index_futures_provider_quote",
        "quote_currency": "USD",
        "price_unit": "index_points",
        "contract_spec_status": "provider_code_does_not_identify_expiry_or_multiplier",
    },
    "ftse_china_a50_futures": {
        "venue": "provider_global_futures_feed",
        "instrument_type": "index_futures_provider_quote",
        "quote_currency": "USD",
        "price_unit": "index_points",
        "contract_spec_status": "provider_code_does_not_identify_expiry_or_multiplier",
    },
    "hang_seng_index_futures": {
        "venue": "provider_global_futures_feed",
        "instrument_type": "index_futures_provider_quote",
        "quote_currency": "HKD",
        "price_unit": "index_points",
        "contract_spec_status": "provider_code_does_not_identify_expiry_or_multiplier",
    },
    "nasdaq_composite": {
        "venue": "NASDAQ",
        "instrument_type": "cash_index",
        "quote_currency": None,
        "price_unit": "index_points",
        "contract_spec_status": "not_applicable",
    },
}


def parse_sina_overnight_record(
    identifier: str, category: str, values: list[str]
) -> dict[str, Any] | None:
    if not values or not any(str(value).strip() for value in values):
        return None
    if category == "domestic_futures" and len(values) >= 18:
        current = to_number(values[8])
        previous = to_number(values[10])
        clock = values[1]
        if re.fullmatch(r"\d{6}", clock):
            clock = f"{clock[:2]}:{clock[2:4]}:{clock[4:]}"
        return {
            "name": clean_value(values[0]),
            "price": current,
            "change": round(current - previous, 6)
            if current is not None and previous is not None
            else None,
            "change_pct": round((current / previous - 1) * 100, 4)
            if current is not None and previous not in (None, 0)
            else None,
            "market_time": format_market_time(f"{values[17]} {clock}")
            if values[17] and clock
            else None,
            "previous_reference": previous,
            "reference_type": "previous_settlement",
        }
    if category == "global_futures" and len(values) >= 14:
        current = to_number(values[0])
        previous = to_number(values[7])
        return {
            "name": clean_value(values[13]),
            "price": current,
            "change": round(current - previous, 6)
            if current is not None and previous is not None
            else None,
            "change_pct": round((current / previous - 1) * 100, 4)
            if current is not None and previous not in (None, 0)
            else None,
            "market_time": format_market_time(f"{values[12]} {values[6]}")
            if values[12] and values[6]
            else None,
            "previous_reference": previous,
            "reference_type": "previous_settlement",
        }
    if category == "fx" and len(values) >= 18:
        return {
            "name": clean_value(values[9]),
            "price": to_number(values[1]),
            "change": to_number(values[11]),
            "change_pct": to_number(values[10]),
            "market_time": format_market_time(f"{values[17]} {values[0]}")
            if values[17] and values[0]
            else None,
            "previous_reference": to_number(values[8]),
            "reference_type": "provider_reference",
        }
    if category == "global_index" and len(values) >= 5:
        return {
            "name": clean_value(values[0]),
            "price": to_number(values[1]),
            "change": to_number(values[4]),
            "change_pct": to_number(values[2]),
            "market_time": format_market_time(values[3]),
            "previous_reference": to_number(values[25]) if len(values) > 25 else None,
            "reference_type": "previous_close",
        }
    return None


def get_sina_overnight_observations() -> dict[str, dict[str, Any]]:
    codes = ",".join(code for code, _ in OVERNIGHT_SINA_INSTRUMENTS.values())
    try:
        text = read_market_text(
            f"https://hq.sinajs.cn/list={codes}",
            "https://finance.sina.com.cn/",
            timeout=5,
        )
    except OSError as exc:
        raise HTTPException(
            status_code=502, detail=f"Sina overnight quote route unavailable: {exc}"
        ) from exc
    raw_by_code = {
        match.group(1): match.group(2).split(",")
        for match in re.finditer(r'var hq_str_([^=]+)="([^"]*)";', text)
    }
    observations = {}
    for name, (code, category) in OVERNIGHT_SINA_INSTRUMENTS.items():
        parsed = parse_sina_overnight_record(name, category, raw_by_code.get(code, []))
        if parsed:
            observations[name] = {
                "identifier": name,
                "provider_code": code,
                "market_group": category,
                **OVERNIGHT_INSTRUMENT_METADATA.get(name, {}),
                **parsed,
                "source": "sina_public_quote",
            }
    if not observations:
        raise HTTPException(
            status_code=502, detail="Sina returned no usable overnight observations."
        )
    return observations


def get_overnight_risk_packet_data(detail_level: str) -> dict[str, Any]:
    observation_component = get_cached_component_with_stale(
        cache_key("overnight_observations", {}),
        15,
        1800,
        lambda: {
            "observations": get_sina_overnight_observations(),
            "source_errors": [],
        },
    )
    observations = observation_component.get("observations") or {}
    required = [
        *OVERNIGHT_SINA_INSTRUMENTS.keys(),
        "us_dollar_index",
        "us_10_year_treasury_yield",
    ]
    missing = [identifier for identifier in required if identifier not in observations]
    latest_times = [
        parsed
        for item in observations.values()
        if (parsed := parse_market_datetime(item.get("market_time"))) is not None
    ]
    latest_time = max(latest_times).isoformat() if latest_times else None
    items = list(observations.values())
    if detail_level == "summary":
        items = [
            {
                key: item.get(key)
                for key in (
                    "identifier",
                    "name",
                    "provider_code",
                    "venue",
                    "instrument_type",
                    "price",
                    "price_unit",
                    "quote_currency",
                    "contract_size",
                    "contract_size_unit",
                    "contract_spec_status",
                    "contract_spec_source",
                    "change",
                    "change_pct",
                    "market_time",
                    "reference_type",
                    "source",
                )
            }
            for item in items
        ]
    return {
        "market_time": latest_time,
        "count": len(items),
        "items": items,
        "missing_fields": missing,
        "coverage": {
            "requested_count": len(required),
            "available_count": len(observations),
            "unavailable_count": len(missing),
        },
        "source": ["sina_public_quote"],
        "source_errors": [
            {
                "source": "current_free_public_routes",
                "error_type": "instrument_unavailable",
                "message": f"No currently validated free quote route for {identifier}.",
            }
            for identifier in missing
        ]
        + normalize_source_errors(observation_component.get("source_errors")),
        "data_status": "full_data" if not missing else "partial_data",
        "detail_level": detail_level,
        "queried_at": now_iso(),
        "note": "Latest cross-market observations only. Different venues have different sessions and timestamps; missing dollar-index or Treasury-yield data is not estimated, and no next-day A-share direction is inferred.",
    }


EASTMONEY_DATACENTER_API = "https://datacenter-web.eastmoney.com/api/data/v1/get"
CAPITAL_ACTIVITY_SOURCE_URLS = {
    "margin_sse": "https://www.sse.com.cn/market/othersdata/margin/detail/",
    "margin_szse": "https://www.szse.cn/marketServices/deal/finance/index.html",
    "public_disclosures_szse": "https://investor.szse.cn/disclosure/index/index.html",
    "provider": "https://data.eastmoney.com/",
}


def datacenter_date(value: Any) -> str | None:
    try:
        return datetime.strptime(str(value or "")[:10], "%Y-%m-%d").date().isoformat()
    except ValueError:
        return None


def get_eastmoney_datacenter_rows(
    report: str, row_filter: str, sort: str, page_size: int = 20
) -> list[dict[str, Any]]:
    params = {
        "reportName": report,
        "columns": "ALL",
        "filter": row_filter,
        "pageNumber": 1,
        "pageSize": max(1, min(page_size, 100)),
        "sortColumns": sort,
        "sortTypes": -1,
        "source": "WEB",
        "client": "WEB",
    }
    payload = read_public_json(
        f"{EASTMONEY_DATACENTER_API}?{urlencode(params)}",
        "https://data.eastmoney.com/",
        timeout=4,
        attempts=1,
    )
    if (
        isinstance(payload, dict)
        and payload.get("success") is False
        and payload.get("code") == 9201
    ):
        return []
    if not isinstance(payload, dict) or payload.get("success") is False:
        raise HTTPException(status_code=502, detail=f"Unexpected {report} response.")
    result = payload.get("result")
    if result is None:
        return []
    rows = result.get("data") if isinstance(result, dict) else None
    if not isinstance(rows, list):
        raise HTTPException(status_code=502, detail=f"Unexpected {report} rows.")
    return [row for row in rows if isinstance(row, dict)]


def is_disclosed_institution_seat(code: Any, name: Any) -> bool:
    return str(code or "").strip() == "0" or "机构专用" in str(name or "")


def value_change_pct(current: Any, previous: Any) -> float | None:
    current_value, previous_value = to_number(current), to_number(previous)
    if current_value is None or previous_value in (None, 0):
        return None
    return round((current_value / previous_value - 1) * 100, 4)


def dated_window_totals(
    items: list[dict[str, Any]],
    date_field: str,
    amount_fields: tuple[str, ...],
    window_days: int = 30,
) -> dict[str, Any]:
    today = datetime.now(MARKET_TIMEZONE).date()
    recent_start = (today - timedelta(days=window_days - 1)).isoformat()
    previous_start = (today - timedelta(days=window_days * 2 - 1)).isoformat()
    recent = [item for item in items if str(item.get(date_field) or "") >= recent_start]
    previous = [
        item
        for item in items
        if previous_start <= str(item.get(date_field) or "") < recent_start
    ]
    result: dict[str, Any] = {
        "window_days": window_days,
        "recent_range": {"start": recent_start, "end": today.isoformat()},
        "previous_range": {
            "start": previous_start,
            "end": (today - timedelta(days=window_days)).isoformat(),
        },
        "recent_record_count": len(recent),
        "previous_record_count": len(previous),
    }
    for field in amount_fields:
        recent_total = round(sum(to_number(item.get(field)) or 0 for item in recent), 2)
        previous_total = round(
            sum(to_number(item.get(field)) or 0 for item in previous), 2
        )
        result[field] = {
            "recent_total": recent_total,
            "previous_total": previous_total,
            "change_pct": value_change_pct(recent_total, previous_total),
        }
    return result


def capital_activity_margin(symbol: str, start: str, limit: int) -> dict[str, Any]:
    rows = get_eastmoney_datacenter_rows(
        "RPTA_WEB_RZRQ_GGMX", f'(SCODE="{symbol}")', "DATE", max(limit, 30)
    )
    items = []
    for row in rows:
        day = datacenter_date(row.get("DATE"))
        if day and day >= start:
            items.append(
                {
                    "trade_date": day,
                    "financing_balance_cny": to_number(row.get("RZYE")),
                    "financing_purchase_cny": to_number(row.get("RZMRE")),
                    "financing_repayment_cny": to_number(row.get("RZCHE")),
                    "financing_net_purchase_cny": to_number(row.get("RZJME")),
                    "securities_lending_balance_cny": to_number(row.get("RQYE")),
                    "securities_lending_remaining_shares": to_number(row.get("RQYL")),
                    "securities_lending_sold_shares": to_number(row.get("RQMCL")),
                    "margin_total_balance_cny": to_number(row.get("RZRQYE")),
                    "close_price_cny": to_number(row.get("SPJ")),
                    "change_pct": to_number(row.get("ZDF")),
                }
            )
    latest = items[0] if items else {}
    comparisons = {}
    for sessions in (5, 20):
        previous = items[sessions] if len(items) > sessions else {}
        comparisons[str(sessions)] = {
            "comparison_trade_date": previous.get("trade_date"),
            "financing_balance_change_pct": value_change_pct(
                latest.get("financing_balance_cny"),
                previous.get("financing_balance_cny"),
            ),
            "securities_lending_balance_change_pct": value_change_pct(
                latest.get("securities_lending_balance_cny"),
                previous.get("securities_lending_balance_cny"),
            ),
            "margin_total_balance_change_pct": value_change_pct(
                latest.get("margin_total_balance_cny"),
                previous.get("margin_total_balance_cny"),
            ),
        }
    return {
        "items": items[:limit],
        "historical_comparison_by_sessions": comparisons,
        "source": "eastmoney_margin_detail",
    }


def capital_activity_block_trades(
    symbol: str, start: str, limit: int
) -> dict[str, Any]:
    rows = get_eastmoney_datacenter_rows(
        "RPT_DATA_BLOCKTRADE", f'(SECURITY_CODE="{symbol}")', "TRADE_DATE", 50
    )
    items = []
    for row in rows:
        day = datacenter_date(row.get("TRADE_DATE"))
        if not day or day < start:
            continue
        buyer = is_disclosed_institution_seat(
            row.get("BUYER_CODE"), row.get("BUYER_NAME")
        )
        seller = is_disclosed_institution_seat(
            row.get("SELLER_CODE"), row.get("SELLER_NAME")
        )
        price, close = (
            to_number(row.get("DEAL_PRICE")),
            to_number(row.get("CLOSE_PRICE")),
        )
        items.append(
            {
                "trade_date": day,
                "deal_price_cny": price,
                "close_price_cny": close,
                "deal_volume_shares": to_number(row.get("DEAL_VOLUME")),
                "deal_amount_cny": to_number(row.get("DEAL_AMT")),
                "premium_discount_pct": percentage_change(price, close),
                "buyer_name": clean_value(row.get("BUYER_NAME")),
                "seller_name": clean_value(row.get("SELLER_NAME")),
                "buyer_is_disclosed_institution_seat": buyer,
                "seller_is_disclosed_institution_seat": seller,
                "institution_buy_amount_cny": to_number(row.get("DEAL_AMT"))
                if buyer
                else 0,
                "institution_sell_amount_cny": to_number(row.get("DEAL_AMT"))
                if seller
                else 0,
            }
        )
    institution = [
        item
        for item in items
        if item["buyer_is_disclosed_institution_seat"]
        or item["seller_is_disclosed_institution_seat"]
    ]
    return {
        "items": items[:limit],
        "institution_related_items": institution[:limit],
        "institution_buy_amount_cny": sum(
            item["deal_amount_cny"] or 0
            for item in institution
            if item["buyer_is_disclosed_institution_seat"]
        ),
        "institution_sell_amount_cny": sum(
            item["deal_amount_cny"] or 0
            for item in institution
            if item["seller_is_disclosed_institution_seat"]
        ),
        "historical_comparison": dated_window_totals(
            institution,
            "trade_date",
            ("institution_buy_amount_cny", "institution_sell_amount_cny"),
        ),
        "source": "eastmoney_block_trade_disclosure",
    }


def capital_activity_shareholders(symbol: str, limit: int) -> dict[str, Any]:
    rows = get_eastmoney_datacenter_rows(
        "RPT_HOLDERNUMLATEST", f'(SECURITY_CODE="{symbol}")', "END_DATE", max(limit, 8)
    )
    items = [
        {
            "period_end": datacenter_date(row.get("END_DATE")),
            "notice_date": datacenter_date(row.get("HOLD_NOTICE_DATE")),
            "shareholder_count": to_number(row.get("HOLDER_NUM")),
            "previous_shareholder_count": to_number(row.get("PRE_HOLDER_NUM")),
            "shareholder_count_change": to_number(row.get("HOLDER_NUM_CHANGE")),
            "shareholder_count_change_pct": to_number(row.get("HOLDER_NUM_RATIO")),
            "average_shares_per_holder": to_number(row.get("AVG_HOLD_NUM")),
            "average_market_value_per_holder_cny": to_number(row.get("AVG_MARKET_CAP")),
        }
        for row in rows[:limit]
    ]
    latest, previous = (items + [{}, {}])[:2]
    return {
        "items": items,
        "historical_comparison": {
            "latest_period_end": latest.get("period_end"),
            "previous_period_end": previous.get("period_end"),
            "shareholder_count_change_pct_from_returned_points": value_change_pct(
                latest.get("shareholder_count"), previous.get("shareholder_count")
            ),
        },
        "source": "eastmoney_shareholder_count_disclosure",
    }


def capital_activity_research(symbol: str, start: str, limit: int) -> dict[str, Any]:
    query = f'(NUMBERNEW="1")(IS_SOURCE="1")(NOTICE_DATE>\'{start}\')(SECURITY_CODE="{symbol}")'
    rows = get_eastmoney_datacenter_rows(
        "RPT_ORG_SURVEYNEW", query, "NOTICE_DATE", max(limit, 50)
    )
    items = [
        {
            "notice_date": datacenter_date(row.get("NOTICE_DATE")),
            "research_start_date": datacenter_date(row.get("RECEIVE_START_DATE")),
            "research_end_date": datacenter_date(row.get("RECEIVE_END_DATE")),
            "participant_count": int(to_number(row.get("SUM")) or 0) or None,
            "participant_example": clean_value(row.get("RECEIVE_OBJECT")),
            "method": clean_value(row.get("RECEIVE_WAY_EXPLAIN")),
            "place": clean_value(row.get("RECEIVE_PLACE")),
            "company_representatives": clean_value(row.get("RECEPTIONIST")),
        }
        for row in rows
    ]
    return {
        "items": items[:limit],
        "historical_comparison": dated_window_totals(
            items, "notice_date", ("participant_count",)
        ),
        "historical_comparison_scope": "first_page_up_to_50_disclosures",
        "source": "eastmoney_institutional_research_disclosure",
    }


def capital_activity_dragon_tiger(
    symbol: str, start: str, limit: int
) -> dict[str, Any]:
    rows = get_eastmoney_datacenter_rows(
        "RPT_DAILYBILLBOARD_DETAILSNEW", f'(SECURITY_CODE="{symbol}")', "TRADE_DATE", 30
    )
    records = []
    for row in rows:
        day = datacenter_date(row.get("TRADE_DATE"))
        if day and day >= start:
            records.append(
                {
                    "trade_date": day,
                    "reason": clean_value(row.get("EXPLANATION") or row.get("EXPLAIN")),
                    "total_buy_amount_cny": to_number(row.get("BILLBOARD_BUY_AMT")),
                    "total_sell_amount_cny": to_number(row.get("BILLBOARD_SELL_AMT")),
                    "total_net_amount_cny": to_number(row.get("BILLBOARD_NET_AMT")),
                    "close_price_cny": to_number(row.get("CLOSE_PRICE")),
                    "change_pct": to_number(row.get("CHANGE_RATE")),
                    "turnover_rate_pct": to_number(row.get("TURNOVERRATE")),
                }
            )
    if not records:
        return {
            "items": [],
            "latest_institution_seats": [],
            "source": "eastmoney_dragon_tiger_disclosure",
        }
    latest = records[0]["trade_date"]
    seat_filter = f"(TRADE_DATE='{latest}')(SECURITY_CODE=\"{symbol}\")"
    loaders = {
        "buy": lambda: get_eastmoney_datacenter_rows(
            "RPT_BILLBOARD_DAILYDETAILSBUY", seat_filter, "BUY", 10
        ),
        "sell": lambda: get_eastmoney_datacenter_rows(
            "RPT_BILLBOARD_DAILYDETAILSSELL", seat_filter, "SELL", 10
        ),
    }
    results, _, errors = collect_components(loaders, 5, COMPOSITE_TOOL_EXECUTOR)
    merged = {}
    for side, seat_rows in results.items():
        for row in seat_rows:
            key = (
                str(row.get("OPERATEDEPT_CODE") or ""),
                str(row.get("OPERATEDEPT_NAME") or ""),
            )
            item = merged.setdefault(
                key,
                {
                    "seat_code": clean_value(row.get("OPERATEDEPT_CODE")),
                    "seat_name": clean_value(row.get("OPERATEDEPT_NAME")),
                    "buy_amount_cny": to_number(row.get("BUY")),
                    "sell_amount_cny": to_number(row.get("SELL")),
                    "net_amount_cny": to_number(row.get("NET")),
                    "is_disclosed_institution_seat": is_disclosed_institution_seat(
                        row.get("OPERATEDEPT_CODE"), row.get("OPERATEDEPT_NAME")
                    ),
                    "appears_in": [],
                },
            )
            item["appears_in"].append(f"{side}_ranking")
    seats = list(merged.values())
    institutions = [item for item in seats if item["is_disclosed_institution_seat"]]
    return {
        "items": records[:limit],
        "latest_seat_trade_date": latest,
        "latest_disclosed_seats": seats,
        "latest_institution_seats": institutions,
        "latest_institution_buy_amount_cny": sum(
            item["buy_amount_cny"] or 0 for item in institutions
        ),
        "latest_institution_sell_amount_cny": sum(
            item["sell_amount_cny"] or 0 for item in institutions
        ),
        "latest_institution_net_amount_cny": sum(
            item["net_amount_cny"] or 0 for item in institutions
        ),
        "historical_comparison": dated_window_totals(
            records,
            "trade_date",
            ("total_buy_amount_cny", "total_sell_amount_cny", "total_net_amount_cny"),
        ),
        "historical_comparison_scope": "all_disclosed_dragon_tiger_totals_not_institution_only; first_page_up_to_30_disclosures",
        "seat_source_errors": errors,
        "source": "eastmoney_dragon_tiger_disclosure",
    }


def get_a_share_capital_activity_data(
    symbol: str, lookback_days: int, limit: int, detail_level: str
) -> dict[str, Any]:
    symbol = normalize_symbol(symbol)
    security = security_metadata(symbol)
    if security["security_type"] != "a_share":
        raise HTTPException(
            status_code=400,
            detail="capital activity currently supports ordinary A-share company codes only.",
        )
    start = (
        datetime.now(MARKET_TIMEZONE).date() - timedelta(days=lookback_days)
    ).isoformat()
    loaders = {
        "dragon_tiger": lambda: capital_activity_dragon_tiger(symbol, start, limit),
        "block_trades": lambda: capital_activity_block_trades(symbol, start, limit),
        "institutional_research": lambda: capital_activity_research(
            symbol, start, limit
        ),
        "margin": lambda: capital_activity_margin(symbol, start, limit),
        "shareholder_count": lambda: capital_activity_shareholders(
            symbol, min(limit, 8)
        ),
    }
    components, statuses, errors = collect_components(
        loaders, 10, COMPOSITE_TOOL_EXECUTOR
    )
    if detail_level == "summary":
        dragon, block = (
            components.get("dragon_tiger", {}),
            components.get("block_trades", {}),
        )
        research, margin, holders = (
            components.get("institutional_research", {}),
            components.get("margin", {}),
            components.get("shareholder_count", {}),
        )
        components = {
            "dragon_tiger": {
                key: dragon.get(key)
                for key in (
                    "latest_seat_trade_date",
                    "latest_institution_seats",
                    "latest_institution_buy_amount_cny",
                    "latest_institution_sell_amount_cny",
                    "latest_institution_net_amount_cny",
                    "historical_comparison",
                    "source",
                )
            },
            "block_trades": {
                key: block.get(key)
                for key in (
                    "institution_related_items",
                    "institution_buy_amount_cny",
                    "institution_sell_amount_cny",
                    "historical_comparison",
                    "source",
                )
            },
            "institutional_research": {
                "items": (research.get("items") or [])[:3],
                "historical_comparison": research.get("historical_comparison"),
                "source": research.get("source"),
            },
            "margin": {
                "latest": next(iter(margin.get("items") or []), None),
                "historical_comparison_by_sessions": margin.get(
                    "historical_comparison_by_sessions"
                ),
                "source": margin.get("source"),
            },
            "shareholder_count": {
                "latest": next(iter(holders.get("items") or []), None),
                "historical_comparison": holders.get("historical_comparison"),
                "source": holders.get("source"),
            },
        }
    missing = [
        name for name, status in statuses.items() if status["status"] != "available"
    ]
    return {
        "symbol": symbol,
        "security_type": security["security_type"],
        "exchange": security["exchange"],
        "lookback_start_date": start,
        "lookback_days": lookback_days,
        "components": components,
        "component_status": statuses,
        "missing_fields": missing,
        "source": sorted(
            {
                value.get("source")
                for value in components.values()
                if isinstance(value, dict) and value.get("source")
            }
        ),
        "historical_comparisons": {
            name: payload.get("historical_comparison")
            or payload.get("historical_comparison_by_sessions")
            for name, payload in components.items()
            if isinstance(payload, dict)
            and (
                payload.get("historical_comparison")
                or payload.get("historical_comparison_by_sessions")
            )
        },
        "source_urls": CAPITAL_ACTIVITY_SOURCE_URLS,
        "source_errors": errors,
        "data_status": "full_data" if not missing else "partial_data",
        "detail_level": detail_level,
        "queried_at": now_iso(),
        "interpretation_boundary": {
            "dragon_tiger": "Only abnormal-trading days and named seats; not all institutional trading or holdings.",
            "block_trades": "Named seats do not establish the ultimate beneficial owner or future direction.",
            "institutional_research": "A research visit is contact activity, not evidence of a purchase or endorsement.",
            "margin": "Margin data are investor-category mixed and not institution-exclusive.",
            "shareholder_count": "Aggregate holder-count changes do not prove institutional accumulation or distribution.",
            "overall": "Categories remain separate; no unified real-time institutional net position or trading conclusion is inferred.",
        },
        "related_tools": ["get_a_share_announcements", "get_fund_exposure"],
    }


IPO_CALENDAR_API = EASTMONEY_DATACENTER_API
IPO_CALENDAR_FAST_API = "https://datapc.eastmoney.com/da/purchase/list2"
IPO_RULE_SOURCES = {
    "sse": "https://www.sse.com.cn/lawandrules/sselawsrules2025/stocks/issue/c/c_20250515_10778982.shtml",
    "szse": "https://www.szse.cn/ipo/guide/rule/P020190228664910292959.pdf",
    "bse": "https://www.bse.cn/fxrz_list/200010917.html",
}
IPO_CALENDAR_COLUMNS = (
    "SECURITY_CODE,SECURITY_NAME,SECURITY_NAME_ABBR,APPLY_CODE,APPLY_DATE,"
    "LISTING_DATE,TRADE_MARKET,MARKET,MARKET_TYPE_NEW,BALLOT_PAY_DATE,"
    "ASSIGN_DATE,BALLOT_NUM_DATE,RESULT_NOTICE_DATE,ISSUE_PRICE,"
    "ONLINE_APPLY_PRICE,ONLINE_APPLY_UPPER,ONLINE_ISSUE_NUM,EACHBALLOT_SHARES,"
    "ISSUE_WAY,MARKET_CAP_CONFIRMDATE,INFO_CODE,MAIN_BUSINESS,ISSUE_STATE,"
    "IS_BEIJING,UP_DATE"
)


def normalize_ipo_query(symbol_or_name: str | None) -> str | None:
    if symbol_or_name is None:
        return None
    normalized = str(symbol_or_name).strip()
    if not normalized:
        return None
    if len(normalized) > 30 or not re.fullmatch(
        r"[0-9A-Za-z\u4e00-\u9fff·()（）-]+", normalized
    ):
        raise HTTPException(
            status_code=400,
            detail="symbol_or_name must be an exact six-digit IPO code or a short company name.",
        )
    return normalized


def ipo_calendar_date(value: Any) -> str | None:
    text = str(value or "").strip()[:10]
    if not text:
        return None
    try:
        return datetime.strptime(text, "%Y-%m-%d").date().isoformat()
    except ValueError:
        return None


def normalize_fast_ipo_row(row: dict[str, Any]) -> dict[str, Any]:
    normalized = dict(row)
    security_code = str(row.get("SECURITY_CODE") or "")
    trade_market = str(row.get("TRADE_MARKET") or "")
    if security_code.startswith("688"):
        board = "科创板"
    elif security_code.startswith(("300", "301")):
        board = "创业板"
    elif int(to_number(row.get("IS_BEIJING")) or 0) == 1:
        board = "北交所"
    else:
        board = ""
    normalized["SECURITY_NAME_ABBR"] = row.get("SECURITY_NAME_ABBR") or row.get(
        "SECURITY_NAME"
    )
    normalized["MARKET"] = " ".join(value for value in (trade_market, board) if value)
    normalized["LISTING_DATE"] = row.get("LISTING_DATE") or row.get(
        "SELECT_LISTING_DATE"
    )
    normalized["ONLINE_APPLY_UPPER"] = row.get("ONLINE_APPLY_UPPER") or row.get(
        "APPLY_NUM_UPPER"
    )
    return normalized


def ipo_row_matches_query(row: dict[str, Any], query: str) -> bool:
    return query in {
        str(row.get("SECURITY_CODE") or "").strip(),
        str(row.get("APPLY_CODE") or "").strip(),
        str(row.get("SECURITY_NAME_ABBR") or "").strip(),
        str(row.get("SECURITY_NAME") or "").strip(),
    }


def get_fast_ipo_calendar_rows(fetch_limit: int) -> list[dict[str, Any]]:
    normalized_limit = max(20, min(fetch_limit, 100))
    key = cache_key("ipo_recent_calendar_component", {"limit": normalized_limit})

    def load() -> dict[str, Any]:
        payload = read_public_json(
            f"{IPO_CALENDAR_FAST_API}?{urlencode({'stat': 0, 'st': 'APPLY_DATE', 'sr': -1, 'p': 1, 'ps': normalized_limit})}",
            "https://datapc.eastmoney.com/da/Purchase/Index?color=w",
            timeout=2,
            attempts=1,
        )
        if not isinstance(payload, dict) or payload.get("success") is False:
            raise HTTPException(
                status_code=502, detail="Unexpected fast IPO calendar response."
            )
        result = payload.get("result")
        if not isinstance(result, dict) or not isinstance(result.get("data"), list):
            raise HTTPException(
                status_code=502, detail="Unexpected fast IPO calendar response."
            )
        return {
            "rows": [
                normalize_fast_ipo_row(row)
                for row in result["data"]
                if isinstance(row, dict)
            ]
        }

    component, _ = get_cached_tool_data(key, 60, load)
    return component["rows"]


def get_datacenter_ipo_calendar_rows(
    symbol_or_name: str | None, fetch_limit: int
) -> list[dict[str, Any]]:
    query = normalize_ipo_query(symbol_or_name)
    parameters: dict[str, Any] = {
        "reportName": "RPTA_APP_IPOAPPLY",
        "columns": IPO_CALENDAR_COLUMNS,
        "sortColumns": "APPLY_DATE",
        "sortTypes": -1,
        "pageSize": max(20, min(fetch_limit, 100)),
        "pageNumber": 1,
    }
    if query:
        field = (
            "SECURITY_CODE" if SYMBOL_PATTERN.fullmatch(query) else "SECURITY_NAME_ABBR"
        )
        parameters["filter"] = f'({field}="{query}")'

    def load_rows() -> list[Any]:
        payload = read_public_json(
            f"{IPO_CALENDAR_API}?{urlencode(parameters)}",
            "https://data.eastmoney.com/xg/xg/default.html",
            timeout=3,
            attempts=1,
        )
        if not isinstance(payload, dict):
            raise HTTPException(
                status_code=502, detail="Unexpected public IPO calendar response."
            )
        if payload.get("success") is False:
            if "数据为空" in str(payload.get("message") or ""):
                return []
            raise HTTPException(
                status_code=502, detail="Unexpected public IPO calendar response."
            )
        result = payload.get("result")
        if result is None:
            return []
        if not isinstance(result, dict):
            raise HTTPException(
                status_code=502, detail="Unexpected public IPO calendar response."
            )
        return result.get("data") or []

    rows = load_rows()
    if query and SYMBOL_PATTERN.fullmatch(query) and not rows:
        parameters["filter"] = f'(APPLY_CODE="{query}")'
        rows = load_rows()
    if not isinstance(rows, list):
        raise HTTPException(
            status_code=502, detail="IPO calendar rows had an unexpected format."
        )
    return [row for row in rows if isinstance(row, dict)]


def get_ipo_calendar_route(
    symbol_or_name: str | None, fetch_limit: int
) -> dict[str, Any]:
    query = normalize_ipo_query(symbol_or_name)
    source_errors: list[str] = []
    try:
        recent_rows = get_fast_ipo_calendar_rows(100)
        matched_rows = (
            [row for row in recent_rows if ipo_row_matches_query(row, query)]
            if query
            else recent_rows[:fetch_limit]
        )
        if matched_rows or query is None:
            return {
                "rows": matched_rows[:fetch_limit],
                "source": "eastmoney_datapc_ipo_calendar",
                "source_errors": [],
            }
    except HTTPException as exc:
        source_errors.append(f"eastmoney_datapc_ipo_calendar: {exc.detail}")

    rows = get_datacenter_ipo_calendar_rows(query, fetch_limit)
    return {
        "rows": rows,
        "source": "eastmoney_datacenter_ipo_calendar",
        "source_errors": source_errors,
    }


def get_eastmoney_ipo_calendar_rows(
    symbol_or_name: str | None, fetch_limit: int
) -> list[dict[str, Any]]:
    return get_ipo_calendar_route(symbol_or_name, fetch_limit)["rows"]


def ipo_subscription_stage(row: dict[str, Any], today: str) -> str:
    apply_date = ipo_calendar_date(row.get("APPLY_DATE"))
    assign_date = ipo_calendar_date(row.get("ASSIGN_DATE"))
    ballot_date = ipo_calendar_date(row.get("BALLOT_NUM_DATE"))
    payment_date = ipo_calendar_date(
        row.get("BALLOT_PAY_DATE") or row.get("ONLINE_PAY_DATE")
    )
    listing_date = ipo_calendar_date(row.get("LISTING_DATE"))
    if listing_date and listing_date <= today:
        return "listed"
    if payment_date == today:
        return "ballot_result_and_payment_today"
    if ballot_date == today:
        return "ballot_result_scheduled_today"
    if assign_date == today:
        return "allocation_numbering_today"
    if apply_date == today:
        return "subscription_open_today"
    if apply_date and apply_date > today:
        return "subscription_scheduled"
    if listing_date and listing_date > today:
        return "listing_scheduled"
    if payment_date and payment_date < today:
        return "listing_date_pending"
    if apply_date and apply_date < today:
        return "post_subscription_schedule_pending"
    return "schedule_pending"


def ipo_market_rules(row: dict[str, Any]) -> dict[str, Any]:
    market = str(row.get("MARKET") or row.get("TRADE_MARKET") or "")
    is_beijing = "北交所" in market or int(to_number(row.get("IS_BEIJING")) or 0) == 1
    if is_beijing:
        return {
            "exchange": "BSE",
            "required_permission": "bse_qualified_investor_permission",
            "subscription_method": "full_cash_subscription",
            "minimum_same_market_average_value_cny": None,
            "market_value_per_subscription_unit_cny": None,
            "market_value_calculation": None,
            "eligible_securities_scope": None,
            "subscription_unit_shares": int(
                to_number(row.get("EACHBALLOT_SHARES")) or 100
            ),
            "funding_timing": "full_subscription_cash_required_on_subscription_day",
            "official_rule_url": IPO_RULE_SOURCES["bse"],
        }
    exchange = (
        "SSE"
        if "上交所" in market or str(row.get("SECURITY_CODE") or "").startswith("6")
        else "SZSE"
    )
    required_permission = "corresponding_a_share_market_account"
    if "科创板" in market:
        required_permission = "star_market_trading_permission"
    elif "创业板" in market:
        required_permission = "chinext_trading_permission"
    return {
        "exchange": exchange,
        "required_permission": required_permission,
        "subscription_method": "same_market_value_subscription",
        "minimum_same_market_average_value_cny": 10000,
        "market_value_per_subscription_unit_cny": 5000,
        "market_value_calculation": "average eligible same-market holdings over the 20 trading days through T-2",
        "eligible_securities_scope": "same-market non-restricted A shares and non-restricted depositary receipts; ETFs, funds, bonds, B shares and other products are excluded",
        "subscription_unit_shares": 500,
        "funding_timing": "no_upfront_subscription_cash; winning_allocation_payment_on_published_payment_date",
        "official_rule_url": IPO_RULE_SOURCES["sse" if exchange == "SSE" else "szse"],
    }


def build_ipo_subscription_item(
    row: dict[str, Any], detail_level: str
) -> dict[str, Any]:
    today = datetime.now(MARKET_TIMEZONE).date().isoformat()
    rules = ipo_market_rules(row)
    issue_price = to_number(row.get("ISSUE_PRICE") or row.get("ONLINE_APPLY_PRICE"))
    online_apply_upper = to_number(row.get("ONLINE_APPLY_UPPER"))
    unit_shares = int(rules["subscription_unit_shares"])
    pending_fields = [
        field
        for field, value in (
            ("issue_price", issue_price),
            ("listing_date", ipo_calendar_date(row.get("LISTING_DATE"))),
            ("online_subscription_limit_shares", online_apply_upper),
        )
        if value is None
    ]
    item = {
        "security_code": clean_value(row.get("SECURITY_CODE")),
        "security_name": clean_value(
            row.get("SECURITY_NAME_ABBR") or row.get("SECURITY_NAME")
        ),
        "subscription_code": clean_value(row.get("APPLY_CODE")),
        "market": clean_value(row.get("MARKET") or row.get("TRADE_MARKET"))
        or (
            {
                "SSE": "上海证券交易所",
                "SZSE": "深圳证券交易所",
                "BSE": "北京证券交易所",
            }[rules["exchange"]]
        ),
        "subscription_stage": ipo_subscription_stage(row, today),
        "subscription_date": ipo_calendar_date(row.get("APPLY_DATE")),
        "allocation_number_date": ipo_calendar_date(row.get("ASSIGN_DATE")),
        "ballot_result_date": ipo_calendar_date(
            row.get("BALLOT_NUM_DATE") or row.get("RESULT_NOTICE_DATE")
        ),
        "payment_date": ipo_calendar_date(
            row.get("BALLOT_PAY_DATE") or row.get("ONLINE_PAY_DATE")
        ),
        "listing_date": ipo_calendar_date(row.get("LISTING_DATE")),
        "issue_price_cny": issue_price,
        "online_subscription_limit_shares": int(online_apply_upper)
        if online_apply_upper is not None
        else None,
        "subscription_unit_shares": unit_shares,
        "maximum_subscription_cash_cny": (
            round(online_apply_upper * issue_price, 2)
            if online_apply_upper is not None and issue_price is not None
            else None
        ),
        "maximum_subscription_market_value_requirement_cny": (
            int(
                online_apply_upper
                / unit_shares
                * rules["market_value_per_subscription_unit_cny"]
            )
            if online_apply_upper is not None
            and rules["market_value_per_subscription_unit_cny"] is not None
            else None
        ),
        "eligibility_rules": rules,
        "personal_eligibility_status": "not_evaluated_without_brokerage_account_and_permissions",
        "pending_fields": pending_fields,
        "source_updated_at": ipo_calendar_date(row.get("UP_DATE")),
    }
    if detail_level == "raw":
        item.update(
            {
                "online_issue_shares": int(to_number(row.get("ONLINE_ISSUE_NUM")) or 0)
                or None,
                "issue_method": clean_value(row.get("ISSUE_WAY")),
                "main_business": clean_value(row.get("MAIN_BUSINESS")),
                "provider_information_code": clean_value(row.get("INFO_CODE")),
                "provider_issue_state": clean_value(row.get("ISSUE_STATE")),
            }
        )
    return item


def get_ipo_subscription_status_data(
    symbol_or_name: str | None,
    days_ahead: int,
    days_back: int,
    limit: int,
    detail_level: str,
) -> dict[str, Any]:
    query = normalize_ipo_query(symbol_or_name)
    route = get_ipo_calendar_route(query, 100 if query is None else limit)
    rows = route["rows"]
    today = datetime.now(MARKET_TIMEZONE).date()
    range_start = (today - timedelta(days=days_back)).isoformat()
    range_end = (today + timedelta(days=days_ahead)).isoformat()
    if query:
        selected = rows[:limit]
    else:
        selected = [
            row
            for row in rows
            if (apply_date := ipo_calendar_date(row.get("APPLY_DATE")))
            and range_start <= apply_date <= range_end
        ][:limit]
    if query and not selected:
        raise HTTPException(
            status_code=404, detail=f"No public IPO calendar record found for {query}."
        )
    items = [build_ipo_subscription_item(row, detail_level) for row in selected]
    pending_fields = sorted(
        {
            f"{item.get('security_code') or item.get('security_name')}:{field}"
            for item in items
            for field in item.get("pending_fields") or []
        }
    )
    source_update_dates = sorted(
        str(item["source_updated_at"])
        for item in items
        if item.get("source_updated_at")
    )
    return {
        "query": query,
        "schedule_range": {"start": range_start, "end": range_end}
        if query is None
        else None,
        "count": len(items),
        "items": items,
        "personalized_eligibility": "not_available_without_brokerage_account_market_value_and_board_permissions",
        "rule_source_urls": sorted(
            {item["eligibility_rules"]["official_rule_url"] for item in items}
        ),
        "source": [route["source"]],
        "source_updated_at": source_update_dates[-1] if source_update_dates else None,
        "source_errors": normalize_source_errors(route.get("source_errors")),
        "missing_fields": pending_fields,
        "detail_level": detail_level,
        "data_status": "partial_data" if pending_fields else "full_data",
        "queried_at": now_iso(),
        "note": "Public schedule and rule facts only. Issue price, listing date, and issuer limits can be pending or revised; confirm the latest issuer announcement and brokerage screen before submitting. The tool cannot see account market value, permissions, prior applications, or winning allocations.",
    }


FUND_API_BASE = "https://fundmobapi.eastmoney.com/FundMNewApi"
FUND_API_DEVICE_ID = "00000000-0000-0000-0000-000000000000"


def normalize_fund_code(fund_code: str) -> str:
    normalized = str(fund_code or "").strip()
    if not SYMBOL_PATTERN.fullmatch(normalized):
        raise HTTPException(
            status_code=400, detail="fund_code must be a six-digit public fund code."
        )
    return normalized


def get_eastmoney_fund_component(fund_code: str, endpoint: str) -> dict[str, Any]:
    parameters = {
        "FCODE": fund_code,
        "appType": "ttjj",
        "deviceid": FUND_API_DEVICE_ID,
        "plat": "Iphone",
        "product": "EFund",
        "serverVersion": "6.3.8",
        "version": "6.3.8",
    }
    payload = read_public_json(
        f"{FUND_API_BASE}/{endpoint}?{urlencode(parameters)}",
        "https://fund.eastmoney.com/",
        timeout=3,
        attempts=2,
    )
    if not isinstance(payload, dict) or payload.get("Success") is False:
        raise HTTPException(
            status_code=502, detail=f"Unexpected fund response from {endpoint}."
        )
    return payload


def get_cached_fund_component(fund_code: str, endpoint: str) -> dict[str, Any]:
    return get_cached_component_with_stale(
        cache_key(
            "eastmoney_fund_component",
            {"fund_code": fund_code, "endpoint": endpoint},
        ),
        1800,
        86400,
        lambda: get_eastmoney_fund_component(fund_code, endpoint),
    )


def fund_component_date(
    payload: dict[str, Any], rows: list[dict[str, Any]], field: str
) -> str | None:
    expansion = clean_value(payload.get("Expansion"))
    if expansion and re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(expansion)):
        return str(expansion)
    return next((str(row[field]) for row in rows if clean_value(row.get(field))), None)


def get_fund_exposure_data(
    fund_code: str,
    holdings_limit: int,
    detail_level: str,
    look_through_depth: int = 1,
) -> dict[str, Any]:
    fund_code = normalize_fund_code(fund_code)
    loaders = {
        "basic_information": lambda: get_cached_fund_component(
            fund_code, "FundMNNBasicInformation"
        ),
        "holdings": lambda: get_cached_fund_component(
            fund_code, "FundMNInverstPosition"
        ),
        "industry_distribution": lambda: get_cached_fund_component(
            fund_code, "FundMNSectorAllocation"
        ),
        "asset_allocation": lambda: get_cached_fund_component(
            fund_code, "FundMNAssetAllocationNew"
        ),
    }
    results, component_status, source_errors = collect_components(
        loaders, 7, FUND_COMPONENT_EXECUTOR
    )
    if not results:
        raise HTTPException(
            status_code=502,
            detail=f"All public fund exposure sources failed: {fund_code}",
        )

    basic = (results.get("basic_information") or {}).get("Datas") or {}
    raw_holdings_container = (results.get("holdings") or {}).get("Datas") or {}
    raw_holdings = (
        raw_holdings_container.get("fundStocks") or []
        if isinstance(raw_holdings_container, dict)
        else []
    )
    holdings = []
    for row in raw_holdings:
        weight = to_number(row.get("JZBL"))
        raw_security_code = clean_value(row.get("GPDM"))
        provider_market_code = clean_value(row.get("TEXCH"))
        if not raw_security_code or weight is None:
            continue
        provider_identifier = (
            f"{provider_market_code}:{raw_security_code}"
            if provider_market_code
            else str(raw_security_code)
        )
        mainland_symbol = (
            str(raw_security_code)
            if provider_market_code in {"1", "2"}
            and SYMBOL_PATTERN.fullmatch(str(raw_security_code))
            else None
        )
        holdings.append(
            {
                "identifier": mainland_symbol or provider_identifier,
                "symbol": mainland_symbol,
                "provider_security_code": str(raw_security_code),
                "provider_market_code": provider_market_code,
                "provider_security_identifier": provider_identifier,
                "name": clean_value(row.get("GPJC")),
                "weight_pct": weight,
                "change_from_previous_disclosure_pct_points": to_number(
                    row.get("PCTNVCHG")
                ),
                "provider_industry_code": clean_value(row.get("INDEXCODE")),
                "provider_industry_name": clean_value(row.get("INDEXNAME")),
            }
        )
    holdings.sort(key=lambda item: item["weight_pct"], reverse=True)
    holdings = holdings[:holdings_limit]

    raw_industries = (results.get("industry_distribution") or {}).get("Datas") or []
    industries = [
        {
            "industry_name": clean_value(row.get("HYMC")),
            "weight_pct": to_number(row.get("ZJZBL")),
            "reported_market_value_10k_cny": to_number(row.get("SZ")),
        }
        for row in raw_industries
        if clean_value(row.get("HYMC"))
        and str(row.get("HYMC")) != "合计"
        and to_number(row.get("ZJZBL")) is not None
        and to_number(row.get("ZJZBL")) > 0
    ]
    industries.sort(key=lambda item: item["weight_pct"], reverse=True)

    raw_allocation = (results.get("asset_allocation") or {}).get("Datas") or []
    allocation_row = raw_allocation[0] if raw_allocation else {}
    asset_allocation = {
        "stock_pct": to_number(allocation_row.get("GP")),
        "bond_pct": to_number(allocation_row.get("ZQ")),
        "cash_pct": to_number(allocation_row.get("HB")),
        "other_pct": to_number(allocation_row.get("QT")),
        "fund_pct": to_number(allocation_row.get("JJ")),
        "total_assets_100m_cny": to_number(allocation_row.get("JZC")),
    }
    underlying_fund_code = (
        clean_value(raw_holdings_container.get("ETFCODE"))
        if isinstance(raw_holdings_container, dict)
        else None
    )
    underlying_fund_name = (
        clean_value(raw_holdings_container.get("ETFSHORTNAME"))
        if isinstance(raw_holdings_container, dict)
        else None
    )
    if (
        not underlying_fund_code
        or not SYMBOL_PATTERN.fullmatch(str(underlying_fund_code))
        or str(underlying_fund_code) == fund_code
    ):
        underlying_fund_code = None
        underlying_fund_name = None
    underlying_fund_weight_pct = (
        asset_allocation.get("fund_pct") if underlying_fund_code else None
    )
    look_through_holdings: list[dict[str, Any]] = []
    look_through_source_errors: list[dict[str, Any]] = []
    look_through_status = "not_applicable"
    if underlying_fund_code:
        look_through_status = "depth_limit_reached"
        if look_through_depth > 0:
            try:
                underlying_payload = get_cached_fund_exposure_data(
                    str(underlying_fund_code), holdings_limit, "raw", 0
                )
                for item in underlying_payload.get("top_holdings") or []:
                    child_weight = to_number(item.get("weight_pct"))
                    if child_weight is None or underlying_fund_weight_pct is None:
                        continue
                    look_through_holdings.append(
                        {
                            **item,
                            "weight_pct": round(
                                underlying_fund_weight_pct * child_weight / 100, 8
                            ),
                            "underlying_fund_holding_weight_pct": child_weight,
                            "underlying_fund_code": str(underlying_fund_code),
                        }
                    )
                look_through_source_errors = normalize_source_errors(
                    underlying_payload.get("source_errors")
                )
                look_through_status = (
                    "available" if look_through_holdings else "partial_data"
                )
            except HTTPException as exc:
                look_through_status = "unavailable"
                look_through_source_errors.append(
                    {
                        "source": f"underlying_fund:{underlying_fund_code}",
                        "error_type": "upstream_failure",
                        "message": str(exc.detail),
                    }
                )
    allocation_sum = sum(
        value or 0 for key, value in asset_allocation.items() if key.endswith("_pct")
    )
    holdings_date = fund_component_date(
        results.get("holdings") or {}, raw_holdings, "FSRQ"
    )
    industry_date = fund_component_date(
        results.get("industry_distribution") or {}, raw_industries, "FSRQ"
    )
    allocation_date = fund_component_date(
        results.get("asset_allocation") or {}, raw_allocation, "FSRQ"
    )
    disclosure_dates = sorted(
        {date for date in (holdings_date, industry_date, allocation_date) if date}
    )
    missing_fields = []
    if not holdings:
        missing_fields.append("top_holdings")
    if not industries:
        missing_fields.append("industry_distribution")
    if not any(
        value is not None
        for key, value in asset_allocation.items()
        if key.endswith("_pct")
    ):
        missing_fields.append("asset_allocation")
    if underlying_fund_code and look_through_depth > 0 and not look_through_holdings:
        missing_fields.append("look_through_holdings")
    detailed_holdings = holdings
    if detail_level == "summary":
        detailed_holdings = [
            {
                key: item.get(key)
                for key in (
                    "identifier",
                    "symbol",
                    "name",
                    "weight_pct",
                    "provider_industry_name",
                )
            }
            for item in holdings
        ]
    nested_errors = [
        error
        for payload in results.values()
        if isinstance(payload, dict)
        for error in normalize_source_errors(payload.get("source_errors"))
    ]
    all_source_errors = [*source_errors, *nested_errors, *look_through_source_errors]
    return {
        "fund_code": fund_code,
        "fund_name": clean_value(basic.get("SHORTNAME"))
        if isinstance(basic, dict)
        else None,
        "fund_company": clean_value(basic.get("JJGS"))
        if isinstance(basic, dict)
        else None,
        "established_date": clean_value(basic.get("ESTABDATE"))
        if isinstance(basic, dict)
        else None,
        "latest_nav": to_number(basic.get("DWJZ")) if isinstance(basic, dict) else None,
        "nav_date": clean_value(basic.get("FSRQ")) if isinstance(basic, dict) else None,
        "disclosure_dates": disclosure_dates,
        "holdings_disclosure_date": holdings_date,
        "industry_disclosure_date": industry_date,
        "asset_allocation_date": allocation_date,
        "asset_allocation": asset_allocation,
        "asset_allocation_reported_sum_pct": round(allocation_sum, 4),
        "top_holdings": detailed_holdings,
        "top_holdings_count": len(holdings),
        "top_holdings_reported_weight_pct": round(
            sum(item["weight_pct"] for item in holdings), 4
        ),
        "holdings_scope": "latest_top_holdings_disclosed_by_public_fund_api_not_a_complete_position_book",
        "underlying_fund_code": underlying_fund_code,
        "underlying_fund_name": underlying_fund_name,
        "underlying_fund_weight_pct": underlying_fund_weight_pct,
        "look_through_holdings": (
            look_through_holdings
            if detail_level == "raw"
            else [
                {
                    key: item.get(key)
                    for key in (
                        "identifier",
                        "symbol",
                        "name",
                        "weight_pct",
                        "underlying_fund_holding_weight_pct",
                        "underlying_fund_code",
                        "provider_industry_name",
                    )
                }
                for item in look_through_holdings
            ]
        ),
        "look_through_holdings_reported_weight_pct": round(
            sum(item["weight_pct"] for item in look_through_holdings), 8
        ),
        "look_through_status": look_through_status,
        "look_through_scope": "one_explicit_provider_link_to_the_underlying_fund_then_its_latest_public_top_holdings_only",
        "industry_distribution": industries,
        "component_status": component_status,
        "source": ["eastmoney_public_fund_api"],
        "source_errors": all_source_errors,
        "missing_fields": missing_fields,
        "detail_level": detail_level,
        "data_status": (
            "full_data"
            if not all_source_errors and not missing_fields
            else "partial_data"
        ),
        "queried_at": now_iso(),
        "note": "Latest disclosed fund facts only. For an explicitly linked feeder fund, look_through_holdings makes one bounded hop into the underlying fund and scales only its public top holdings; undisclosed positions are not inferred. Weights are not recommendations.",
    }


def get_cached_fund_exposure_data(
    fund_code: str,
    holdings_limit: int,
    detail_level: str,
    look_through_depth: int = 1,
) -> dict[str, Any]:
    normalized_code = normalize_fund_code(fund_code)
    return get_cached_component_with_stale(
        cache_key(
            "fund_exposure_internal",
            {
                "fund_code": normalized_code,
                "holdings_limit": holdings_limit,
                "detail_level": detail_level,
                "look_through_depth": look_through_depth,
            },
        ),
        1800,
        86400,
        lambda: get_fund_exposure_data(
            normalized_code, holdings_limit, detail_level, look_through_depth
        ),
    )


def get_fast_portfolio_security_reference(symbol: str) -> dict[str, Any]:
    symbol = normalize_symbol(symbol)
    recent_reference = get_cached_tool_snapshot(
        cache_key("security_reference_internal", {"symbol": symbol}), 604800
    )
    if recent_reference is not None:
        data, cache = recent_reference
        data["reference_cache_age_seconds"] = cache["cache_age_seconds"]
        return data

    reference_future = SECURITY_REFERENCE_EXECUTOR.submit(
        get_resilient_security_reference_data, symbol
    )

    def load_quote_identity() -> dict[str, Any]:
        quote, source, source_errors = get_fastest_public_quote(symbol)
        return {
            "symbol": symbol,
            "name": clean_value(quote.get("name")),
            "industry": None,
            "source": source,
            "source_errors": source_errors,
            "identity_scope": "fast_public_quote_name_without_industry_reference",
        }

    try:
        identity = get_cached_component_with_stale(
            cache_key("portfolio_security_identity", {"symbol": symbol}),
            30,
            300,
            load_quote_identity,
        )
    except HTTPException:
        return reference_future.result()
    if reference_future.done():
        try:
            return reference_future.result()
        except HTTPException:
            return identity
    reference_future.add_done_callback(consume_background_future)
    return identity


def normalized_portfolio_positions(
    positions: list[dict[str, Any]], normalize_weights: bool
) -> tuple[list[dict[str, Any]], float]:
    if not positions:
        raise HTTPException(
            status_code=400, detail="positions must contain at least one position."
        )
    if len(positions) > 20:
        raise HTTPException(
            status_code=400, detail="At most 20 portfolio positions are supported."
        )
    combined: dict[tuple[str, str], dict[str, Any]] = {}
    for raw in positions:
        if not isinstance(raw, dict):
            raise HTTPException(
                status_code=400, detail="Each position must be an object."
            )
        identifier = str(
            raw.get("identifier") or raw.get("symbol") or raw.get("fund_code") or ""
        ).strip()
        if not SYMBOL_PATTERN.fullmatch(identifier):
            raise HTTPException(
                status_code=400,
                detail="Each position identifier must be a six-digit code.",
            )
        weight = to_number(raw.get("weight_pct"))
        if weight is None or weight <= 0:
            raise HTTPException(
                status_code=400, detail=f"weight_pct must be positive for {identifier}."
            )
        asset_type = str(raw.get("asset_type") or "auto").strip().lower()
        if asset_type not in {"auto", "fund", "stock"}:
            raise HTTPException(
                status_code=400, detail="asset_type must be auto, fund, or stock."
            )
        if asset_type == "auto":
            security = security_metadata(identifier)
            asset_type = (
                "fund" if security["security_type"] in {"etf", "lof"} else "stock"
            )
        key = (identifier, asset_type)
        combined.setdefault(
            key,
            {
                "identifier": identifier,
                "asset_type": asset_type,
                "input_weight_pct": 0.0,
            },
        )
        combined[key]["input_weight_pct"] += weight
    normalized = list(combined.values())
    total = sum(item["input_weight_pct"] for item in normalized)
    if not normalize_weights and total > 100.0001:
        raise HTTPException(
            status_code=400,
            detail="Total weight_pct must not exceed 100 when normalize_weights is false.",
        )
    factor = 100 / total if normalize_weights else 1
    for item in normalized:
        item["portfolio_weight_pct"] = round(item["input_weight_pct"] * factor, 8)
    return normalized, total


def get_portfolio_exposure_data(
    positions: list[dict[str, Any]],
    normalize_weights: bool,
    holdings_limit: int,
    detail_level: str,
) -> dict[str, Any]:
    normalized, input_total = normalized_portfolio_positions(
        positions, normalize_weights
    )
    fund_positions = [item for item in normalized if item["asset_type"] == "fund"]
    stock_positions = [item for item in normalized if item["asset_type"] == "stock"]
    if len(fund_positions) > 10:
        raise HTTPException(
            status_code=400,
            detail="At most 10 fund positions can be looked through per request.",
        )
    loaders = {
        **{
            f"fund:{item['identifier']}": lambda item=item: (
                get_cached_fund_exposure_data(item["identifier"], holdings_limit, "raw")
            )
            for item in fund_positions
        },
        **{
            f"stock:{item['identifier']}": lambda item=item: (
                get_fast_portfolio_security_reference(item["identifier"])
            )
            for item in stock_positions
        },
    }
    results, component_status, source_errors = (
        collect_components(loaders, 8, COMPOSITE_TOOL_EXECUTOR)
        if loaders
        else ({}, {}, [])
    )

    underlying: dict[str, dict[str, Any]] = {}
    known_underlying_industry_exposure: dict[str, float] = {}
    fund_reported_industry_exposure: dict[str, float] = {}
    allocation = {
        "stock_pct": 0.0,
        "bond_pct": 0.0,
        "cash_pct": 0.0,
        "other_pct": 0.0,
        "fund_pct": 0.0,
    }
    unresolved_weight = 0.0
    fund_disclosure_dates: dict[str, str | None] = {}
    position_results = []
    child_source_errors: list[dict[str, Any]] = []
    child_missing_fields: list[str] = []
    partial_child_components: list[str] = []

    def add_underlying(
        identifier: str,
        symbol: str | None,
        name: Any,
        contribution: float,
        source_identifier: str,
        through_type: str,
    ) -> None:
        entry = underlying.setdefault(
            identifier,
            {
                "identifier": identifier,
                "symbol": symbol,
                "name": clean_value(name),
                "exposure_pct": 0.0,
                "sources": [],
            },
        )
        if not entry.get("name") and clean_value(name):
            entry["name"] = clean_value(name)
        entry["exposure_pct"] += contribution
        entry["sources"].append(
            {
                "position_identifier": source_identifier,
                "through_type": through_type,
                "contribution_pct": round(contribution, 8),
            }
        )

    for position in normalized:
        identifier = position["identifier"]
        weight = position["portfolio_weight_pct"]
        component_key = f"{position['asset_type']}:{identifier}"
        payload = results.get(component_key)
        if position["asset_type"] == "stock":
            allocation["stock_pct"] += weight
            add_underlying(
                identifier,
                identifier,
                (payload or {}).get("name"),
                weight,
                identifier,
                "direct_stock",
            )
            industry = clean_value((payload or {}).get("industry"))
            if not industry:
                child_missing_fields.append(f"{component_key}:industry")
            for error in normalize_source_errors((payload or {}).get("source_errors")):
                child_source_errors.append(
                    {
                        **error,
                        "source": f"{component_key}/{error.get('source') or 'public_quote_source'}",
                    }
                )
            if industry:
                known_underlying_industry_exposure[str(industry)] = (
                    known_underlying_industry_exposure.get(str(industry), 0.0) + weight
                )
            position_results.append(
                {
                    **position,
                    "status": "available" if payload else "partial_data",
                    "name": clean_value((payload or {}).get("name")),
                    "industry": industry,
                }
            )
            continue

        fund_disclosure_dates[identifier] = (payload or {}).get(
            "holdings_disclosure_date"
        )
        if not payload:
            unresolved_weight += weight
            position_results.append({**position, "status": "unavailable"})
            continue
        child_status = str(payload.get("data_status") or "")
        component_status.setdefault(component_key, {})["child_data_status"] = (
            child_status or None
        )
        if child_status and child_status != "full_data":
            partial_child_components.append(component_key)
        for error in normalize_source_errors(payload.get("source_errors")):
            child_source_errors.append(
                {
                    **error,
                    "source": f"{component_key}/{error.get('source') or 'public_fund_source'}",
                }
            )
        child_missing_fields.extend(
            f"{component_key}:{field}" for field in payload.get("missing_fields") or []
        )
        fund_allocation = payload.get("asset_allocation") or {}
        known_allocation = 0.0
        for key in allocation:
            fund_value = to_number(fund_allocation.get(key))
            if fund_value is None:
                continue
            contribution = weight * fund_value / 100
            allocation[key] += contribution
            known_allocation += contribution
        unresolved_weight += max(0.0, weight - known_allocation)
        holding_contribution = 0.0
        for holding in payload.get("top_holdings") or []:
            holding_weight = to_number(holding.get("weight_pct"))
            holding_identifier = clean_value(
                holding.get("identifier")
                or holding.get("provider_security_identifier")
                or holding.get("symbol")
            )
            holding_symbol = clean_value(holding.get("symbol"))
            if holding_identifier is None or holding_weight is None:
                continue
            contribution = weight * holding_weight / 100
            holding_contribution += contribution
            add_underlying(
                str(holding_identifier),
                str(holding_symbol) if holding_symbol else None,
                holding.get("name"),
                contribution,
                identifier,
                "fund_top_holding",
            )
            holding_industry = clean_value(holding.get("provider_industry_name"))
            if holding_industry:
                known_underlying_industry_exposure[str(holding_industry)] = (
                    known_underlying_industry_exposure.get(str(holding_industry), 0.0)
                    + contribution
                )
        look_through_contribution = 0.0
        for holding in payload.get("look_through_holdings") or []:
            effective_weight = to_number(holding.get("weight_pct"))
            holding_identifier = clean_value(
                holding.get("identifier")
                or holding.get("provider_security_identifier")
                or holding.get("symbol")
            )
            holding_symbol = clean_value(holding.get("symbol"))
            if holding_identifier is None or effective_weight is None:
                continue
            contribution = weight * effective_weight / 100
            look_through_contribution += contribution
            add_underlying(
                str(holding_identifier),
                str(holding_symbol) if holding_symbol else None,
                holding.get("name"),
                contribution,
                identifier,
                "fund_underlying_fund_top_holding",
            )
            holding_industry = clean_value(holding.get("provider_industry_name"))
            if holding_industry:
                known_underlying_industry_exposure[str(holding_industry)] = (
                    known_underlying_industry_exposure.get(str(holding_industry), 0.0)
                    + contribution
                )
        for industry in payload.get("industry_distribution") or []:
            industry_weight = to_number(industry.get("weight_pct"))
            industry_name = clean_value(industry.get("industry_name"))
            if industry_name and industry_weight is not None:
                fund_reported_industry_exposure[str(industry_name)] = (
                    fund_reported_industry_exposure.get(str(industry_name), 0.0)
                    + weight * industry_weight / 100
                )
        position_results.append(
            {
                **position,
                "status": payload.get("data_status"),
                "name": payload.get("fund_name"),
                "holdings_disclosure_date": payload.get("holdings_disclosure_date"),
                "top_holdings_covered_portfolio_pct": round(holding_contribution, 8),
                "underlying_fund_code": payload.get("underlying_fund_code"),
                "look_through_status": payload.get("look_through_status"),
                "look_through_covered_portfolio_pct": round(
                    look_through_contribution, 8
                ),
            }
        )

    underlying_items = []
    for item in underlying.values():
        item["exposure_pct"] = round(item["exposure_pct"], 8)
        item["source_position_count"] = len(
            {source["position_identifier"] for source in item["sources"]}
        )
        underlying_items.append(item)
    underlying_items.sort(key=lambda item: item["exposure_pct"], reverse=True)
    overlaps = [item for item in underlying_items if item["source_position_count"] >= 2]
    industries = [
        {"industry_name": name, "exposure_pct": round(value, 8)}
        for name, value in sorted(
            known_underlying_industry_exposure.items(),
            key=lambda item: item[1],
            reverse=True,
        )
    ]
    reported_fund_industries = [
        {"industry_name": name, "exposure_pct": round(value, 8)}
        for name, value in sorted(
            fund_reported_industry_exposure.items(),
            key=lambda item: item[1],
            reverse=True,
        )
    ]
    allocation = {key: round(value, 8) for key, value in allocation.items()}
    disclosure_values = sorted(date for date in fund_disclosure_dates.values() if date)
    conflicts = []
    if len(set(disclosure_values)) > 1:
        conflicts.append(
            {
                "type": "fund_disclosure_date_difference",
                "dates_by_fund": fund_disclosure_dates,
                "note": "Fund look-through weights come from different public disclosure dates.",
            }
        )
    missing_fields = [
        key
        for key, status in component_status.items()
        if status.get("status") == "unavailable"
    ] + child_missing_fields
    all_source_errors = [*source_errors, *child_source_errors]
    top_exposures = underlying_items if detail_level == "raw" else underlying_items[:10]
    top_values = [item["exposure_pct"] for item in underlying_items]
    represented_weight = sum(item["portfolio_weight_pct"] for item in normalized)
    disclosed_underlying_weight = sum(top_values)
    sources = sorted(
        {
            source
            for payload in results.values()
            if isinstance(payload, dict)
            for source in normalize_sources(payload.get("source"))
        }
    )
    return {
        "input_position_count": len(positions),
        "combined_position_count": len(normalized),
        "input_weight_total_pct": round(input_total, 8),
        "weights_normalized": normalize_weights,
        "positions": position_results,
        "asset_allocation": allocation,
        "unresolved_asset_allocation_weight_pct": round(unresolved_weight, 8),
        "represented_position_weight_pct": round(represented_weight, 8),
        "unallocated_input_weight_pct": round(max(0.0, 100 - represented_weight), 8),
        "disclosed_underlying_covered_weight_pct": round(
            disclosed_underlying_weight, 8
        ),
        "not_looked_through_position_weight_pct": round(
            max(0.0, represented_weight - disclosed_underlying_weight), 8
        ),
        "industry_exposure": industries,
        "industry_exposure_scope": "direct stocks plus provider industry labels on disclosed fund top holdings; provider levels can differ and undisclosed holdings are excluded",
        "fund_reported_industry_exposure": reported_fund_industries,
        "fund_reported_industry_exposure_scope": "portfolio-weighted broad industry allocations reported by each fund; direct stocks are excluded because their classification level is not comparable",
        "underlying_exposure": top_exposures,
        "underlying_exposure_scope": "direct stocks, each fund's public top holdings, and one explicitly linked underlying fund's public top holdings; undisclosed holdings are not inferred",
        "overlapping_underlyings": overlaps if detail_level == "raw" else overlaps[:10],
        "concentration": {
            "top_1_disclosed_underlying_pct": round(sum(top_values[:1]), 8),
            "top_5_disclosed_underlyings_pct": round(sum(top_values[:5]), 8),
            "top_10_disclosed_underlyings_pct": round(sum(top_values[:10]), 8),
            "scope": "known direct stocks and disclosed top holdings, including one explicit underlying-fund hop",
        },
        "fund_disclosure_dates": fund_disclosure_dates,
        "component_status": component_status,
        "partial_child_components": sorted(set(partial_child_components)),
        "source": sources,
        "source_errors": all_source_errors,
        "missing_fields": missing_fields,
        "conflicts": conflicts,
        "detail_level": detail_level,
        "data_status": (
            "full_data"
            if not all_source_errors
            and not missing_fields
            and not conflicts
            and not partial_child_components
            and unresolved_weight <= 0.0001
            else "partial_data"
        ),
        "queried_at": now_iso(),
        "note": "Mechanical look-through aggregation only. Fund-of-funds allocation is reported as fund_pct and is not recursively expanded. The tool does not access a brokerage account, infer undisclosed holdings, score diversification, or make a trading recommendation.",
    }


def get_fastest_index_component() -> dict[str, Any]:
    source_getters = (
        ("eastmoney", get_eastmoney_indices),
        ("tencent", get_tencent_indices),
        ("sina", get_sina_indices),
    )
    executor = ThreadPoolExecutor(max_workers=len(source_getters))
    futures = {executor.submit(getter): source for source, getter in source_getters}
    pending = set(futures)
    successes: list[tuple[str, list[dict[str, Any]]]] = []
    errors: list[str] = []
    deadline = perf_counter() + 8.5
    try:
        while pending:
            remaining = deadline - perf_counter()
            if remaining <= 0:
                break
            completed, pending = wait(
                pending,
                timeout=remaining,
                return_when=FIRST_COMPLETED,
            )
            if not completed:
                break
            for future in completed:
                source = futures[future]
                try:
                    rows = future.result()
                    if not rows:
                        raise HTTPException(
                            status_code=502,
                            detail=f"{source} returned no major-index rows.",
                        )
                    successes.append((source, rows))
                except HTTPException as exc:
                    errors.append(f"{source}: {exc.detail}")
                except Exception as exc:  # pragma: no cover - defensive source boundary
                    errors.append(f"{source}: {exc}")

            complete_success = next(
                (
                    item
                    for preferred_source in ("eastmoney", "tencent")
                    for item in successes
                    if item[0] == preferred_source
                    and PRIMARY_INDEX_SYMBOLS
                    <= {str(row.get("symbol")) for row in item[1]}
                    and len(item[1]) >= 9
                ),
                None,
            )
            if complete_success:
                return {
                    "indices": complete_success[1],
                    "source": complete_success[0],
                    "source_errors": errors,
                }
            rich_source_pending = any(
                futures[future] in {"eastmoney", "tencent"} for future in pending
            )
            if successes and not rich_source_pending:
                break

        for future in pending:
            future.cancel()
            errors.append(
                f"{futures[future]}: index request exceeded the 8.5 second budget"
            )
    finally:
        executor.shutdown(wait=False, cancel_futures=True)

    if successes:
        source, rows = min(
            successes,
            key=lambda item: {"eastmoney": 0, "tencent": 1, "sina": 2}[item[0]],
        )
        return {"indices": rows, "source": source, "source_errors": errors}
    raise HTTPException(status_code=502, detail="; ".join(errors))


def get_overview_board_component(limit: int) -> dict[str, Any]:
    def primary():
        rows = get_eastmoney_industry_boards(500)
        if not rows:
            raise HTTPException(502, "Eastmoney returned no industry-board rows")
        return rows

    rows, source, errors = prefer_primary_public_source(
        ("eastmoney_industry", primary),
        ("sina_industry_public", lambda: parse_sina_industries(read_market_text(
            "https://money.finance.sina.com.cn/q/view/newSinaHy.php",
            "https://finance.sina.com.cn/", 3,
        ))),
        timeout_seconds=7.5,
        executor=OVERVIEW_RECOVERY_EXECUTOR,
    )
    is_fallback = source == "sina_industry_public"
    return {
        "boards": rows[:limit],
        "board_universe_current_summary": summarize_change_participation(rows),
        "board_universe_count": len(rows),
        "board_universe_scope": (
            "sina_industry_classification_not_shenwan; source_timestamp_unavailable"
            if is_fallback else
            "provider_industry_board_universe_with_disclosed_or_unlabeled_levels"
        ),
        "source": source,
        "source_errors": errors,
        "data_status": "partial_data" if is_fallback else "full_data",
        "source_time_status": "not_provided_by_source" if is_fallback else "see_rows",
    }


def get_eastmoney_market_aggregate() -> dict[str, Any]:
    query = urlencode(
        {
            "fltt": 2,
            "invt": 2,
            "fields": "f6,f12,f13,f14,f104,f105,f106,f124",
            "secids": "1.000002,0.399107,0.899050",
        }
    )
    hosts = (
        "push2.eastmoney.com",
        "push2delay.eastmoney.com",
        "82.push2.eastmoney.com",
    )
    executor = PUBLIC_SOURCE_EXECUTOR
    futures = {
        executor.submit(
            read_public_json,
            f"https://{host}/api/qt/ulist.np/get?{query}",
            "https://quote.eastmoney.com/",
            3,
            1,
        ): host
        for host in hosts
    }
    pending = set(futures)
    payload: dict[str, Any] | None = None
    errors: list[str] = []
    deadline = perf_counter() + 4.5
    try:
        while pending and payload is None:
            remaining = deadline - perf_counter()
            if remaining <= 0:
                break
            completed, pending = wait(
                pending,
                timeout=remaining,
                return_when=FIRST_COMPLETED,
            )
            if not completed:
                break
            for future in completed:
                host = futures[future]
                try:
                    candidate = future.result()
                    validate_eastmoney_aggregate(candidate)
                    payload = candidate
                    break
                except HTTPException as exc:
                    errors.append(f"{host}: {exc.detail}")
                except Exception as exc:  # pragma: no cover - defensive source boundary
                    errors.append(f"{host}: {exc}")
    finally:
        for future in pending:
            future.add_done_callback(consume_background_future)
            future.cancel()
    if payload is None:
        raise HTTPException(
            status_code=502,
            detail="Fast market aggregate unavailable within 4.5 seconds: "
            + "; ".join(errors),
        )
    rows = ((payload.get("data") or {}).get("diff")) or []
    exchange_by_symbol = {"000002": "SSE", "399107": "SZSE", "899050": "BSE"}
    parsed: dict[str, dict[str, Any]] = {}
    for row in rows:
        exchange = exchange_by_symbol.get(str(row.get("f12") or ""))
        rise_count = _to_int(row.get("f104"))
        fall_count = _to_int(row.get("f105"))
        flat_count = _to_int(row.get("f106"))
        turnover = to_number(row.get("f6"))
        if not exchange or None in (rise_count, fall_count, flat_count, turnover):
            continue
        parsed[exchange] = {
            "rise_count": rise_count,
            "fall_count": fall_count,
            "flat_count": flat_count,
            "turnover": turnover,
            "market_time": market_time_from_source_update(
                format_unix_market_time(row.get("f124"))
            ),
        }
    if set(parsed) != {"SSE", "SZSE", "BSE"}:
        raise HTTPException(
            status_code=502,
            detail="Eastmoney market aggregate did not include SSE, SZSE, and BSE rows.",
        )

    unavailable_detail_fields = (
        "rise_over_3_count",
        "rise_over_5_count",
        "rise_over_7_count",
        "fall_over_3_count",
        "fall_over_5_count",
        "fall_over_7_count",
        "limit_up_count",
        "limit_down_count",
        "open_board_count",
        "consecutive_limit_up_count",
        "st_limit_up_count",
        "st_limit_down_count",
    )

    def aggregate_counts(exchange: str | None = None) -> dict[str, Any]:
        selected = [parsed[exchange]] if exchange else list(parsed.values())
        result = empty_breadth_counts()
        for key in ("rise_count", "fall_count", "flat_count"):
            result[key] = sum(item[key] for item in selected)
        result["stock_count"] = sum(
            item["rise_count"] + item["fall_count"] + item["flat_count"]
            for item in selected
        )
        for key in unavailable_detail_fields:
            result[key] = None
        return result

    market_times = [
        item["market_time"] for item in parsed.values() if item["market_time"]
    ]
    market_time = max(market_times) if market_times else None
    by_exchange_turnover = {
        exchange: parsed[exchange]["turnover"] for exchange in ("SSE", "SZSE", "BSE")
    }
    return {
        "breadth": {
            "scope": "Ordinary A-share exchange aggregates for SSE, SZSE, and BSE; detailed price-band and limit statistics require the slower security-level fallback.",
            "all_market": aggregate_counts(),
            "by_exchange": {
                exchange: aggregate_counts(exchange)
                for exchange in ("SSE", "SZSE", "BSE")
            },
            "consecutive_limit_up_status": "unavailable_without_a_historical_limit-up_pool",
        },
        "turnover": {
            "current": sum(by_exchange_turnover.values()),
            "unit": "CNY",
            "previous_trade_day_same_time": None,
            "change": None,
            "change_pct": None,
            "comparison_status": "unavailable_without_a_reliable_prior-day_market-wide_intraday_series",
            "estimated_full_day": None,
            "estimated_full_day_status": "pending_market_time_adjustment",
            "by_exchange": by_exchange_turnover,
            "top_turnover_securities": [],
            "scope": "Ordinary A-share exchange aggregates; security-level turnover ranking is unavailable on this fast path.",
        },
        "market_time": market_time,
        "row_count": aggregate_counts()["stock_count"],
        "coverage_status": "complete_exchange_aggregate",
        "source": "eastmoney_a_share_exchange_aggregate",
        "source_errors": errors,
    }


def get_legulegu_breadth_component() -> dict[str, Any]:
    parsed = parse_legulegu_breadth(read_market_text(
        "https://legulegu.com/stockdata/market-activity",
        "https://legulegu.com/", 3, encoding="utf-8",
    ))
    observed_at = datetime.fromisoformat(parsed["market_time"])
    if observed_at > datetime.now(MARKET_TIMEZONE) + timedelta(minutes=5):
        raise HTTPException(502, "Market breadth source timestamp is in the future")
    observed_counts = {key: None for key in empty_breadth_counts()}
    observed_counts.update(parsed["counts"])
    return {
        "breadth": {
            "scope": parsed["coverage"],
            "all_market": None,
            "observed_market": observed_counts,
            "by_exchange": {},
            "missing_exchanges": ["BSE"],
            "consecutive_limit_up_status": "unavailable_from_this_source",
        },
        "turnover": None,
        "market_time": parsed["market_time"],
        "row_count": parsed["counts"]["stock_count"],
        "coverage_status": "partial_SSE_SZSE_only_excludes_BSE",
        "source": "legulegu_market_activity_public",
        "source_url": "https://legulegu.com/stockdata/market-activity",
        "source_errors": [],
        "data_status": "partial_data",
        "is_stale": is_market_time_stale(parsed["market_time"]),
        "missing_fields": ["all_market_breadth", "BSE_breadth", "turnover"],
    }


def get_overview_breadth_component() -> dict[str, Any]:
    result, _, errors = prefer_primary_public_source(
        ("eastmoney_a_share_exchange_aggregate", get_eastmoney_market_aggregate),
        ("legulegu_market_activity_public", get_legulegu_breadth_component),
        timeout_seconds=7.5,
        executor=OVERVIEW_RECOVERY_EXECUTOR,
    )
    result["source_errors"] = [*errors, *result.get("source_errors", [])]
    return result


def build_market_cross_checks(
    indices: list[dict[str, Any]],
    industry_boards: list[dict[str, Any]],
    breadth: dict[str, Any] | None,
) -> dict[str, Any]:
    """Expose mechanical facts that a one-direction narrative can hide."""
    all_market = (breadth or {}).get("all_market") or {}
    rise_count = _to_int(all_market.get("rise_count"))
    fall_count = _to_int(all_market.get("fall_count"))
    fall_to_rise_ratio = (
        round(fall_count / rise_count, 4)
        if fall_count is not None and rise_count not in (None, 0)
        else None
    )

    index_changes = [
        change
        for index in indices
        if (change := to_number(index.get("change_pct"))) is not None
    ]
    primary_index_equal_weight_change_pct = (
        round(sum(index_changes) / len(index_changes), 4) if index_changes else None
    )

    relative_resilience_candidates = []
    if primary_index_equal_weight_change_pct is not None:
        for board in industry_boards:
            change_pct = to_number(board.get("change_pct"))
            if (
                change_pct is None
                or change_pct <= primary_index_equal_weight_change_pct
            ):
                continue
            relative_resilience_candidates.append(
                {
                    "symbol": board.get("symbol"),
                    "name": board.get("industry_name") or board.get("name"),
                    "change_pct": change_pct,
                    "relative_to_primary_index_equal_weight_pct_points": round(
                        change_pct - primary_index_equal_weight_change_pct, 4
                    ),
                }
            )

    coexisting_signals = []
    if rise_count is not None and fall_count is not None and fall_count > rise_count:
        coexisting_signals.append("falling_stocks_outnumber_rising_stocks")
    if relative_resilience_candidates:
        coexisting_signals.append(
            "returned_industry_boards_outperform_primary_index_equal_weight_change"
        )
    coexistence_observed = len(coexisting_signals) == 2
    return {
        "breadth_counts": {
            "rise_count": rise_count,
            "fall_count": fall_count,
            "fall_to_rise_ratio": fall_to_rise_ratio,
        },
        "primary_index_equal_weight_change_pct": primary_index_equal_weight_change_pct,
        "relative_resilience_candidates": relative_resilience_candidates,
        "coexisting_signals": coexisting_signals,
        "relationship_status": (
            "broad_weakness_and_relative_resilience_coexist"
            if coexistence_observed
            else "coexistence_not_observed_in_returned_snapshot"
        ),
        "missing_inputs": [
            name
            for name, missing in (
                ("market_breadth", rise_count is None or fall_count is None),
                ("primary_index_changes", not index_changes),
                ("industry_boards", not industry_boards),
            )
            if missing
        ],
        "scope": (
            "Mechanical cross-check over the returned breadth, primary indices, and top industry boards only. "
            "Broad weakness and relative sector resilience may coexist; neither fact cancels the other or implies a trade."
        ),
    }


MEDIUM_TERM_INDEX_PANEL = {
    "000300": "large_core",
    "000905": "mid_cap",
    "399852": "small_cap",
    "399006": "growth",
    "000922": "defensive_dividend",
}
MEDIUM_TERM_INDEX_WINDOWS = (20, 60, 120)


def get_cached_index_daily_history(symbol: str, limit: int = 130) -> dict[str, Any]:
    secid = INDEX_SECID_BY_SYMBOL[symbol]
    now = datetime.now(MARKET_TIMEZONE)
    completion_phase = (
        "after_1505" if (now.hour, now.minute) >= (15, 5) else "before_1505"
    )
    key = cache_key(
        "representative_index_daily_history",
        {
            "symbol": symbol,
            "limit": limit,
            "trade_date": now.date().isoformat(),
            "completion_phase": completion_phase,
        },
    )

    def load() -> dict[str, Any]:
        payload, _, errors = race_public_sources(
            (
                (
                    "eastmoney_index_history",
                    lambda: get_eastmoney_generic_daily_kline(secid, limit),
                ),
                (
                    "tencent_index_history",
                    lambda: get_tencent_index_daily_kline(symbol, limit),
                ),
            ),
            5,
        )
        payload["source_errors"] = [
            *normalize_source_errors(payload.get("source_errors")),
            *normalize_source_errors(errors),
        ]
        return payload

    return get_cached_component_with_stale(key, 900, 604800, load)


def _representative_index_window_metrics(
    completed_items: list[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    windows = {}
    for window in MEDIUM_TERM_INDEX_WINDOWS:
        metrics = historical_window_metrics(completed_items, window)
        windows[str(window)] = {
            key: metrics.get(key)
            for key in (
                "window_complete",
                "start_date",
                "end_date",
                "return_pct",
                "annualized_volatility_pct",
                "maximum_drawdown_pct",
                "distance_from_high_pct",
                "distance_from_low_pct",
            )
        }
    return windows


def _medium_term_path_pattern(
    coverage_sufficient: bool,
    window_summary: dict[str, dict[str, Any]],
) -> str:
    if not coverage_sufficient:
        return "insufficient_panel_coverage"

    directions = {}
    for window in MEDIUM_TERM_INDEX_WINDOWS:
        summary = window_summary.get(str(window)) or {}
        positive_share = to_number(summary.get("positive_share_pct"))
        negative_share = to_number(summary.get("negative_share_pct"))
        directions[window] = (
            "positive"
            if positive_share is not None and positive_share >= 60
            else "negative"
            if negative_share is not None and negative_share >= 60
            else "mixed"
        )
    if all(directions[window] == "positive" for window in MEDIUM_TERM_INDEX_WINDOWS):
        return "positive_across_20_60_120"
    if all(directions[window] == "negative" for window in MEDIUM_TERM_INDEX_WINDOWS):
        return "negative_across_20_60_120"
    if directions[20] == "positive" and directions[60] == directions[120] == "negative":
        return "short_repair_against_negative_60_120"
    if directions[20] == "negative" and directions[60] == directions[120] == "positive":
        return "short_pullback_with_positive_60_120"
    return "mixed_cross_index_paths"


def build_medium_term_index_background(
    histories: dict[str, dict[str, Any]],
    component_status: dict[str, dict[str, Any]],
    source_errors: list[dict[str, Any]],
    reference_time: str | None = None,
) -> dict[str, Any]:
    reference_clock = parse_market_datetime(reference_time) or datetime.now(
        MARKET_TIMEZONE
    )
    reference_iso = reference_clock.isoformat()
    panel = []
    future_bar_count = 0
    for symbol, cohort in MEDIUM_TERM_INDEX_PANEL.items():
        payload = histories.get(symbol)
        if not payload:
            continue
        by_date: dict[str, dict[str, Any]] = {}
        for item in payload.get("items") or []:
            trade_date = clean_value(item.get("date"))
            if not trade_date:
                continue
            try:
                parsed_date = date.fromisoformat(str(trade_date)[:10])
            except ValueError:
                continue
            if parsed_date > reference_clock.date():
                future_bar_count += 1
                continue
            by_date[parsed_date.isoformat()] = item
        ordered = [by_date[key] for key in sorted(by_date)]
        completed_items, excluded_incomplete = completed_daily_history(
            ordered, reference_clock
        )
        latest_date = (
            clean_value(completed_items[-1].get("date")) if completed_items else None
        )
        alignment = completed_history_alignment(latest_date, reference_iso)
        panel.append(
            {
                "identifier": f"index:{symbol}",
                "symbol": symbol,
                "name": payload.get("name") or INDEX_IDENTITY[symbol]["expected_name"],
                "cohort": cohort,
                "latest_complete_trade_date": latest_date,
                "alignment_status": alignment["status"],
                "excluded_current_incomplete_bar": excluded_incomplete,
                "windows": _representative_index_window_metrics(completed_items),
                "source": payload.get("source"),
                "source_errors": normalize_source_errors(payload.get("source_errors")),
                "served_from_stale_cache": bool(payload.get("served_from_stale_cache")),
                "data_status": (
                    "full_data"
                    if len(completed_items) >= max(MEDIUM_TERM_INDEX_WINDOWS) + 1
                    else "partial_data"
                ),
            }
        )

    date_counts: dict[str, int] = {}
    for item in panel:
        value = item.get("latest_complete_trade_date")
        if value:
            date_counts[str(value)] = date_counts.get(str(value), 0) + 1
    common_date = (
        max(date_counts, key=lambda value: (date_counts[value], value))
        if date_counts
        else None
    )
    eligible = [
        item
        for item in panel
        if item.get("latest_complete_trade_date") == common_date
        and item.get("alignment_status")
        in {"aligned_to_snapshot", "expected_intraday_one_session_lag"}
    ]
    eligible_cohorts = {str(item.get("cohort")) for item in eligible}
    balanced_panel_coverage = (
        len(eligible) >= 4
        and "large_core" in eligible_cohorts
        and bool({"mid_cap", "small_cap"} & eligible_cohorts)
        and bool({"growth", "defensive_dividend"} & eligible_cohorts)
    )
    window_summary = {}
    for window in MEDIUM_TERM_INDEX_WINDOWS:
        values = [
            value
            for item in eligible
            if (item.get("windows") or {}).get(str(window), {}).get("window_complete")
            and (
                value := to_number(
                    (item.get("windows") or {}).get(str(window), {}).get("return_pct")
                )
            )
            is not None
        ]
        window_summary[str(window)] = {
            "eligible_index_count": len(values),
            "positive_count": sum(value > 0 for value in values),
            "negative_count": sum(value < 0 for value in values),
            "flat_count": sum(value == 0 for value in values),
            "positive_share_pct": (
                round(sum(value > 0 for value in values) / len(values) * 100, 4)
                if values
                else None
            ),
            "negative_share_pct": (
                round(sum(value < 0 for value in values) / len(values) * 100, 4)
                if values
                else None
            ),
            "median_return_pct": median_number(values),
            "minimum_return_pct": min(values) if values else None,
            "maximum_return_pct": max(values) if values else None,
            "cross_sectional_range_pct_points": (
                round(max(values) - min(values), 4) if values else None
            ),
        }
    coverage_sufficient = balanced_panel_coverage and all(
        (window_summary.get(str(window)) or {}).get("eligible_index_count", 0) >= 4
        for window in MEDIUM_TERM_INDEX_WINDOWS
    )
    excluded_unaligned = [item["identifier"] for item in panel if item not in eligible]
    path_pattern = _medium_term_path_pattern(coverage_sufficient, window_summary)
    return {
        "scope": "representative_index_completed_daily_price_history",
        "point_in_time_market_breadth_available": False,
        "reference_time": reference_iso,
        "common_complete_trade_date": common_date,
        "panel": panel,
        "window_summary": window_summary,
        "mechanical_path_pattern": path_pattern,
        "coverage_status": (
            "sufficient_balanced_panel"
            if coverage_sufficient
            else "insufficient_panel_coverage"
        ),
        "component_status": component_status,
        "source_errors": source_errors,
        "data_quality": {
            "lookahead_guard": "future_and_current_incomplete_daily_bars_excluded_before_metrics",
            "future_bar_count": future_bar_count,
            "excluded_unaligned_indices": excluded_unaligned,
            "historical_breadth_status": "unavailable_not_estimated",
            "boundary": (
                "Representative index price paths only; not historical all-market breadth, "
                "a forecast, a market regime assignment, or a trade signal."
            ),
        },
        "data_status": (
            "full_data"
            if coverage_sufficient and not source_errors and future_bar_count == 0
            else "partial_data"
            if panel
            else "no_data"
        ),
    }


def get_medium_term_index_background() -> dict[str, Any]:
    histories, statuses, errors = collect_components(
        {
            symbol: lambda symbol=symbol: get_cached_index_daily_history(symbol, 130)
            for symbol in MEDIUM_TERM_INDEX_PANEL
        },
        6,
        COMPOSITE_TOOL_EXECUTOR,
    )
    return build_medium_term_index_background(histories, statuses, errors)


def classify_current_market_snapshot_pattern(
    breadth_participation: dict[str, Any],
    primary_index_participation: dict[str, Any],
    style_index_participation: dict[str, Any],
    industry_board_universe_participation: dict[str, Any] | None,
) -> dict[str, Any]:
    """Classify only simultaneous participation facts, never a future regime."""
    rise_share = to_number(breadth_participation.get("rise_share_pct"))
    primary_positive_share = to_number(
        primary_index_participation.get("positive_share_pct")
    )
    style_positive_share = to_number(
        style_index_participation.get("positive_share_pct")
    )
    board_positive_share = to_number(
        (industry_board_universe_participation or {}).get("positive_share_pct")
    )
    missing = [
        name
        for name, value in (
            ("market_breadth", rise_share),
            ("primary_indices", primary_positive_share),
            ("industry_board_universe", board_positive_share),
        )
        if value is None
    ]
    if rise_share is None or primary_positive_share is None:
        pattern = "insufficient_current_participation_evidence"
    elif rise_share >= 60 and primary_positive_share >= 66.6667:
        pattern = (
            "broad_positive_participation"
            if board_positive_share is not None and board_positive_share >= 55
            else "broad_stock_and_index_participation_board_confirmation_unavailable"
        )
    elif rise_share <= 40 and primary_positive_share <= 33.3333:
        pattern = (
            "broad_negative_participation"
            if board_positive_share is not None and board_positive_share <= 45
            else "broad_stock_and_index_weakness_board_confirmation_unavailable"
        )
    elif rise_share < 50 and primary_positive_share > 50:
        pattern = "index_resilience_with_narrow_stock_participation"
    elif rise_share >= 55 and primary_positive_share <= 50:
        pattern = "stock_participation_stronger_than_primary_indices"
    elif (
        board_positive_share is not None
        and board_positive_share >= 55
        and rise_share < 50
    ):
        pattern = "selective_sector_participation_with_weak_breadth"
    else:
        pattern = "mixed_or_selective_current_participation"
    return {
        "pattern": pattern,
        "inputs": {
            "stock_rise_share_pct": rise_share,
            "primary_index_positive_share_pct": primary_positive_share,
            "style_index_positive_share_pct": style_positive_share,
            "industry_board_positive_share_pct": board_positive_share,
        },
        "missing_inputs": missing,
        "time_scope": "single_current_snapshot",
        "prediction_status": "not_a_forecast_or_regime_assignment",
    }


def build_current_market_structure(
    indices: list[dict[str, Any]],
    style_indices: list[dict[str, Any]],
    industry_boards: list[dict[str, Any]],
    breadth: dict[str, Any] | None,
    industry_board_universe_summary: dict[str, Any] | None = None,
) -> dict[str, Any]:
    all_market = (breadth or {}).get("all_market") or {}
    rise_count = _to_int(all_market.get("rise_count"))
    fall_count = _to_int(all_market.get("fall_count"))
    flat_count = _to_int(all_market.get("flat_count"))
    observed_total = (
        rise_count + fall_count + (flat_count or 0)
        if rise_count is not None and fall_count is not None
        else None
    )

    breadth_participation = {
        "observed_count": observed_total,
        "rise_count": rise_count,
        "fall_count": fall_count,
        "flat_count": flat_count,
        "rise_share_pct": round(rise_count / observed_total * 100, 4)
        if rise_count is not None and observed_total
        else None,
        "fall_share_pct": round(fall_count / observed_total * 100, 4)
        if fall_count is not None and observed_total
        else None,
    }
    primary_participation = summarize_change_participation(indices)
    style_participation = summarize_change_participation(style_indices)
    snapshot_pattern = classify_current_market_snapshot_pattern(
        breadth_participation,
        primary_participation,
        style_participation,
        industry_board_universe_summary,
    )
    return {
        "current_snapshot_only": True,
        "breadth_participation": breadth_participation,
        "primary_index_participation": primary_participation,
        "style_index_participation": style_participation,
        "returned_leading_board_sample": {
            **summarize_change_participation(industry_boards),
            "selection_bias": "top_current_change_sample_not_sector_universe",
        },
        "industry_board_universe_participation": industry_board_universe_summary,
        "snapshot_pattern": snapshot_pattern,
        "stabilization_confirmation_status": (
            "current_snapshot_cannot_confirm_multi_session_stabilization"
        ),
        "required_companion_evidence": {
            "tool": "get_a_share_sector_rotation",
            "lookbacks": [1, 3, 5, 10, 20],
            "reason": (
                "Use completed-session cross-sectional persistence and current-versus-history path facts "
                "before describing stabilization, continuation, repair, decay, or rotation."
            ),
        },
        "boundary": (
            "Current breadth and index participation describe this snapshot only. "
            "They cannot by themselves prove that a repair or trend will persist."
        ),
    }


def get_market_overview_data(limit: int) -> dict[str, Any]:
    started_at = perf_counter()
    response_budget_seconds = 9.0
    overview_now = datetime.now(MARKET_TIMEZONE)
    history_completion_phase = (
        "after_1505"
        if (overview_now.hour, overview_now.minute) >= (15, 5)
        else "before_1505"
    )
    component_specs = {
        "indices": {
            "key": cache_key("overview_component_indices", {}),
            "ttl": 30,
            "max_stale_age": 60,
            "loader": get_fastest_index_component,
        },
        "industry_boards": {
            "key": cache_key("overview_component_boards", {"limit": limit}),
            "ttl": 30,
            "max_stale_age": 300,
            "loader": lambda: get_overview_board_component(limit),
        },
        "market_breadth": {
            "key": cache_key("overview_component_breadth", {}),
            "ttl": 30,
            "max_stale_age": 180,
            "loader": get_overview_breadth_component,
        },
        "limit_activity": {
            "key": cache_key("overview_component_limit_activity", {}),
            "ttl": 30,
            "max_stale_age": 3600,
            "loader": lambda: get_limit_activity_data(10),
        },
        "medium_term_index_background": {
            "key": cache_key(
                "overview_component_medium_term_index_background",
                {
                    "trade_date": overview_now.date().isoformat(),
                    "completion_phase": history_completion_phase,
                },
            ),
            "ttl": 300,
            "max_stale_age": 3600,
            "loader": get_medium_term_index_background,
        },
    }

    executor = ThreadPoolExecutor(max_workers=len(component_specs))
    futures = {
        executor.submit(
            get_cached_tool_data,
            spec["key"],
            spec["ttl"],
            spec["loader"],
        ): name
        for name, spec in component_specs.items()
    }
    done, pending = wait(futures, timeout=response_budget_seconds)
    component_results: dict[str, dict[str, Any]] = {}
    component_status: dict[str, dict[str, Any]] = {}
    source_errors: list[str] = []

    for future in done:
        name = futures[future]
        try:
            data, cache = future.result()
            component_results[name] = data
            component_status[name] = {
                "status": "fresh_cache" if cache["cache_hit"] else "live",
                "cache_age_seconds": cache["cache_age_seconds"],
            }
        except HTTPException as exc:
            source_errors.append(f"{name}: {exc.detail}")
        except Exception as exc:  # pragma: no cover - defensive component boundary
            source_errors.append(f"{name}: {exc}")

    missing_names = {futures[future] for future in pending} | (
        set(component_specs)
        - set(component_results)
        - {futures[future] for future in pending}
    )
    for name in missing_names:
        spec = component_specs[name]
        cached = get_cached_tool_snapshot(spec["key"], spec["max_stale_age"])
        if cached:
            data, cache = cached
            component_results[name] = data
            component_status[name] = {
                "status": "stale_cache",
                "cache_age_seconds": cache["cache_age_seconds"],
            }
            source_errors.append(
                f"{name}: live component unavailable within {response_budget_seconds:g} seconds; using recent cache"
            )
        else:
            component_status[name] = {
                "status": "unavailable_within_response_budget",
                "cache_age_seconds": None,
            }
            source_errors.append(
                f"{name}: unavailable within the {response_budget_seconds:g} second response budget"
            )
    executor.shutdown(wait=False, cancel_futures=False)

    index_component = component_results.get("indices")
    if not index_component:
        raise HTTPException(status_code=502, detail="; ".join(source_errors))

    indices = index_component["indices"]
    index_source = index_component["source"]
    board_component = component_results.get("industry_boards") or {}
    boards = board_component.get("boards") or []
    board_source = board_component.get("source", "unavailable")
    breadth_component = component_results.get("market_breadth") or {}
    breadth = breadth_component.get("breadth")
    turnover = breadth_component.get("turnover")
    limit_component = component_results.get("limit_activity") or {}
    limit_activity_stats = limit_component.get("statistics")
    medium_term_index_background = deepcopy(
        component_results.get("medium_term_index_background") or {}
    ) or {
        "scope": "representative_index_completed_daily_price_history",
        "point_in_time_market_breadth_available": False,
        "panel": [],
        "window_summary": {},
        "mechanical_path_pattern": "insufficient_panel_coverage",
        "coverage_status": "unavailable",
        "data_status": "no_data",
        "data_quality": {
            "historical_breadth_status": "unavailable_not_estimated",
            "boundary": (
                "Representative index price paths only; not historical all-market breadth, "
                "a forecast, a market regime assignment, or a trade signal."
            ),
        },
    }
    if breadth and isinstance(breadth.get("all_market"), dict) and limit_activity_stats:
        all_counts = breadth.get("all_market") or {}
        for key in (
            "limit_up_count",
            "limit_down_count",
            "open_board_count",
            "consecutive_limit_up_count",
            "st_limit_up_count",
            "st_limit_down_count",
        ):
            all_counts[key] = limit_activity_stats.get(key)
        for exchange, exchange_counts in (
            limit_component.get("by_exchange") or {}
        ).items():
            breadth_exchange = (breadth.get("by_exchange") or {}).get(exchange)
            if breadth_exchange:
                breadth_exchange.update(exchange_counts)
        breadth["consecutive_limit_up_status"] = "available_from_public_limit_up_pool"
    market_time = latest_market_time(indices) or breadth_component.get("market_time")
    medium_term_overview_alignment = completed_history_alignment(
        clean_value(medium_term_index_background.get("common_complete_trade_date")),
        market_time,
        overview_now.isoformat(),
    )
    medium_term_index_background.setdefault("data_quality", {})[
        "market_overview_alignment"
    ] = medium_term_overview_alignment
    if medium_term_overview_alignment["status"] not in {
        "aligned_to_snapshot",
        "expected_intraday_one_session_lag",
    }:
        medium_term_index_background["coverage_status"] = (
            "quality_hold_market_overview_time_mismatch"
        )
        medium_term_index_background["mechanical_path_pattern"] = (
            "insufficient_panel_coverage"
        )
        medium_term_index_background["data_status"] = (
            "partial_data" if medium_term_index_background.get("panel") else "no_data"
        )
    if turnover and market_time:
        elapsed = trading_minutes_elapsed(market_time)
        current_turnover = turnover.get("current")
        if current_turnover is not None and elapsed:
            turnover["estimated_full_day"] = (
                round(current_turnover / elapsed * 240, 2)
                if 0 < elapsed < 240
                else current_turnover
            )
            turnover["estimated_full_day_status"] = (
                "mechanical_elapsed-time_extrapolation"
                if elapsed < 240
                else "completed_trading_day"
            )

    source_errors.extend(index_component.get("source_errors", []))
    source_errors.extend(board_component.get("source_errors", []))
    source_errors.extend(breadth_component.get("source_errors", []))
    source_errors.extend(limit_component.get("source_errors", []))
    source_errors.extend(
        f"medium_term_index_background:{error.get('source', 'unknown')}: {error.get('message', error)}"
        if isinstance(error, dict)
        else f"medium_term_index_background: {error}"
        for error in medium_term_index_background.get("source_errors", [])
    )
    sources = [f"indices:{index_source}"]
    if boards:
        sources.append(f"industry_boards:{board_source}")
    if breadth:
        sources.append(
            f"market_breadth:{breadth_component.get('source', 'unavailable')}"
        )
    if limit_activity_stats:
        sources.append("limit_activity:eastmoney_public_pools")
    if medium_term_index_background.get("panel"):
        sources.append(
            "medium_term_index_background:representative_completed_index_history"
        )

    primary_indices = [
        index for index in indices if index.get("symbol") in PRIMARY_INDEX_SYMBOLS
    ]
    if not primary_indices:
        primary_indices = indices[:3]
    style_indices = [index for index in indices if index not in primary_indices]
    returned_index_symbols = {str(index.get("symbol")) for index in indices}
    missing_style_index_symbols = sorted(
        (OVERVIEW_INDEX_SYMBOLS - PRIMARY_INDEX_SYMBOLS) - returned_index_symbols
    )
    style_index_catalog = [
        {
            "symbol": symbol,
            "identifier": f"index:{symbol}",
            "eastmoney_secid": INDEX_SECID_BY_SYMBOL.get(symbol),
            **INDEX_IDENTITY[symbol],
            "available_in_current_snapshot": symbol in returned_index_symbols,
        }
        for symbol in sorted(OVERVIEW_INDEX_SYMBOLS - PRIMARY_INDEX_SYMBOLS)
    ]
    all_market_breadth = breadth.get("all_market") if breadth else None
    breadth_detail_fields = (
        "rise_over_3_count",
        "rise_over_5_count",
        "rise_over_7_count",
        "fall_over_3_count",
        "fall_over_5_count",
        "fall_over_7_count",
        "limit_up_count",
        "limit_down_count",
        "open_board_count",
    )
    unavailable_breadth_detail_fields = [
        key
        for key in breadth_detail_fields
        if not all_market_breadth or all_market_breadth.get(key) is None
    ]
    limit_stats = limit_activity_stats or (
        {
            key: all_market_breadth.get(key)
            for key in (
                "limit_up_count",
                "limit_down_count",
                "open_board_count",
                "consecutive_limit_up_count",
                "st_limit_up_count",
                "st_limit_down_count",
            )
        }
        if all_market_breadth
        else None
    )
    market_activity_facts = None
    if limit_activity_stats:
        rise_count = (all_market_breadth or {}).get("rise_count")
        fall_count = (all_market_breadth or {}).get("fall_count")
        market_activity_facts = {
            **limit_activity_stats,
            "rise_count": rise_count,
            "fall_count": fall_count,
            "rise_to_fall_ratio": round(rise_count / fall_count, 4)
            if rise_count is not None and fall_count
            else None,
            "limit_up_to_limit_down_ratio": round(
                limit_activity_stats["limit_up_count"]
                / limit_activity_stats["limit_down_count"],
                4,
            )
            if limit_activity_stats.get("limit_down_count")
            else None,
            "scope": "Mechanical market activity facts; no bullish, bearish, hot, cold, or trading judgement is assigned.",
        }

    market_cross_checks = build_market_cross_checks(
        primary_indices,
        boards,
        breadth,
    )
    current_market_structure = build_current_market_structure(
        primary_indices,
        style_indices,
        boards,
        breadth,
        board_component.get("board_universe_current_summary"),
    )
    current_market_structure["medium_term_index_background_status"] = {
        "coverage_status": medium_term_index_background.get("coverage_status"),
        "mechanical_path_pattern": medium_term_index_background.get(
            "mechanical_path_pattern"
        ),
        "historical_breadth_status": (
            medium_term_index_background.get("data_quality") or {}
        ).get("historical_breadth_status"),
    }
    structure_time_alignment = current_snapshot_time_alignment(
        latest_market_time(primary_indices),
        {
            "market_breadth": {"market_time": breadth_component.get("market_time")},
            "industry_boards": {"market_time": latest_market_time(boards)},
        },
    )
    current_market_structure["temporal_alignment"] = structure_time_alignment
    if structure_time_alignment["status"] != "aligned":
        current_market_structure["snapshot_pattern"] = (
            classify_current_market_snapshot_pattern(
                current_market_structure["breadth_participation"],
                current_market_structure["primary_index_participation"],
                current_market_structure["style_index_participation"],
                None,
            )
        )
        current_market_structure["snapshot_pattern"]["quality_hold_reason"] = (
            "industry_board_or_breadth_snapshot_time_is_not_aligned_with_indices"
        )

    return {
        "market_status": market_status_at(),
        "trade_date": market_time.split("T", 1)[0] if market_time else None,
        "market_time": market_time,
        "indices": primary_indices,
        "style_indices": style_indices,
        "style_index_catalog": style_index_catalog,
        "style_indices_status": (
            "full_data"
            if not missing_style_index_symbols
            else "partial_data"
            if style_indices
            else "unavailable"
        ),
        "missing_style_index_symbols": missing_style_index_symbols,
        "index_source": index_source,
        "industry_boards": boards,
        "industry_board_source": board_source,
        "industry_board_universe_count": board_component.get("board_universe_count"),
        "industry_board_universe_scope": board_component.get("board_universe_scope"),
        "industry_board_data_status": board_component.get("data_status"),
        "industry_board_source_time_status": board_component.get("source_time_status"),
        "industry_board_errors": board_component.get("source_errors", [])
        if not boards
        else [],
        "market_breadth": breadth,
        "market_breadth_source": breadth_component.get("source", "unavailable"),
        "market_breadth_market_time": breadth_component.get("market_time"),
        "market_breadth_coverage_status": breadth_component.get("coverage_status"),
        "market_breadth_row_count": breadth_component.get("row_count"),
        "market_breadth_detail_status": (
            "full_data" if not unavailable_breadth_detail_fields else "aggregate_only"
        ),
        "unavailable_breadth_detail_fields": unavailable_breadth_detail_fields,
        "turnover": turnover,
        "limit_stats": limit_stats,
        "limit_stats_status": (
            limit_component.get("data_status", "available")
            if limit_activity_stats
            else "unavailable"
        ),
        "market_activity_facts": market_activity_facts,
        "market_cross_checks": market_cross_checks,
        "current_market_structure": current_market_structure,
        "medium_term_index_background": medium_term_index_background,
        "component_status": component_status,
        "response_budget_ms": int(response_budget_seconds * 1000),
        "source": sources,
        "source_errors": source_errors,
        "is_stale": is_market_time_stale(market_time),
        "queried_at": now_iso(),
        "latency_ms": int((perf_counter() - started_at) * 1000),
        "data_status": (
            "full_data"
            if breadth
            and turnover
            and boards
            and board_component.get("data_status") != "partial_data"
            and limit_activity_stats
            and str(breadth_component.get("coverage_status") or "").startswith(
                "complete"
            )
            else "partial_data"
        ),
        "note": "Facts and mechanical calculations only; slow components use recent successful cache or return as unavailable within a nine-second budget. Limit activity comes from separate public pools. Prior-day same-minute turnover remains unavailable intraday because no reliable historical market-wide minute series was found.",
    }


def normalize_snapshot_as_of(as_of: str | None) -> str | None:
    if not as_of or str(as_of).strip().lower() == "now":
        return None
    try:
        value = str(as_of).strip().replace("Z", "+00:00")
        requested = datetime.fromisoformat(value)
    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail="as_of must be an ISO date-time such as 2026-07-17T10:30:00+08:00.",
        ) from exc
    if requested.tzinfo is None:
        requested = requested.replace(tzinfo=MARKET_TIMEZONE)
    requested = requested.astimezone(MARKET_TIMEZONE)
    now = datetime.now(MARKET_TIMEZONE)
    if requested > now + timedelta(minutes=1):
        raise HTTPException(status_code=400, detail="as_of cannot be in the future.")
    if requested < now - timedelta(minutes=5):
        raise HTTPException(
            status_code=400,
            detail=(
                "Exact historical as-of reconstruction is unavailable from the current public real-time sources. "
                "Omit as_of to capture a new synchronized snapshot now."
            ),
        )
    return requested.isoformat()


def compact_market_overview_for_snapshot(payload: dict[str, Any]) -> dict[str, Any]:
    return {
        key: payload.get(key)
        for key in (
            "market_status",
            "trade_date",
            "market_time",
            "indices",
            "style_indices",
            "style_index_catalog",
            "industry_boards",
            "industry_board_source",
            "industry_board_data_status",
            "industry_board_source_time_status",
            "market_breadth",
            "market_breadth_source",
            "market_breadth_coverage_status",
            "market_breadth_market_time",
            "turnover",
            "limit_stats",
            "market_activity_facts",
            "market_cross_checks",
            "current_market_structure",
            "component_status",
            "data_status",
        )
    }


def snapshot_time_entry(component: str, value: Any) -> dict[str, Any] | None:
    parsed = parse_market_datetime(value)
    if parsed is None:
        return None
    return {"component": component, "market_time": parsed.isoformat(), "parsed": parsed}


def get_market_snapshot_data(
    symbol: str | None,
    peer_symbols: list[str] | None,
    as_of: str | None,
    sector_limit: int,
    detail_level: str,
) -> dict[str, Any]:
    started_at = perf_counter()
    started_iso = now_iso()
    requested_as_of = normalize_snapshot_as_of(as_of)
    target_symbol = normalize_symbol(symbol) if symbol else None
    requested_identifiers: list[str] = []
    for identifier in [target_symbol, *(peer_symbols or [])]:
        if identifier is None:
            continue
        normalized_identifier = str(identifier).strip()
        batch_security_metadata(normalized_identifier)
        if normalized_identifier not in requested_identifiers:
            requested_identifiers.append(normalized_identifier)
    if len(requested_identifiers) > 10:
        raise HTTPException(
            status_code=400,
            detail="A synchronized snapshot supports at most 10 target and peer identifiers.",
        )

    loaders: dict[str, Any] = {
        "market_overview": lambda: get_cached_component_with_stale(
            cache_key("snapshot_market_overview", {"sector_limit": sector_limit}),
            5,
            120,
            lambda: get_market_overview_data(sector_limit),
            inflight_wait_timeout_seconds=4,
        ),
    }
    if requested_identifiers:
        loaders["batch_quotes"] = lambda: get_cached_component_with_stale(
            cache_key(
                "snapshot_batch_quotes",
                {"identifiers": requested_identifiers},
            ),
            2,
            15,
            lambda: get_batch_quote_data(requested_identifiers),
            inflight_wait_timeout_seconds=3,
        )
    if target_symbol:
        loaders["target_quote"] = lambda: get_cached_component_with_stale(
            cache_key("snapshot_target_quote", {"symbol": target_symbol}),
            2,
            15,
            lambda: get_quote_data(target_symbol),
            inflight_wait_timeout_seconds=3,
        )
    results, component_status, source_errors = collect_components(loaders, 9)
    initial_batch = results.get("batch_quotes") or {}
    initial_batch_rows = initial_batch.get("results") or []
    initial_batch_keys = {
        str(value)
        for item in initial_batch_rows
        for value in (item.get("identifier"), item.get("symbol"))
        if value
    }
    missing_batch_identifiers = [
        identifier
        for identifier in requested_identifiers
        if identifier not in initial_batch_keys
    ]
    if missing_batch_identifiers:
        initial_status = component_status.get("batch_quotes", {}).get("status")
        recovery_results, recovery_status, recovery_errors = collect_components(
            {"batch_quotes": lambda: get_batch_quote_data(requested_identifiers)}, 4.5
        )
        recovery_batch = recovery_results.get("batch_quotes") or {}
        recovery_rows = recovery_batch.get("results") or []
        merged_by_identifier = {
            str(item.get("identifier") or item.get("symbol")): item
            for item in [*initial_batch_rows, *recovery_rows]
            if item.get("identifier") or item.get("symbol")
        }
        merged_rows = list(merged_by_identifier.values())
        merged_keys = {
            str(value)
            for item in merged_rows
            for value in (item.get("identifier"), item.get("symbol"))
            if value
        }
        still_missing = [
            identifier
            for identifier in requested_identifiers
            if identifier not in merged_keys
        ]
        if merged_rows:
            merged_batch = deepcopy(recovery_batch or initial_batch)
            merged_batch["requested_count"] = len(requested_identifiers)
            merged_batch["count"] = len(merged_rows)
            merged_batch["results"] = merged_rows
            merged_batch["errors"] = [
                error
                for error in [
                    *(initial_batch.get("errors") or []),
                    *(recovery_batch.get("errors") or []),
                ]
                if str(error.get("identifier") or error.get("symbol")) in still_missing
            ]
            merged_batch["source"] = sorted(
                set(normalize_sources(initial_batch.get("source")))
                | set(normalize_sources(recovery_batch.get("source")))
            )
            merged_batch["source_errors"] = [
                *normalize_source_errors(initial_batch.get("source_errors")),
                *normalize_source_errors(recovery_batch.get("source_errors")),
            ]
            merged_market_times = sorted(
                item["market_time"] for item in merged_rows if item.get("market_time")
            )
            merged_source_updates = sorted(
                item["source_updated_at"]
                for item in merged_rows
                if item.get("source_updated_at")
            )
            merged_batch["market_time"] = (
                merged_market_times[-1] if merged_market_times else None
            )
            merged_batch["effective_market_time"] = merged_batch["market_time"]
            merged_batch["market_time_range"] = (
                {"earliest": merged_market_times[0], "latest": merged_market_times[-1]}
                if merged_market_times
                else None
            )
            merged_batch["source_updated_at"] = (
                merged_source_updates[-1] if merged_source_updates else None
            )
            merged_batch["source_updated_at_range"] = (
                {
                    "earliest": merged_source_updates[0],
                    "latest": merged_source_updates[-1],
                }
                if merged_source_updates
                else None
            )
            merged_batch["data_status"] = (
                "full_data" if not still_missing else "partial_data"
            )
            results["batch_quotes"] = merged_batch
        elif recovery_batch:
            results["batch_quotes"] = recovery_batch

        if not still_missing:
            source_errors = [
                error
                for error in source_errors
                if error.get("source") != "batch_quotes"
            ]
            component_status["batch_quotes"] = {
                **recovery_status.get("batch_quotes", {}),
                "status": "recovered_within_compensation_budget",
                "initial_status": initial_status,
                "recovery_attempted": True,
            }
        else:
            component_status["batch_quotes"] = {
                **recovery_status.get(
                    "batch_quotes",
                    {
                        "status": "unavailable_within_response_budget",
                        "latency_ms": None,
                    },
                ),
                "status": (
                    "partial_after_compensation"
                    if merged_rows
                    else "unavailable_after_compensation"
                ),
                "initial_status": initial_status,
                "recovery_attempted": True,
                "still_missing_identifiers": still_missing,
            }
            source_errors.extend(recovery_errors)
    if not results:
        raise HTTPException(
            status_code=502, detail="All synchronized snapshot components failed."
        )

    overview = results.get("market_overview") or {}
    batch = results.get("batch_quotes") or {}
    target_payload = results.get("target_quote") or {}
    target_quote = target_payload.get("quote") or None
    batch_results = batch.get("results") or []
    batch_target = next(
        (
            item
            for item in batch_results
            if target_symbol and str(item.get("symbol")) == target_symbol
        ),
        None,
    )
    target_quote_origin = "dedicated_target_quote" if target_quote else None
    if target_quote is None and batch_target is not None:
        target_quote = batch_target
        target_quote_origin = "batch_snapshot_fallback"
        component_status["target_quote"] = {
            **component_status.get("target_quote", {}),
            "status": "recovered_from_batch_snapshot",
        }

    time_entries = [
        entry
        for entry in (
            snapshot_time_entry("market_overview", overview.get("market_time")),
            snapshot_time_entry("batch_quotes", batch.get("market_time")),
            snapshot_time_entry(
                "target_quote",
                (target_quote or {}).get("quote_time")
                or (target_quote or {}).get("market_time"),
            ),
        )
        if entry is not None
    ]
    sorted_times = sorted(time_entries, key=lambda item: item["parsed"])
    earliest_time = sorted_times[0]["market_time"] if sorted_times else None
    latest_time = sorted_times[-1]["market_time"] if sorted_times else None
    time_difference_seconds = (
        round(
            (sorted_times[-1]["parsed"] - sorted_times[0]["parsed"]).total_seconds(), 3
        )
        if len(sorted_times) >= 2
        else 0.0
        if sorted_times
        else None
    )

    direct_price = to_number((target_quote or {}).get("price"))
    batch_price = to_number((batch_target or {}).get("price"))
    source_difference_pct = (
        round(abs(direct_price - batch_price) / batch_price * 100, 6)
        if direct_price is not None and batch_price not in (None, 0)
        else None
    )
    conflicts: list[dict[str, Any]] = []
    if time_difference_seconds is not None and time_difference_seconds > 60:
        conflicts.append(
            {
                "type": "market_time_difference",
                "difference_seconds": time_difference_seconds,
                "threshold_seconds": 60,
                "components": [
                    {"component": item["component"], "market_time": item["market_time"]}
                    for item in sorted_times
                ],
            }
        )
    if source_difference_pct is not None and source_difference_pct > 0.05:
        conflicts.append(
            {
                "type": "target_price_difference",
                "difference_pct": source_difference_pct,
                "threshold_pct": 0.05,
                "direct_price": direct_price,
                "batch_price": batch_price,
            }
        )

    missing_fields = []
    if target_symbol and target_quote is None:
        missing_fields.append("target_quote")
    missing_peer_identifiers = [
        identifier
        for identifier in requested_identifiers
        if not any(
            identifier in {str(item.get("identifier")), str(item.get("symbol"))}
            for item in batch_results
        )
    ]
    if missing_peer_identifiers:
        missing_fields.append("batch_quotes_for:" + ",".join(missing_peer_identifiers))
    if not overview:
        missing_fields.append("market_overview")

    sources = sorted(
        {
            source
            for payload in results.values()
            if isinstance(payload, dict)
            for source in normalize_sources(payload.get("source"))
        }
    )
    recommended_source = normalize_sources(
        target_payload.get("source")
    ) or normalize_sources(batch.get("source"))
    component_source_errors = [
        error
        for payload in results.values()
        if isinstance(payload, dict)
        for error in normalize_source_errors(payload.get("source_errors"))
    ]
    all_source_errors = [*source_errors, *component_source_errors]
    source_updated_at = (target_quote or {}).get("source_updated_at") or latest_time
    completed_at = now_iso()
    return {
        "snapshot_id": (
            f"market-snapshot-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')}"
            f"-{perf_counter_ns()}"
        ),
        "requested_as_of": requested_as_of,
        "as_of_status": "captured_now_from_current_or_latest_public_snapshots",
        "snapshot_started_at": started_iso,
        "snapshot_completed_at": completed_at,
        "snapshot_span_ms": int((perf_counter() - started_at) * 1000),
        "symbol": target_symbol,
        "requested_identifiers": requested_identifiers,
        "market_time": latest_time,
        "effective_market_time": latest_time,
        "market_time_range": {"earliest": earliest_time, "latest": latest_time},
        "component_effective_market_times": [
            {
                "component": item["component"],
                "effective_market_time": item["market_time"],
            }
            for item in sorted_times
        ],
        "source_time_difference_seconds": time_difference_seconds,
        "source_updated_at": source_updated_at,
        "source_fetch_time": completed_at,
        "tool_queried_at": completed_at,
        "source_difference_pct": source_difference_pct,
        "recommended_source": recommended_source,
        "recommended_source_reason": (
            "The dedicated target quote is preferred for the target security; the batch snapshot keeps peers on one public request."
            if target_quote
            else "The batch snapshot is the available synchronized security source."
        ),
        "target_quote": target_quote,
        "target_quote_origin": target_quote_origin,
        "peer_quotes": [
            item for item in batch_results if str(item.get("symbol")) != target_symbol
        ],
        "market_overview": (
            overview
            if detail_level == "raw"
            else compact_market_overview_for_snapshot(overview)
        ),
        "component_status": component_status,
        "source": sources,
        "source_errors": all_source_errors,
        "conflicts": conflicts,
        "missing_fields": missing_fields,
        "detail_level": detail_level,
        "data_status": (
            "full_data"
            if not all_source_errors and not missing_fields and not conflicts
            else "partial_data"
        ),
        "queried_at": completed_at,
        "note": "One bounded capture with explicit component times and source differences. It does not reconstruct an arbitrary historical snapshot or produce an investment judgement.",
    }


def get_market_data_health_data() -> dict[str, Any]:
    with REQUEST_DIAGNOSTICS_LOCK:
        request_counts = dict(REQUEST_DIAGNOSTICS)
        transport_counts = dict(TRANSPORT_DIAGNOSTICS)
        recent_failures = list(RECENT_REQUEST_FAILURES)
    with SOURCE_HEALTH_LOCK:
        observed = deepcopy(SOURCE_HEALTH)
    with PREFERRED_ROUTE_HEALTH_LOCK:
        preferred_routes = deepcopy(PREFERRED_ROUTE_HEALTH)

    core_source_names = ("eastmoney", "tencent", "sina", "legulegu")
    sources = []
    for source in core_source_names:
        state = observed.get(source)
        if state is None:
            sources.append(
                {
                    "source": source,
                    "status": "unknown_not_yet_observed",
                    "attempt_count": 0,
                    "success_rate": None,
                    "average_latency_ms": None,
                    "last_success_at": None,
                    "last_error": None,
                    "consecutive_failures": 0,
                    "adaptive_fast_fallback": False,
                }
            )
            continue
        attempts = state["attempt_count"]
        success_rate = state["success_count"] / attempts if attempts else None
        status = (
            "healthy"
            if state["success_count"] > 0 and state.get("consecutive_failures", 0) == 0
            else "degraded"
            if state["success_count"] > 0
            else "unavailable"
        )
        sources.append(
            {
                "source": source,
                "status": status,
                "attempt_count": attempts,
                "success_rate": round(success_rate, 3)
                if success_rate is not None
                else None,
                "average_latency_ms": state["average_latency_ms"],
                "last_success_at": state["last_success_at"],
                "last_error": state["last_error"],
                "consecutive_failures": state.get("consecutive_failures", 0),
                "adaptive_fast_fallback": source_is_temporarily_degraded(source),
            }
        )

    def observed_route_status(providers: list[str]) -> str:
        states = [observed.get(provider) for provider in providers]
        attempts = sum(state.get("attempt_count", 0) for state in states if state)
        successes = sum(state.get("success_count", 0) for state in states if state)
        active_failures = sum(
            state.get("consecutive_failures", 0) for state in states if state
        )
        if attempts == 0:
            return "configured_not_yet_observed"
        if successes == 0:
            return "unavailable_on_observed_requests"
        if active_failures:
            return "operational_with_observed_failures"
        return "operational_on_observed_requests"

    core_states = [observed.get(source) for source in core_source_names]
    total_attempts = sum(
        state.get("attempt_count", 0) for state in core_states if state
    )
    total_successes = sum(
        state.get("success_count", 0) for state in core_states if state
    )
    total_failures = sum(
        state.get("failure_count", 0) for state in core_states if state
    )
    active_failures = sum(
        state.get("consecutive_failures", 0) for state in core_states if state
    )
    degraded = any(item["status"] in {"degraded", "unavailable"} for item in sources)
    overall_status = (
        "configured_not_yet_observed"
        if total_attempts == 0
        else "unavailable_on_observed_requests"
        if total_successes == 0
        else "operational_with_observed_failures"
        if active_failures
        else "operational_on_observed_requests"
    )
    with TOOL_CACHE_LOCK:
        cache_entries = len(TOOL_CACHE)
    return {
        "sources": sources,
        "overall_status": overall_status,
        "observation_coverage": {
            "scope": "requests_observed_by_this_process_only",
            "is_exhaustive_component_probe": False,
            "attempt_count": total_attempts,
            "success_count": total_successes,
            "failure_count": total_failures,
            "observed_source_count": sum(item["attempt_count"] > 0 for item in sources),
            "configured_source_count": len(sources),
        },
        "quote_route": {
            "status": "configured",
            "observed_status": observed_route_status(["eastmoney", "tencent", "sina"]),
            "providers": ["eastmoney", "tencent", "sina"],
            "strategy": "parallel_fastest_success_with_6_second_total_budget",
        },
        "intraday_route": {
            "status": "configured",
            "observed_status": observed_route_status(["eastmoney", "tencent"]),
            "providers": ["eastmoney", "tencent"],
            "strategy": "parallel_fastest_success_with_9_second_total_budget_and_session_filter",
        },
        "kline_route": {
            "status": "configured",
            "observed_status": observed_route_status(["eastmoney", "tencent"]),
            "providers": ["eastmoney", "tencent"],
            "strategy": "preferred_source_with_adaptive_fast_fallback_and_shared_source_payload_cache",
            "eastmoney_circuit": {
                **preferred_routes.get(
                    "kline:eastmoney",
                    {"attempt_count": 0, "consecutive_failures": 0},
                ),
                "adaptive_fast_fallback": preferred_route_is_temporarily_degraded(
                    "kline:eastmoney"
                ),
            },
        },
        "market_overview_route": {
            "status": "configured",
            "observed_status": observed_route_status(["eastmoney", "tencent", "sina", "legulegu"]),
            "breadth_providers": [
                "eastmoney_push2",
                "eastmoney_push2delay",
                "eastmoney_82_push2",
                "legulegu_SSE_SZSE_only",
            ],
            "industry_providers": ["eastmoney_industry", "sina_industry_public"],
            "strategy": "bounded_primary_with_independent_partial_fallback_preserving_coverage_and_time",
        },
        "security_reference_route": {
            "status": "configured",
            "observed_status": observed_route_status(["eastmoney", "sina"]),
            "providers": ["eastmoney", "sina_company_reference"],
            "strategy": "identity_checked_slow_reference_fallback_no_live_status_inference",
        },
        "etf_route": {
            "status": "configured",
            "observed_status": observed_route_status(["eastmoney", "tencent", "sina"]),
            "providers": ["eastmoney", "tencent", "sina"],
            "note": "ETF and LOF code prefixes are classified before public-source routing.",
        },
        "cache": {
            "entry_count": cache_entries,
            "max_entries": TOOL_CACHE_MAX_ENTRIES,
            "policy": "bounded_short_TTL_success_only_with_singleflight",
        },
        "request_policy": {
            "response_deadline_seconds": MCP_RESPONSE_BUDGET_SECONDS,
            "max_concurrent_mcp_requests": 4,
            "health_execution": "isolated_process_local_executor",
            "transport_headroom_seconds": 3,
            "overload_behavior": "explicit_service_capacity_no_queue",
            "timeout_behavior": "unavailable_without_fabricated_market_data",
            "running_work_after_timeout": "retains_capacity_until_completed",
            "quote_provider_workers": 8,
            "quote_provider_max_pending": 16,
            "automatic_request_retries": 0,
        },
        "runtime": {
            "instance_id": PROCESS_INSTANCE_ID,
            "process_started_at": PROCESS_STARTED_AT,
            "uptime_seconds": round(perf_counter() - PROCESS_STARTED_MONOTONIC, 3),
            "request_counts": request_counts,
            "transport_counts": transport_counts,
            "recent_failures": recent_failures,
            "diagnostic_scope": "this_process_only_resets_on_restart",
            "log_correlation": "transport_received_and_tool_started_share_request_id",
            "history_archive": {
                "backend": "render_application_logs" if os.getenv("RENDER") == "true" else "external_stderr_collector_if_configured",
                "retention_days": 7 if os.getenv("RENDER") == "true" else None,
                "retention_basis": "Render Hobby application logs policy verified 2026-12-06; platform controls retention",
                "access": "service_owner_dashboard_not_public_mcp",
                "lookup_fields": ["request_id", "instance_id", "stage", "failure_layer", "observed_at"],
                "event_filter": "sentinel_diagnostic",
                "history_loaded_in_this_response": False,
                "availability": "platform_managed_not_probed_by_health",
                "limits": "Retention expiry, platform ingestion limits or termination before emission can leave gaps. Missing logs do not prove a cold start or network cause.",
            },
            "recovery": "For a connection timeout with no server request_id, wait for service readiness and retry the read once. For structured timeouts, retry only missing components; do not fan out duplicate packets.",
        },
        "routing_revision": ROUTING_REVISION,
        "degraded_mode": degraded,
        "note": "Service availability, configured routes, and request observations are separate. Success rates cover only requests seen by this process and do not prove that every composite subcomponent is healthy. This endpoint does not fabricate a live probe or investment conclusion.",
        "source": ["in_process_observability"],
    }


def mcp_error(
    symbol: str | None,
    exc: HTTPException,
    started_at: float | None = None,
    *,
    failure_layer: str | None = None,
) -> dict[str, Any]:
    tool_queried_at = now_iso()
    message = str(exc.detail)
    error_type = classify_error_type(message, exc.status_code)
    failure_layer = failure_layer or (
        "input_validation"
        if error_type in {"invalid_symbol", "invalid_parameter"}
        else "service_capacity"
        if error_type == "service_capacity"
        else "component_cache_wait"
        if "in-flight cache refresh" in message.lower()
        else "upstream_data_source"
    )
    retryable = error_type in {
        "timeout", "service_capacity", "rate_limited", "network_error", "upstream_5xx"
    }
    result: dict[str, Any] = {
        "ok": False,
        "market_status": market_status_at(),
        "trade_date": None,
        "effective_market_time": None,
        "market_time": None,
        "source_fetch_time": None,
        "tool_queried_at": tool_queried_at,
        "queried_at": tool_queried_at,
        "source": [],
        "source_errors": [
            {
                "source": "public_market_source",
                "error_type": error_type,
                "failure_layer": failure_layer,
                "message": message,
            }
        ],
        "is_stale": False,
        "stale_reason": None,
        "staleness_basis": "unavailable",
        "data_age_seconds": None,
        "latency_ms": int((perf_counter() - started_at) * 1000) if started_at else 0,
        "cache_hit": False,
        "cache_created_at": None,
        "cache_age_seconds": None,
        "snapshot_id": (
            f"snapshot-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')}"
            f"-{perf_counter_ns()}"
        ),
        "source_updated_at": None,
        "missing_fields": ["price"] if error_type == "missing_data" else [],
        "conflicts": [],
        "data_status": "unavailable",
        "detail_level": "summary",
        "error_type": error_type,
        "failure_layer": failure_layer,
        "retryable": retryable,
        "recovery": {
            "action": (
                "wait_then_retry_failed_component_only_in_smaller_batch"
                if retryable
                else "inspect_source_or_input_before_retry"
            ),
            "max_additional_attempts": 1 if retryable else 0,
            "automatic_retry_performed": False,
            "running_work_may_still_complete": failure_layer == "mcp_request_deadline",
        },
        "error": message,
        "data": {},
    }
    if symbol:
        result["symbol"] = symbol
    return result


def run_cached_tool(
    tool_name: str,
    parameters: dict[str, Any],
    ttl_seconds: int,
    loader: Any,
    symbol: str | None = None,
    max_stale_age_seconds: int | None = None,
    partial_ttl_seconds: int | None = None,
) -> dict[str, Any]:
    started_at = perf_counter()
    key = cache_key(tool_name, parameters)
    try:
        data, cache = get_cached_tool_data(
            key,
            ttl_seconds,
            loader,
            partial_ttl_seconds=partial_ttl_seconds,
        )
    except HTTPException as exc:
        stale_snapshot = (
            get_cached_tool_snapshot(key, max_stale_age_seconds)
            if max_stale_age_seconds is not None
            else None
        )
        if stale_snapshot is not None:
            data, cache = stale_snapshot
            data["served_from_stale_cache"] = True
            data["live_refresh_error"] = str(exc.detail)
            data.setdefault("source_errors", []).append(
                f"live_refresh: {exc.detail}; using a recent successful cache entry"
            )
            result = standardize_tool_success(data, started_at, cache)
            result["is_stale"] = True
            result["stale_reason"] = "live_sources_failed_using_recent_cache"
            result["staleness_basis"] = "recent_success_cache_after_live_source_failure"
            result["data"]["staleness_basis"] = result["staleness_basis"]
            return result
        return mcp_error(symbol, exc, started_at)
    return standardize_tool_success(data, started_at, cache)


@mcp.tool(
    name="search_a_share",
    title="Search A-share stocks and listed funds",
    description="Search A-share stocks, ETFs, and LOFs by code or name before querying a quote.",
    annotations=READ_ONLY_TOOL,
)
def search_a_share(keyword: str, limit: int = 5) -> dict[str, Any]:
    keyword = keyword.strip()
    if not keyword:
        return mcp_error(
            None, HTTPException(status_code=400, detail="keyword is required.")
        )
    normalized_limit = max(1, min(limit, 5))
    return run_cached_tool(
        "search_a_share",
        {"keyword": keyword, "limit": normalized_limit},
        60,
        lambda: search_stock_data(keyword=keyword, limit=normalized_limit),
    )


@mcp.tool(
    name="get_a_share_quote",
    title="Get a stock or listed-fund quote",
    description="Get the latest available price, daily change, trading range, volume, turnover, and available market values for one A-share stock, ETF, or LOF code. Monetary fields carry explicit CNY units.",
    annotations=READ_ONLY_TOOL,
)
def get_a_share_quote(symbol: str) -> dict[str, Any]:
    symbol = symbol.strip()
    if not symbol:
        return mcp_error(
            None, HTTPException(status_code=400, detail="symbol is required.")
        )

    def quote_response() -> dict[str, Any]:
        payload = get_quote_data(symbol=symbol)
        quote = validate_quote_price(payload.get("quote"))
        missing_fields = [
            field for field in QUOTE_RESPONSE_FIELDS if quote.get(field) is None
        ]
        if not quote.get("quote_time"):
            missing_fields.append("quote_time")
        return {
            **{field: clean_value(quote.get(field)) for field in QUOTE_RESPONSE_FIELDS},
            "security_type": quote.get("security_type"),
            "exchange": quote.get("exchange"),
            "source": payload["source"],
            "source_errors": payload.get("source_errors", []),
            "trade_date": quote.get("trade_date"),
            "quote_time": quote.get("quote_time"),
            "source_updated_at": quote.get("source_updated_at"),
            "missing_fields": missing_fields,
            "data_status": "partial_data" if missing_fields else "full_data",
            "note": payload["note"],
        }

    return run_cached_tool(
        "get_a_share_quote",
        {"symbol": symbol},
        2,
        quote_response,
        symbol,
        max_stale_age_seconds=15,
    )


@mcp.tool(
    name="get_a_share_batch_quotes",
    title="Get A-share and ETF batch quotes",
    description=(
        "Get up to 20 A-share, ETF, LOF, or explicit index:code quotes from one public batch snapshot. "
        "Invalid or missing items are reported without discarding successful items."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_a_share_batch_quotes(symbols: list[str]) -> dict[str, Any]:
    return run_cached_tool(
        "get_a_share_batch_quotes",
        {"symbols": symbols},
        2,
        lambda: get_batch_quote_data(symbols),
        max_stale_age_seconds=15,
    )


@mcp.tool(
    name="get_a_share_kline",
    title="Get stock or listed-fund price history",
    description=(
        "Get up to 500 A-share stock, ETF, or LOF bars for a date range and adjustment mode, with backward pagination. "
        "Supports 1/5/15/30/60-minute, daily, weekly, and monthly periods. Minute fallback history is capped by the public source and explicitly marked partial when the requested range is longer."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_a_share_kline(
    symbol: str,
    period: str = "daily",
    limit: int = 30,
    start_date: str | None = None,
    end_date: str | None = None,
    adjust: str = "forward",
    page_token: str | None = None,
    detail_level: str = "summary",
) -> dict[str, Any]:
    symbol = symbol.strip()
    if not symbol:
        return mcp_error(
            None, HTTPException(status_code=400, detail="symbol is required.")
        )
    normalized_limit = max(1, min(limit, 500))
    if detail_level not in {"summary", "raw"}:
        return mcp_error(
            symbol,
            HTTPException(
                status_code=400, detail="detail_level must be summary or raw."
            ),
        )

    def kline_response() -> dict[str, Any]:
        payload = get_kline_data(
            symbol=symbol,
            period=period,
            limit=normalized_limit,
            start_date=start_date,
            end_date=end_date,
            adjust=adjust,
            page_token=page_token,
        )
        response_fields = (
            KLINE_RAW_RESPONSE_FIELDS
            if detail_level == "raw"
            else KLINE_RESPONSE_FIELDS
        )
        return {
            "symbol": payload["symbol"],
            "security_type": payload.get("security_type"),
            "exchange": payload.get("exchange"),
            "period": payload["period"],
            "adjustment": payload.get("adjustment"),
            "adjustment_source_parameter": payload.get("adjustment_source_parameter"),
            "requested_start_date": payload.get("requested_start_date"),
            "requested_end_date": payload.get("requested_end_date"),
            "available_start": payload.get("available_start"),
            "available_end": payload.get("available_end"),
            "coverage_status": payload.get("coverage_status"),
            "has_more": payload.get("has_more", False),
            "next_page_token": payload.get("next_page_token"),
            "detail_level": detail_level,
            "missing_fields": payload.get("missing_fields", []),
            "conflicts": [],
            "count": payload["count"],
            "items": [
                {field: clean_value(item.get(field)) for field in response_fields}
                for item in payload["items"]
            ],
            "source": payload["source"],
            "source_errors": payload.get("source_errors", []),
            "latest_trade_date": payload["latest_trade_date"],
            "note": payload["note"],
        }

    ttl_seconds = 300 if period in {"daily", "weekly", "monthly"} else 15
    max_stale_age = 86400 if period in {"daily", "weekly", "monthly"} else 120
    return run_cached_tool(
        "get_a_share_kline",
        {
            "symbol": symbol,
            "period": period,
            "limit": normalized_limit,
            "start_date": start_date,
            "end_date": end_date,
            "adjust": adjust,
            "page_token": page_token,
            "detail_level": detail_level,
        },
        ttl_seconds,
        kline_response,
        symbol,
        max_stale_age_seconds=max_stale_age,
    )


@mcp.tool(
    name="get_a_share_intraday",
    title="Get A-share intraday prices",
    description=(
        "Get up to 240 one-minute intraday records for one A-share stock, ETF, or LOF, "
        "with explicitly defined mechanical intraday indicators."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_a_share_intraday(symbol: str, limit: int = 240) -> dict[str, Any]:
    symbol = symbol.strip()
    if not symbol:
        return mcp_error(
            None, HTTPException(status_code=400, detail="symbol is required.")
        )
    normalized_limit = max(1, min(limit, 240))
    return run_cached_tool(
        "get_a_share_intraday",
        {"symbol": symbol, "limit": normalized_limit},
        15,
        lambda: get_intraday_data(symbol, normalized_limit),
        symbol,
        max_stale_age_seconds=120,
    )


@mcp.tool(
    name="get_a_share_auction",
    title="Get A-share opening-auction facts",
    description=(
        "Get publicly verifiable opening-auction facts for one A-share stock, ETF, or LOF. "
        "Fields not provided by public sources are returned as unavailable."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_a_share_auction(symbol: str) -> dict[str, Any]:
    symbol = symbol.strip()
    if not symbol:
        return mcp_error(
            None, HTTPException(status_code=400, detail="symbol is required.")
        )
    return run_cached_tool(
        "get_a_share_auction",
        {"symbol": symbol},
        3,
        lambda: get_auction_data(symbol),
        symbol,
    )


@mcp.tool(
    name="filter_a_share_securities",
    title="Filter A-share securities by explicit conditions",
    description=(
        "Mechanically filter ordinary A-share stocks with caller-supplied price-change, turnover, turnover-rate, "
        "VWAP, and market-cap conditions. No scores or recommendations are applied."
    ),
    annotations=READ_ONLY_TOOL,
)
def filter_a_share_securities(
    security_type: Annotated[
        Literal["stock", "a_share"],
        Field(
            description="Security universe. Both accepted values mean ordinary exchange-listed A-share stocks; ETFs, funds and B shares are excluded."
        ),
    ] = "stock",
    exclude_st: Annotated[
        bool,
        Field(
            description="When true, exclude ST and *ST securities. Defaults to true."
        ),
    ] = True,
    change_pct_min: Annotated[
        float | None,
        Field(
            description="Minimum current-day price change in percentage points; for example, 1.5 means +1.5%. Null disables this lower bound."
        ),
    ] = None,
    change_pct_max: Annotated[
        float | None,
        Field(
            description="Maximum current-day price change in percentage points; for example, 6 means +6%. Null disables this upper bound."
        ),
    ] = None,
    turnover_min: Annotated[
        float | None,
        Field(
            description="Minimum current-day turnover amount in CNY yuan; for example, 500000000 means CNY 500 million. Null disables this filter."
        ),
    ] = None,
    turnover_rate_min: Annotated[
        float | None,
        Field(
            description="Minimum current-day turnover rate in percentage points; for example, 2 means 2%. Null disables this filter."
        ),
    ] = None,
    above_average_price: Annotated[
        bool | None,
        Field(
            description="When true, require the latest price to be above the current-day volume-weighted average transaction price. False or null disables this filter."
        ),
    ] = None,
    market_cap_max: Annotated[
        float | None,
        Field(
            description="Maximum total market capitalization in CNY yuan; for example, 100000000000 means CNY 100 billion. Null disables this filter."
        ),
    ] = None,
    limit: Annotated[
        int,
        Field(
            ge=1,
            le=200,
            description="Maximum number of matching securities to return, from 1 to 200.",
        ),
    ] = 50,
) -> dict[str, Any]:
    normalized_limit = max(1, min(limit, 200))
    parameters = {
        "security_type": security_type,
        "exclude_st": exclude_st,
        "change_pct_min": change_pct_min,
        "change_pct_max": change_pct_max,
        "turnover_min": turnover_min,
        "turnover_rate_min": turnover_rate_min,
        "above_average_price": above_average_price,
        "market_cap_max": market_cap_max,
        "limit": normalized_limit,
    }
    return run_cached_tool(
        "filter_a_share_securities",
        parameters,
        3,
        lambda: filter_a_share_securities_data(**parameters),
    )


@mcp.tool(
    name="screen_a_share_research_candidates",
    title="Screen auditable A-share research candidates",
    description=(
        "Build an auditable ordinary-A-share research candidate funnel with explicit liquidity, market-breadth, "
        "and 20/60/120/250-session history gates. Preselection uses turnover rather than top daily gain. "
        "Returns no_candidate=true instead of forcing a ticker when evidence or gates fail. Results are research "
        "priorities only, never buy/sell recommendations."
    ),
    annotations=READ_ONLY_TOOL,
)
def screen_a_share_research_candidates(
    change_pct_min: float = 0.5,
    change_pct_max: float = 6.0,
    turnover_min: float = 500_000_000,
    turnover_rate_min: float = 2.0,
    market_cap_max: float = 100_000_000_000,
    candidate_limit: int = 5,
    history_pool_limit: int = 8,
    minimum_market_rise_to_fall_ratio: float = 0.5,
    required_positive_history_windows: list[int] | None = None,
    minimum_history_return_pct: float = 0.0,
    detail_level: str = "summary",
) -> dict[str, Any]:
    if change_pct_min > change_pct_max:
        return mcp_error(
            None,
            HTTPException(
                status_code=400,
                detail="change_pct_min cannot be greater than change_pct_max.",
            ),
        )
    if any(
        value < 0
        for value in (
            turnover_min,
            turnover_rate_min,
            market_cap_max,
            minimum_market_rise_to_fall_ratio,
        )
    ):
        return mcp_error(
            None,
            HTTPException(
                status_code=400,
                detail="Turnover, market-cap, turnover-rate, and market-breadth thresholds must be non-negative.",
            ),
        )
    if detail_level not in {"summary", "raw"}:
        return mcp_error(
            None,
            HTTPException(
                status_code=400, detail="detail_level must be summary or raw."
            ),
        )
    windows = required_positive_history_windows or [20, 60]
    if not windows or any(
        window not in HISTORICAL_CONTEXT_WINDOWS for window in windows
    ):
        return mcp_error(
            None,
            HTTPException(
                status_code=400,
                detail="required_positive_history_windows must contain only 20, 60, 120, or 250.",
            ),
        )
    parameters = {
        "change_pct_min": change_pct_min,
        "change_pct_max": change_pct_max,
        "turnover_min": turnover_min,
        "turnover_rate_min": turnover_rate_min,
        "market_cap_max": market_cap_max,
        "candidate_limit": max(1, min(candidate_limit, 10)),
        "history_pool_limit": max(1, min(history_pool_limit, 8)),
        "minimum_market_rise_to_fall_ratio": minimum_market_rise_to_fall_ratio,
        "required_positive_history_windows": sorted(set(windows)),
        "minimum_history_return_pct": minimum_history_return_pct,
        "detail_level": detail_level,
    }
    cache_parameters = {
        **parameters,
        "_history_cache_scope": historical_context_cache_scope(),
    }
    return run_cached_tool(
        "screen_a_share_research_candidates",
        cache_parameters,
        30,
        lambda: screen_a_share_research_candidates_data(**parameters),
        max_stale_age_seconds=300,
    )


@mcp.tool(
    name="get_a_share_fund_flow",
    title="Get A-share fund flow",
    description="Get up to 10 recent daily public fund-flow estimates for one A-share stock.",
    annotations=READ_ONLY_TOOL,
)
def get_a_share_fund_flow(symbol: str, limit: int = 5) -> dict[str, Any]:
    symbol = symbol.strip()
    if not symbol:
        return mcp_error(
            None, HTTPException(status_code=400, detail="symbol is required.")
        )
    normalized_limit = max(1, min(limit, 10))
    return run_cached_tool(
        "get_a_share_fund_flow",
        {"symbol": symbol, "limit": normalized_limit},
        30,
        lambda: get_fund_flow_data(symbol, normalized_limit),
        symbol,
        max_stale_age_seconds=3600,
    )


@mcp.tool(
    name="get_a_share_financials",
    title="Get A-share financial metrics",
    description="Get up to four recent public financial reports with revenue, profit, EPS, ROE, margins, and debt ratio.",
    annotations=READ_ONLY_TOOL,
)
def get_a_share_financials(symbol: str, limit: int = 4) -> dict[str, Any]:
    symbol = symbol.strip()
    if not symbol:
        return mcp_error(
            None, HTTPException(status_code=400, detail="symbol is required.")
        )
    normalized_limit = max(1, min(limit, 4))
    return run_cached_tool(
        "get_a_share_financials",
        {"symbol": symbol, "limit": normalized_limit},
        21600,
        lambda: get_financial_data(symbol, normalized_limit),
        symbol,
    )


@mcp.tool(
    name="get_a_share_trading_calendar",
    title="Get the official A-share trading calendar",
    description=(
        "Return exchange trading-day, weekend, official holiday-closure, and session facts for a bounded range. "
        "The embedded official schedule supports 2026; unsupported years remain unknown."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_a_share_trading_calendar(
    start_date: str | None = None,
    end_date: str | None = None,
    detail_level: str = "summary",
) -> dict[str, Any]:
    if detail_level not in {"summary", "raw"}:
        return mcp_error(
            None,
            HTTPException(
                status_code=400, detail="detail_level must be summary or raw."
            ),
        )
    params = {
        "start_date": start_date,
        "end_date": end_date,
        "detail_level": detail_level,
    }
    return run_cached_tool(
        "get_a_share_trading_calendar",
        params,
        86400,
        lambda: get_a_share_trading_calendar_data(**params),
        max_stale_age_seconds=604800,
    )


@mcp.tool(
    name="get_a_share_capital_activity",
    title="Get disclosed A-share capital and institution activity",
    description=(
        "Return disclosed Dragon-Tiger institution seats, institution-labelled block trades, institutional research, "
        "margin balances, shareholder-count changes, and category-specific historical comparisons. Categories stay "
        "separate; no main-force or trading conclusion is inferred."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_a_share_capital_activity(
    symbol: str, lookback_days: int = 90, limit: int = 10, detail_level: str = "summary"
) -> dict[str, Any]:
    symbol = symbol.strip()
    if not symbol:
        return mcp_error(
            None, HTTPException(status_code=400, detail="symbol is required.")
        )
    if detail_level not in {"summary", "raw"}:
        return mcp_error(
            symbol,
            HTTPException(
                status_code=400, detail="detail_level must be summary or raw."
            ),
        )
    params = {
        "symbol": symbol,
        "lookback_days": max(7, min(lookback_days, 365)),
        "limit": max(1, min(limit, 20)),
        "detail_level": detail_level,
    }
    return run_cached_tool(
        "get_a_share_capital_activity",
        params,
        300,
        lambda: get_a_share_capital_activity_data(**params),
        symbol,
        max_stale_age_seconds=86400,
    )


@mcp.tool(
    name="get_ipo_subscription_status",
    title="Get public IPO subscription and listing status",
    description=(
        "Look up an exact IPO stock code or company name, or list the recent and upcoming public IPO calendar. "
        "Returns the subscription code, issue price, subscription/allocation/payment/listing dates, issuer limit, "
        "board permission, same-market value or BSE cash-subscription rules, pending fields, and official rule links. "
        "It cannot inspect an account, confirm personal eligibility, application history, or winning allocation."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_ipo_subscription_status(
    symbol_or_name: str | None = None,
    days_ahead: int = 30,
    days_back: int = 7,
    limit: int = 20,
    detail_level: str = "summary",
) -> dict[str, Any]:
    try:
        query = normalize_ipo_query(symbol_or_name)
    except HTTPException as exc:
        return mcp_error(None, exc)
    if detail_level not in {"summary", "raw"}:
        return mcp_error(
            None,
            HTTPException(
                status_code=400, detail="detail_level must be summary or raw."
            ),
        )
    normalized_ahead = max(0, min(days_ahead, 90))
    normalized_back = max(0, min(days_back, 90))
    normalized_limit = max(1, min(limit, 50))
    parameters = {
        "symbol_or_name": query,
        "days_ahead": normalized_ahead,
        "days_back": normalized_back,
        "limit": normalized_limit,
        "detail_level": detail_level,
    }
    return run_cached_tool(
        "get_ipo_subscription_status",
        parameters,
        300,
        lambda: get_ipo_subscription_status_data(**parameters),
        max_stale_age_seconds=86400,
    )


@mcp.tool(
    name="get_fund_exposure",
    title="Get public fund look-through exposure",
    description=(
        "Get the latest publicly disclosed top holdings, provider industry distribution, stock/bond/cash/other "
        "allocation, disclosure dates, and coverage limits for one six-digit ETF, LOF, or public fund code. "
        "When the provider explicitly identifies a feeder fund's underlying fund, make one bounded look-through "
        "hop and scale that underlying fund's public top holdings. Holdings can lag and may not cover the "
        "complete portfolio; missing data is not inferred."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_fund_exposure(
    fund_code: str,
    holdings_limit: int = 10,
    detail_level: str = "summary",
) -> dict[str, Any]:
    if detail_level not in {"summary", "raw"}:
        return mcp_error(
            fund_code,
            HTTPException(
                status_code=400, detail="detail_level must be summary or raw."
            ),
        )
    normalized_limit = max(1, min(holdings_limit, 10))
    return run_cached_tool(
        "get_fund_exposure",
        {
            "fund_code": fund_code,
            "holdings_limit": normalized_limit,
            "detail_level": detail_level,
        },
        1800,
        lambda: get_cached_fund_exposure_data(
            fund_code, normalized_limit, detail_level
        ),
        fund_code,
        max_stale_age_seconds=86400,
    )


@mcp.tool(
    name="get_portfolio_exposure",
    title="Aggregate caller-supplied portfolio exposure",
    description=(
        "Mechanically aggregate up to 20 caller-supplied positions into asset, industry, disclosed underlying, "
        "overlap, and concentration facts. Each position needs identifier and weight_pct; use asset_type=fund for "
        "off-exchange public funds, while listed ETFs/LOFs are detected automatically. The tool does not access an "
        "account, infer undisclosed holdings, score diversification, or recommend trades."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_portfolio_exposure(
    positions: list[dict[str, Any]],
    normalize_weights: bool = True,
    holdings_limit: int = 10,
    detail_level: str = "summary",
) -> dict[str, Any]:
    if detail_level not in {"summary", "raw"}:
        return mcp_error(
            None,
            HTTPException(
                status_code=400, detail="detail_level must be summary or raw."
            ),
        )
    normalized_limit = max(1, min(holdings_limit, 10))
    parameters = {
        "positions": positions,
        "normalize_weights": normalize_weights,
        "holdings_limit": normalized_limit,
        "detail_level": detail_level,
    }
    return run_cached_tool(
        "get_portfolio_exposure",
        parameters,
        1800,
        lambda: get_portfolio_exposure_data(**parameters),
        max_stale_age_seconds=86400,
    )


@mcp.tool(
    name="get_a_share_news",
    title="Get relevant multi-source A-share news",
    description=(
        "Search recent public company news by stock code and verified company name across multiple news indexes. "
        "Returns mechanically filtered, deduplicated evidence with publisher, publication time, relevance reasons, "
        "source tier, link type, and source failures. Use this before broad web search for current company events. "
        "Set include_industry_context only when broader industry context is requested. It does not judge sentiment, "
        "importance, truth, or trading impact."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_a_share_news(
    symbol: str,
    limit: int = 5,
    days: int = 30,
    include_industry_context: bool = False,
) -> dict[str, Any]:
    symbol = symbol.strip()
    if not symbol:
        return mcp_error(
            None, HTTPException(status_code=400, detail="symbol is required.")
        )
    normalized_limit = max(1, min(limit, 10))
    normalized_days = max(1, min(days, 90))
    return run_cached_tool(
        "get_a_share_news",
        {
            "symbol": symbol,
            "limit": normalized_limit,
            "days": normalized_days,
            "include_industry_context": include_industry_context,
        },
        300,
        lambda: get_news_data(
            symbol, normalized_limit, normalized_days, include_industry_context
        ),
        symbol,
        max_stale_age_seconds=3600,
        partial_ttl_seconds=20,
    )


@mcp.tool(
    name="get_a_share_announcements",
    title="Get official A-share company announcements",
    description=(
        "Get recent official company announcements from the Shanghai or Shenzhen Stock Exchange, "
        "with mechanical event tags and original PDF links."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_a_share_announcements(
    symbol: str,
    days: int = 30,
    limit: int = 10,
) -> dict[str, Any]:
    symbol = symbol.strip()
    if not symbol:
        return mcp_error(
            None,
            HTTPException(status_code=400, detail="symbol is required."),
        )
    normalized_days = max(1, min(days, 365))
    normalized_limit = max(1, min(limit, 25))
    return run_cached_tool(
        "get_a_share_announcements",
        {"symbol": symbol, "days": normalized_days, "limit": normalized_limit},
        300,
        lambda: get_announcement_data(symbol, normalized_days, normalized_limit),
        symbol,
    )


@mcp.tool(
    name="get_a_share_event_timeline",
    title="Build an A-share event timeline",
    description=(
        "Mechanically cluster recent official announcements and attributed media reports for one company, preserve "
        "the distinction between disclosure/publication time and real-world event time, and attach 1/3/5-session "
        "forward-adjusted price feedback plus nearby disclosed capital activity where available. Date proximity is "
        "not causation; no sentiment or impact judgement is made."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_a_share_event_timeline(
    symbol: str,
    days: int = 60,
    limit: int = 10,
) -> dict[str, Any]:
    symbol = symbol.strip()
    if not symbol:
        return mcp_error(
            None, HTTPException(status_code=400, detail="symbol is required.")
        )
    normalized_days = max(1, min(days, 90))
    normalized_limit = max(1, min(limit, 20))
    return run_cached_tool(
        "get_a_share_event_timeline",
        {"symbol": symbol, "days": normalized_days, "limit": normalized_limit},
        300,
        lambda: get_event_timeline_data(symbol, normalized_days, normalized_limit),
        symbol,
        max_stale_age_seconds=3600,
    )


@mcp.tool(
    name="get_a_share_historical_context",
    title="Get mechanical A-share historical context",
    description=(
        "Get forward-adjusted 20, 60, 120, and 250-session returns, volatility, drawdown, "
        "range, turnover, volume, turnover-rate, and amplitude context without scores or recommendations."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_a_share_historical_context(symbol: str) -> dict[str, Any]:
    symbol = symbol.strip()
    if not symbol:
        return mcp_error(
            None,
            HTTPException(status_code=400, detail="symbol is required."),
        )
    cache_parameters = {
        "symbol": symbol,
        "_history_cache_scope": historical_context_cache_scope(),
    }
    return run_cached_tool(
        "get_a_share_historical_context",
        cache_parameters,
        300,
        lambda: get_cached_historical_context_data(symbol),
        symbol,
    )


@mcp.tool(
    name="get_a_share_security_status",
    title="Get A-share adjustment and security-status facts",
    description=(
        "Get price-history adjustment, listing, ST-name, standard price-limit reference, current quote observation, "
        "and recent official corporate-action announcement facts without inferring a trading decision."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_a_share_security_status(symbol: str) -> dict[str, Any]:
    symbol = symbol.strip()
    if not symbol:
        return mcp_error(
            None,
            HTTPException(status_code=400, detail="symbol is required."),
        )
    return run_cached_tool(
        "get_a_share_security_status",
        {"symbol": symbol},
        60,
        lambda: get_security_status_data(symbol),
        symbol,
    )


@mcp.tool(
    name="get_a_share_decision_context",
    title="Get a multi-source market evidence packet",
    description=(
        "Concurrently gather quote, compact intraday structure, historical context, security status, relative strength, "
        "official announcements, financials, and market overview, including market_cross_checks that preserve "
        "simultaneous breadth weakness and sector relative resilience. Returns evidence and missing-data reasons only; "
        "when a component misses the response budget it also returns exact recommended follow-up tool calls. "
        "It does not produce a recommendation, score, trade, or automated financial decision."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_a_share_decision_context(
    symbol: str,
    benchmark_symbol: str | None = None,
) -> dict[str, Any]:
    symbol = symbol.strip()
    if not symbol:
        return mcp_error(
            None,
            HTTPException(status_code=400, detail="symbol is required."),
        )
    parameters = {
        "symbol": symbol,
        "benchmark_symbol": benchmark_symbol,
    }
    return run_cached_tool(
        "get_a_share_decision_context",
        parameters,
        5,
        lambda: get_decision_context_data(symbol, benchmark_symbol),
        symbol,
    )


@mcp.tool(
    name="get_a_share_relative_strength",
    title="Compare A-share relative strength",
    description=(
        "Compare one A-share or exchange-listed fund with an index benchmark and optional peers "
        "using one public batch snapshot."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_a_share_relative_strength(
    symbol: str,
    benchmark_symbol: str | None = None,
    peer_symbols: list[str] | None = None,
) -> dict[str, Any]:
    symbol = symbol.strip()
    if not symbol:
        return mcp_error(
            None,
            HTTPException(status_code=400, detail="symbol is required."),
        )
    parameters = {
        "symbol": symbol,
        "benchmark_symbol": benchmark_symbol,
        "peer_symbols": peer_symbols or [],
    }
    return run_cached_tool(
        "get_a_share_relative_strength",
        parameters,
        2,
        lambda: get_relative_strength_data(
            symbol,
            benchmark_symbol,
            peer_symbols,
        ),
        symbol,
    )


@mcp.tool(
    name="scan_a_share_intraday_anomalies",
    title="Scan mechanical A-share snapshot anomalies",
    description=(
        "Scan up to 20 A-share, ETF, LOF, or explicit index identifiers for caller-controlled "
        "daily move, volume ratio, turnover, opening-gap, day-range, and benchmark-relative conditions."
    ),
    annotations=READ_ONLY_TOOL,
)
def scan_a_share_intraday_anomalies(
    symbols: list[str],
    benchmark_symbol: str | None = None,
    change_pct_min: float = 3.0,
    volume_ratio_min: float = 2.0,
    turnover_rate_min: float = 5.0,
    gap_pct_min: float = 2.0,
    near_extreme_pct: float = 0.3,
    relative_strength_min: float = 2.0,
    include_untriggered: bool = False,
) -> dict[str, Any]:
    parameters = {
        "symbols": symbols,
        "benchmark_symbol": benchmark_symbol,
        "change_pct_min": change_pct_min,
        "volume_ratio_min": volume_ratio_min,
        "turnover_rate_min": turnover_rate_min,
        "gap_pct_min": gap_pct_min,
        "near_extreme_pct": near_extreme_pct,
        "relative_strength_min": relative_strength_min,
        "include_untriggered": include_untriggered,
    }
    return run_cached_tool(
        "scan_a_share_intraday_anomalies",
        parameters,
        2,
        lambda: scan_intraday_anomalies_data(**parameters),
    )


@mcp.tool(
    name="get_a_share_sector_rankings",
    title="Get A-share sector rankings",
    description=(
        "Get a mechanically sorted public industry or concept-board snapshot. "
        "Industry requests can select one disclosed level to avoid mixed-level rankings."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_a_share_sector_rankings(
    sector_type: str = "industry",
    level: str = "2",
    sort_by: str = "change_pct",
    limit: int = 20,
) -> dict[str, Any]:
    normalized_limit = max(1, min(limit, 50))
    return run_cached_tool(
        "get_a_share_sector_rankings",
        {
            "sector_type": sector_type,
            "level": level,
            "sort_by": sort_by,
            "limit": normalized_limit,
        },
        10,
        lambda: get_sector_rankings_data(
            sector_type,
            level,
            sort_by,
            normalized_limit,
        ),
        max_stale_age_seconds=300,
    )


@mcp.tool(
    name="get_a_share_sector_rotation",
    title="Get multi-session A-share sector rotation facts",
    description=(
        "Compare public industry or concept boards across caller-selected 1-20 session lookbacks, including returns "
        "relative to CSI 300, current turnover and breadth, five-session persistence, and 20-session closing-high facts. "
        "Unavailable history and leader continuity remain explicit; no main-line or trading label is assigned."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_a_share_sector_rotation(
    sector_type: str = "industry",
    level: str = "2",
    lookbacks: list[int] | None = None,
    limit: int = 10,
) -> dict[str, Any]:
    normalized_limit = max(1, min(limit, 20))
    normalized_lookbacks = lookbacks or [1, 3, 5, 10, 20]
    parameters = {
        "sector_type": sector_type,
        "level": level,
        "lookbacks": normalized_lookbacks,
        "limit": normalized_limit,
    }
    return run_cached_tool(
        "get_a_share_sector_rotation",
        parameters,
        300,
        lambda: get_sector_rotation_data(**parameters),
        max_stale_age_seconds=3600,
        partial_ttl_seconds=15,
    )


@mcp.tool(
    name="get_overnight_risk_packet",
    title="Get an overnight cross-market observation packet",
    description=(
        "Return latest free public observations for Shanghai, LME and COMEX copper, USD/CNY, Nasdaq futures and "
        "index, FTSE China A50 futures, and Hang Seng futures with venue timestamps. Missing dollar-index or US "
        "Treasury-yield routes remain explicit. This tool reports facts only and does not predict the next A-share session."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_overnight_risk_packet(detail_level: str = "summary") -> dict[str, Any]:
    if detail_level not in {"summary", "raw"}:
        return mcp_error(
            None,
            HTTPException(
                status_code=400, detail="detail_level must be summary or raw."
            ),
        )
    return run_cached_tool(
        "get_overnight_risk_packet",
        {"detail_level": detail_level},
        15,
        lambda: get_overnight_risk_packet_data(detail_level),
        max_stale_age_seconds=1800,
    )


@mcp.tool(
    name="get_a_share_limit_activity",
    title="Get A-share limit activity facts",
    description=(
        "Get public limit-up, limit-down, open-board, seal-rate, consecutive-board, board-height, "
        "exchange breakdown, and selected security details for the latest available trading day. "
        "Returns mechanical facts only and does not label sentiment or infer trading impact."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_a_share_limit_activity(limit: int = 20) -> dict[str, Any]:
    normalized_limit = max(1, min(limit, 50))
    return run_cached_tool(
        "get_a_share_limit_activity",
        {"limit": normalized_limit},
        30,
        lambda: get_limit_activity_data(normalized_limit),
        max_stale_age_seconds=3600,
    )


@mcp.tool(
    name="get_a_share_market_snapshot",
    title="Capture a synchronized A-share market snapshot",
    description=(
        "Capture market overview, an optional target security, and up to nine peers in one bounded request. "
        "Returns one snapshot_id, component timestamps, maximum source-time difference, price conflicts, data age, "
        "recommended source, missing fields, and source errors. Arbitrary historical as-of reconstruction is rejected."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_a_share_market_snapshot(
    symbol: str | None = None,
    peer_symbols: list[str] | None = None,
    as_of: str | None = None,
    sector_limit: int = 5,
    detail_level: str = "summary",
) -> dict[str, Any]:
    started_at = perf_counter()
    if detail_level not in {"summary", "raw"}:
        return mcp_error(
            symbol,
            HTTPException(
                status_code=400, detail="detail_level must be summary or raw."
            ),
            started_at,
        )
    normalized_symbol = symbol.strip() if symbol else None
    normalized_sector_limit = max(1, min(sector_limit, 10))
    return run_cached_tool(
        "get_a_share_market_snapshot",
        {
            "symbol": normalized_symbol,
            "peer_symbols": peer_symbols or [],
            "as_of": as_of,
            "sector_limit": normalized_sector_limit,
            "detail_level": detail_level,
        },
        2,
        lambda: get_market_snapshot_data(
            normalized_symbol,
            peer_symbols,
            as_of,
            normalized_sector_limit,
            detail_level,
        ),
        normalized_symbol,
        max_stale_age_seconds=15,
    )


@mcp.tool(
    name="get_a_share_market_overview",
    title="Get A-share market overview",
    description=(
        "Get major and style index quotes, all-market A-share breadth, turnover, limit statistics, "
        "leading industry-board performance, and mechanical market_cross_checks so broad weakness and relative "
        "sector resilience remain visible at the same time."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_a_share_market_overview(limit: int = 10) -> dict[str, Any]:
    normalized_limit = max(1, min(limit, 20))
    return run_cached_tool(
        "get_a_share_market_overview",
        {"limit": normalized_limit},
        5,
        lambda: get_market_overview_data(normalized_limit),
        max_stale_age_seconds=120,
    )


@mcp.tool(
    name="get_market_data_health",
    title="Get market data route health",
    description=(
        "Get observed availability, latency, recent failure rate, cache state, and degraded-mode status "
        "for the public quote, intraday, and ETF data routes. This is operational status, not investment advice."
    ),
    annotations=READ_ONLY_TOOL,
)
def get_market_data_health() -> dict[str, Any]:
    return run_cached_tool(
        "get_market_data_health",
        {},
        1,
        get_market_data_health_data,
    )


# Mount last so the health endpoint keeps its direct HTTP path.
app.mount("/", mcp_http_app)
