"""Strict parsers for public overview fallback pages (no network or trade logic)."""

import json
import re
from datetime import datetime, timedelta, timezone
from math import isfinite


def parse_sina_industries(text: str) -> list[dict]:
    match = re.fullmatch(
        r"\s*var\s+S_Finance_bankuai_sinaindustry\s*=\s*(\{.*\})\s*;?\s*", text, re.S
    )
    if not match:
        raise ValueError("Unexpected Sina industry response shape")
    payload = json.loads(match.group(1))
    if not isinstance(payload, dict) or not 1 <= len(payload) <= 500:
        raise ValueError("Invalid Sina industry universe")
    boards = []
    for key, raw in payload.items():
        if not isinstance(raw, str):
            raise ValueError("Invalid Sina industry row")
        fields = raw.split(",")
        if (
            len(fields) != 13
            or fields[0] != key
            or not re.fullmatch(r"new_[a-z0-9]+", key)
            or not fields[1]
            or "\ufffd" in fields[1]
        ):
            raise ValueError("Sina industry identity mismatch")
        count = int(fields[2])
        change = float(fields[5])
        turnover = float(fields[7])
        if (
            not 0 < count <= 10000
            or not isfinite(change)
            or not isfinite(turnover)
            or turnover < 0
        ):
            raise ValueError("Invalid Sina industry numeric fields")
        boards.append(
            {
                "symbol": key,
                "name": fields[1],
                "industry_name": fields[1],
                "sector_type": "industry",
                "level": None,
                "industry_level": None,
                "classification": "sina_industry_not_shenwan",
                "change_pct": change,
                "turnover": turnover,
                "turnover_unit": "CNY",
                "stock_count": count,
                "rise_count": None,
                "fall_count": None,
                "flat_count": None,
                "market_time": None,
                "source_time_status": "not_provided_by_source",
                "data_status": "partial_data",
                "source": "sina_industry_public",
            }
        )
    return sorted(boards, key=lambda x: x["change_pct"], reverse=True)


def parse_legulegu_breadth(text: str) -> dict:
    if "\ufffd" in text:
        raise ValueError("Market breadth page encoding invalid")
    if "沪深两市" not in text:
        raise ValueError("Market breadth coverage could not be verified")
    stamp = re.search(
        r'class=["\x27]market-activity-time["\x27][^>]*>\s*(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)\s*<',
        text,
    )
    if not stamp:
        raise ValueError("Market breadth source timestamp missing")
    observed = datetime.strptime(stamp.group(1), "%Y-%m-%d %H:%M:%S").replace(
        tzinfo=timezone(timedelta(hours=8))
    )
    counts = {}
    for label, key in (
        ("上涨", "rise_count"),
        ("下跌", "fall_count"),
        ("平盘", "flat_count"),
    ):
        hits = re.findall(
            r"<td[^>]*>\s*" + label + r"\s*</td>\s*<td[^>]*>\s*(\d+)\s*</td>", text
        )
        if len(hits) != 1:
            raise ValueError("Market breadth count missing or ambiguous")
        counts[key] = int(hits[0])
    counts["stock_count"] = sum(counts.values())
    if not 1 <= counts["stock_count"] <= 20000:
        raise ValueError("Invalid market breadth count total")
    return {
        "counts": counts,
        "market_time": observed.isoformat(),
        "coverage": "SSE_SZSE_only_excludes_BSE",
    }


def validate_eastmoney_aggregate(payload: object) -> None:
    if not isinstance(payload, dict) or payload.get("rc", 0) != 0:
        raise ValueError("Invalid market aggregate envelope")
    data = payload.get("data")
    rows = data.get("diff") if isinstance(data, dict) else None
    if not isinstance(rows, list) or len(rows) != 3:
        raise ValueError("Market aggregate requires exactly three exchange rows")
    expected = {"000002": 1, "399107": 0, "899050": 0}
    seen = set()
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("Invalid market aggregate row")
        code = row.get("f12")
        if not isinstance(code, str):
            raise ValueError("Market aggregate identity mismatch")
        if (
            code not in expected
            or code in seen
            or row.get("f13", expected[code]) != expected[code]
        ):
            raise ValueError("Market aggregate identity mismatch")
        seen.add(code)
        for field in ("f104", "f105", "f106", "f6"):
            value = row.get(field)
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not isfinite(value)
                or value < 0
            ):
                raise ValueError("Invalid market aggregate counts or turnover")
            if field != "f6" and int(value) != value:
                raise ValueError("Market aggregate counts must be integers")
