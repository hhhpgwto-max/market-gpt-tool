"""Parse identity-bound public company pages without inferring missing facts."""

import re
from datetime import date
from html.parser import HTMLParser


class ReferencePage(HTMLParser):
    def __init__(self, text: str):
        super().__init__(convert_charrefs=True)
        self.title = ""
        self.tables = []
        self._in_title = False
        self._table = None
        self._row = None
        self._cell = None
        self.feed(text)

    def handle_starttag(self, tag, attrs):
        if tag == "title":
            self._in_title = True
        elif tag == "table":
            self._table = []
        elif tag == "tr" and self._table is not None:
            self._row = []
        elif tag in {"td", "th"} and self._row is not None:
            self._cell = []

    def handle_data(self, data):
        if self._in_title:
            self.title += data
        if self._cell is not None:
            self._cell.append(data)

    def handle_endtag(self, tag):
        if tag == "title":
            self._in_title = False
        elif tag in {"td", "th"} and self._cell is not None:
            self._row.append(" ".join("".join(self._cell).split()))
            self._cell = None
        elif tag == "tr" and self._row is not None:
            self._table.append(self._row)
            self._row = None
        elif tag == "table" and self._table is not None:
            self.tables.append(self._table)
            self._table = None

    def identity(self, symbol: str) -> str:
        match = re.fullmatch(
            r"(.+)\((\d{6})\)(?:公司资料|相关资料)_新浪财经_新浪网", self.title.strip()
        )
        if not match or match[2] != symbol or "\ufffd" in match[1]:
            raise ValueError("Sina reference identity/shape mismatch")
        return match[1]

    def field(self, label: str) -> str | None:
        values = [
            row[i + 1]
            for table in self.tables
            for row in table
            for i, cell in enumerate(row[:-1])
            if cell.rstrip("：:") == label
        ]
        if len(set(values)) == 1 and values[0] not in {"", "--", "-"}:
            return values[0]
        return None


def parse_company_profile(text: str, symbol: str, exchange: str) -> dict:
    page = ReferencePage(text)
    name = page.identity(symbol)
    expected = {
        "SZSE": "深圳证券交易所",
        "SSE": "上海证券交易所",
        "BSE": "北京证券交易所",
    }[exchange]
    if page.field("上市市场") != expected:
        raise ValueError("Sina reference exchange mismatch")
    company_name = page.field("公司名称")
    listing = page.field("上市日期")
    if (
        not company_name
        or "\ufffd" in company_name
        or not listing
        or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", listing)
    ):
        raise ValueError("Sina reference company/listing date missing")
    parsed = date.fromisoformat(listing)
    if parsed > date.today() or parsed.year < 1990:
        raise ValueError("Sina reference listing date out of range")
    return {
        "symbol": symbol,
        "name": name,
        "company_name": company_name,
        "listing_date": listing,
    }


def parse_company_industry(text: str, symbol: str) -> dict:
    page = ReferencePage(text)
    page.identity(symbol)
    industries = []
    for table in page.tables:
        cells = [cell for row in table for cell in row]
        if "所属行业板块" not in cells or not any(
            "此为申万行业分类" in cell for cell in cells
        ):
            continue
        industries.extend(
            row[0] for row in table if len(row) == 2 and row[1] == "点击查看"
        )
    if (
        len(set(industries)) != 1
        or industries[0] in {"", "--", "-"}
        or "\ufffd" in industries[0]
    ):
        raise ValueError("Sina reference industry classification unavailable")
    return {
        "industry": industries[0],
        "industry_classification": "Shenwan_classification_as_published_by_Sina",
    }
