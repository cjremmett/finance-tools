from __future__ import annotations

import re
from datetime import date

from bs4 import BeautifulSoup, Tag

from interest_rates_scraper.models import RateObservation, ScrapeResult
from interest_rates_scraper.scrapers.common import (
    ScrapeError,
    fetch_text,
    normalize_percent,
)

X_MONEY_RATES_URL = "https://money.x.com/en/i/interest-faq"

_HEADLINE_KEY = "x_money_premium_plus_apy"
_HEADLINE_NAME = "X Money Premium+ APY"

_PERCENT_RE = re.compile(r"^(\d+(?:\.\d+)?)\s*%$")
_NA_RE = re.compile(r"^n/?a$", re.IGNORECASE)
_AMOUNT_RE = re.compile(r"\$[0-9][0-9,]*")


def _cell_text(cell: Tag) -> str:
    return re.sub(r"\s+", " ", cell.get_text(" ", strip=True)).strip()


def _is_premium_plus(text: str) -> bool:
    compact = re.sub(r"\s+", " ", text).strip().lower().replace("premium +", "premium+")
    return "premium+" in compact


def _span(cell: Tag, name: str) -> int:
    raw = cell.get(name) or 1
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise ScrapeError(f"invalid X Money table {name}") from exc
    if value < 1:
        raise ScrapeError(f"invalid X Money table {name}")
    return value


def _expand_table(table: Tag) -> list[list[str]]:
    """Repeat rowspan and colspan cells so each row has the same columns."""
    grid: list[list[str]] = []
    carry: dict[int, tuple[int, str]] = {}
    for tr in table.find_all("tr"):
        cells = tr.find_all(["th", "td"], recursive=False)
        if not cells and not carry:
            continue
        row: list[str] = []
        col = 0
        cell_index = 0
        while cell_index < len(cells) or carry:
            pending = carry.get(col)
            if pending is not None:
                remaining, text = pending
                row.append(text)
                if remaining == 1:
                    del carry[col]
                else:
                    carry[col] = (remaining - 1, text)
                col += 1
                continue
            if cell_index >= len(cells):
                break
            cell = cells[cell_index]
            cell_index += 1
            text = _cell_text(cell)
            rowspan = _span(cell, "rowspan")
            colspan = _span(cell, "colspan")
            for offset in range(colspan):
                row.append(text)
                if rowspan > 1:
                    carry[col + offset] = (rowspan - 1, text)
            col += colspan
        if any(cell for cell in row):
            grid.append(row)
    return grid


def _apy_column(header: list[str]) -> int:
    matches = [
        index
        for index, cell in enumerate(header)
        if "annual percentage yield" in cell.lower()
    ]
    if len(matches) != 1:
        raise ScrapeError("X Money rates table is missing an APY column")
    return matches[0]


def _is_standard_rate(row: list[str]) -> bool:
    return any("standard rate" in cell.lower() for cell in row)


def _is_rate_label(text: str) -> bool:
    lowered = text.lower()
    return "standard rate" in lowered or "boosted rate" in lowered


def _balance_band(row: list[str], apy_column: int) -> str | None:
    if apy_column <= 0 or apy_column >= len(row):
        raise ScrapeError("X Money Premium+ row is missing the APY")
    band = row[apy_column - 1].strip()
    if (
        not band
        or _is_rate_label(band)
        or _PERCENT_RE.fullmatch(band)
        or _NA_RE.fullmatch(band)
    ):
        return None
    return band


def _is_first_tier(band: str) -> bool:
    lowered = band.lower()
    return "first" in lowered or "up to" in lowered


def _is_excess_tier(band: str) -> bool:
    lowered = band.lower()
    return any(word in lowered for word in ("above", "over", "excess"))


def _band_phrase(band: str) -> str:
    amount = _AMOUNT_RE.search(band)
    money = amount.group(0) if amount else None
    if money and _is_excess_tier(band):
        return f"above {money}"
    if money and _is_first_tier(band):
        return f"first {money}"
    return band


def _excess_key(band: str) -> str:
    amount = _AMOUNT_RE.search(band)
    slug = amount.group(0)[1:].replace(",", "") if amount else "threshold"
    return f"{_HEADLINE_KEY}_above_{slug}"


def _parse_apy_cell(value: str) -> str:
    cleaned = value.strip()
    if _NA_RE.fullmatch(cleaned):
        raise ScrapeError(
            f"expected a numeric APY for {_HEADLINE_NAME}, found {value!r}"
        )
    match = _PERCENT_RE.fullmatch(cleaned)
    if not match:
        raise ScrapeError(f"invalid X Money APY cell: {value!r}")
    return normalize_percent(match.group(1))


def _effective_date(text: str) -> str | None:
    match = re.search(
        r"effective as of\s+(\d{1,2})/(\d{1,2})/(\d{4})",
        text,
        flags=re.IGNORECASE,
    )
    if not match:
        return None
    try:
        return date(
            int(match.group(3)), int(match.group(1)), int(match.group(2))
        ).isoformat()
    except ValueError as exc:
        raise ScrapeError(
            f"invalid X Money effective date: {match.group(1)}/{match.group(2)}/{match.group(3)}"
        ) from exc


def _rates_grid(soup: BeautifulSoup) -> list[list[str]]:
    matches: list[list[list[str]]] = []
    for table in soup.find_all("table"):
        rows = _expand_table(table)
        if not rows:
            continue
        header_indexes = [
            index
            for index, row in enumerate(rows)
            if any("annual percentage yield" in cell.lower() for cell in row)
        ]
        if len(header_indexes) != 1:
            continue
        header_index = header_indexes[0]
        body = rows[header_index:]
        if any(_is_premium_plus(row[0]) for row in body[1:] if row):
            matches.append(body)
    if not matches:
        raise ScrapeError("X Money rates table was not found")
    if len(matches) > 1:
        raise ScrapeError("multiple X Money rates tables were found")
    return matches[0]


def _premium_plus_rates(rows: list[list[str]]) -> list[tuple[str | None, str]]:
    apy_column = _apy_column(rows[0])
    parsed: list[tuple[str | None, str]] = []
    for row in rows[1:]:
        if not row or not _is_premium_plus(row[0]) or not _is_standard_rate(row):
            continue
        if len(row) <= apy_column:
            raise ScrapeError("X Money Premium+ row is missing the APY")
        parsed.append((_balance_band(row, apy_column), _parse_apy_cell(row[apy_column])))
    if not parsed:
        raise ScrapeError("expected X Money Premium+ standard APY rows, found 0")
    return parsed


def _headline_index(rates: list[tuple[str | None, str]]) -> int:
    if len(rates) == 1:
        return 0
    for index, (band, _) in enumerate(rates):
        if band and _is_first_tier(band):
            return index
    for index, (band, _) in enumerate(rates):
        if band is None or not _is_excess_tier(band):
            return index
    return 0


def _observations(
    rates: list[tuple[str | None, str]], effective_date: str | None
) -> list[RateObservation]:
    # The first-balance tier continues the historical Premium+ series. Extra
    # balance tiers are separate products so a change to either rate is visible.
    headline = _headline_index(rates)
    observations: list[RateObservation] = []
    seen: set[str] = set()
    for index, (band, rate) in enumerate(rates):
        if index == headline:
            product_key = _HEADLINE_KEY
            product_name = (
                _HEADLINE_NAME if band is None else f"{_HEADLINE_NAME} ({_band_phrase(band)})"
            )
        else:
            if band is None:
                raise ScrapeError("X Money Premium+ tiers are missing balance labels")
            product_key = _excess_key(band)
            product_name = f"{_HEADLINE_NAME} ({_band_phrase(band)})"
        if product_key in seen:
            raise ScrapeError(f"duplicate X Money product {product_key}")
        seen.add(product_key)
        metadata = {"balance_tier": band} if band else {}
        observations.append(
            RateObservation(
                source="x_money",
                product_key=product_key,
                product_name=product_name,
                product_type="savings_apy",
                rate_percent=rate,
                source_url=X_MONEY_RATES_URL,
                source_effective_date=effective_date,
                metadata=metadata,
            )
        )
    return observations


def parse_x_money(html: str) -> ScrapeResult:
    soup = BeautifulSoup(html, "html.parser")
    rates = _premium_plus_rates(_rates_grid(soup))
    effective_date = _effective_date(soup.get_text(" ", strip=True))
    observations = _observations(rates, effective_date)
    return ScrapeResult(
        source="x_money",
        source_effective_date=effective_date,
        observations=observations,
    )


def scrape_x_money(timeout_seconds: float) -> ScrapeResult:
    return parse_x_money(fetch_text(X_MONEY_RATES_URL, timeout_seconds))
