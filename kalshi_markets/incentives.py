"""Daily snapshots of confirmed Kalshi Predictions liquidity incentives."""

from __future__ import annotations

import logging
from collections import defaultdict
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from kalshi_markets.kalshi import KalshiClient, _meets_minimum_duration, _parse_datetime

ET = ZoneInfo("America/New_York")
LOGGER = logging.getLogger(__name__)
Row = dict[str, Any]
MARKET_FIELDS = (
    "ticker",
    "title",
    "yes_sub_title",
    "status",
    "open_time",
    "close_time",
    "yes_bid_dollars",
    "yes_ask_dollars",
    "volume_24h_fp",
    "open_interest_fp",
)


@dataclass(frozen=True)
class Period:
    id: str
    ticker: str
    start_date: str
    end_date: str
    period_reward: int
    target_size_fp: str | None
    discount_factor_bps: int | None
    max_reward_per_account: int | None
    first_seen: str
    category: str
    series_ticker: str
    series_title: str
    event_ticker: str
    event_title: str
    market: Row

    @property
    def start(self) -> datetime:
        return _parse_datetime(self.start_date)

    @property
    def end(self) -> datetime:
        return _parse_datetime(self.end_date)

    @property
    def pool(self) -> Decimal:
        # Kalshi reports period rewards and account caps in hundredths of a cent.
        return Decimal(self.period_reward) / 10_000

    @property
    def duration_us(self) -> int:
        return (self.end - self.start) // timedelta(microseconds=1)

    @property
    def daily(self) -> Decimal:
        return self.pool * 86_400_000_000 / self.duration_us

    @property
    def terms(self) -> tuple:
        size = Decimal(self.target_size_fp) if self.target_size_fp else None
        return size, self.discount_factor_bps, self.max_reward_per_account


@dataclass
class Inventory:
    periods: list[Period]
    markets: dict[str, Row]


class IncentiveClient(KalshiClient):
    def _programs(self, now: datetime) -> dict[str, Row]:
        programs = {}
        # Read upcoming first so that a period starting during the scan can
        # appear twice, rather than passing unnoticed between the two queries.
        for status in ("upcoming", "active"):
            rows = self._paginate(
                "/incentive_programs",
                "incentive_programs",
                {"status": status, "type": "liquidity", "limit": 10000},
                cursor_key="next_cursor",
            )
            for row in rows:
                if row["incentive_type"] != "liquidity":
                    continue
                start = _parse_datetime(row["start_date"])
                end = _parse_datetime(row["end_date"])
                if end <= start:
                    LOGGER.warning("Skipping invalid incentive interval %s", row["id"])
                elif end > now:
                    programs[row["id"]] = row
        return programs

    def snapshot(self, now: datetime, previous: list[Period]) -> Inventory:
        programs = self._programs(now)
        series = {s["ticker"]: s for s in self._fetch_series_rows()}
        allowed = self.settings.category_whitelist
        relevant = []
        for p in programs.values():
            series_id = p.get("series_ticker")
            if series_id and series_id not in series:
                raise RuntimeError(f"Unresolved incentive series {series_id}")
            if not series_id or series[series_id]["category"] in allowed:
                relevant.append(p)

        # Also check disappeared markets. A pause or settlement must not
        # generate a spurious removal or leak yesterday's quotes into the CSV.
        tickers = sorted(
            {p["market_ticker"] for p in relevant}
            | {p.ticker for p in previous if p.category in allowed}
        )
        markets = {}
        for offset in range(0, len(tickers), 90):
            chunk = tickers[offset : offset + 90]
            rows = self._paginate("/markets", "markets", {"tickers": ",".join(chunk)})
            if set(chunk) - {m["ticker"] for m in rows}:
                raise RuntimeError("Incomplete Kalshi incentive market metadata")
            for m in rows:
                if m["status"] not in ("active", "initialized"):
                    continue
                if m.get("mve_collection_ticker") or not _meets_minimum_duration(
                    m, self.settings.minimum_market_duration_days
                ):
                    continue
                markets[m["ticker"]] = m

        events = self._fetch_events(
            sorted({m["event_ticker"] for m in markets.values()})
        )
        first_seen = {p.id: p.first_seen for p in previous}
        periods = []
        for p in relevant:
            ticker = p["market_ticker"]
            if ticker not in markets:
                continue
            m = markets[ticker]
            event_id = m["event_ticker"]
            event = events.get(event_id)
            if not event or event["series_ticker"] not in series:
                raise RuntimeError(f"Missing Kalshi incentive metadata for {event_id}")
            s = series[event["series_ticker"]]
            if s["category"] not in allowed:
                continue
            periods.append(
                Period(
                    id=p["id"],
                    ticker=ticker,
                    start_date=p["start_date"],
                    end_date=p["end_date"],
                    period_reward=p["period_reward"],
                    target_size_fp=p.get("target_size_fp"),
                    discount_factor_bps=p.get("discount_factor_bps"),
                    max_reward_per_account=p.get("max_reward_per_account"),
                    first_seen=first_seen.get(p["id"], now.isoformat()),
                    category=s["category"],
                    series_ticker=s["ticker"],
                    series_title=s.get("title", ""),
                    event_ticker=event_id,
                    event_title=event.get("title") or event_id,
                    market={k: m.get(k) for k in MARKET_FIELDS},
                )
            )
        return Inventory(periods, markets)


@dataclass(frozen=True)
class Change:
    period: Period
    status: str
    labels: tuple[str, ...]
    prior: Period | None = None

    @property
    def percent(self) -> Decimal | None:
        if not self.prior or not self.prior.daily:
            return None
        return (self.period.daily / self.prior.daily - 1) * 100


def next_report(now: datetime) -> datetime:
    local = now.astimezone(ET)
    check = local.replace(hour=5, minute=30, second=0, microsecond=0)
    return check if check > local else check + timedelta(days=1)


def _ending(period: Period, peers: list[Period], cutoff: datetime) -> bool:
    return period.end <= cutoff and not any(
        q.start <= period.end < q.end for q in peers
    )


def _term_changes(old: Period, new: Period) -> list[str]:
    labels = []
    # Cross-multiply to keep exactly 5% inclusive even for repeating daily
    # rates such as a $100 pool spread over seven days.
    before = old.period_reward * new.duration_us
    after = new.period_reward * old.duration_us
    if before != after and abs(after - before) * 100 >= before * 5:
        labels.append("improved" if after > before else "reduced")
    if old.terms != new.terms or (
        old.id == new.id and (old.start, old.end) != (new.start, new.end)
    ):
        labels.append("changed")
    return labels


def compare(
    previous: list[Period],
    observed: datetime | None,
    inventory: Inventory,
    now: datetime,
) -> list[Change]:
    """Compare coverage by market, retaining the individual periods in the CSV."""
    old = {p.id: p for p in previous}
    new = {p.id: p for p in inventory.periods}
    by_market = defaultdict(list)
    for p in new.values():
        by_market[p.ticker].append(p)
    # A period that ended since yesterday may be today's predecessor. Future
    # or early-withdrawn periods must not mask a genuine new start.
    expired = defaultdict(list)
    previous_by_market = defaultdict(list)
    for p in previous:
        previous_by_market[p.ticker].append(p)
        if p.end <= now and p.id not in new:
            expired[p.ticker].append(p)

    result = []
    cutoff = next_report(now)
    for p in new.values():
        upcoming = p.start > now
        status = "upcoming" if upcoming else "active"
        prior = old.get(p.id)
        peers = by_market[p.ticker]
        predecessor = max(
            (q for q in peers + expired[p.ticker] if q.start < p.start <= q.end),
            key=lambda q: q.start,
            default=None,
        )
        labels = []
        baseline = prior
        if observed is None:
            labels.append(status)
        elif prior is None or (prior.start > observed and not upcoming):
            baseline = predecessor
            if predecessor:
                labels.extend(_term_changes(predecessor, p) or ["renewal"])
            else:
                labels.append(
                    "announced" if upcoming else "started" if prior else "new"
                )
        if prior:
            edits = _term_changes(prior, p)
            if edits:
                baseline = prior
                labels.extend(edits)
            elif prior.period_reward != p.period_reward:
                labels.append("minor")
        warned = (
            prior
            and observed
            and prior.end == p.end
            and _ending(prior, previous_by_market[p.ticker], next_report(observed))
        )
        if not warned and _ending(p, peers, cutoff):
            labels.append("ending")
        result.append(Change(p, status, tuple(dict.fromkeys(labels)), baseline))

    for p in previous:
        if p.id in new or p.ticker not in inventory.markets:
            continue
        boundary = max(p.start, min(p.end, now))
        if any(q.start <= boundary < q.end for q in by_market[p.ticker]):
            continue
        if observed and p.start > observed and p.end > now:
            label = "withdrawn"
        elif p.end > now:
            label = "early"
        else:
            label = "ended"
        current_market = inventory.markets[p.ticker]
        removed = replace(p, market={k: current_market.get(k) for k in MARKET_FIELDS})
        result.append(Change(removed, label, (label,)))
    return result
