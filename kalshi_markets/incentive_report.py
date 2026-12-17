"""Render a daily liquidity incentive digest and a filterable market CSV."""

import csv
import io
import re
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from urllib.parse import quote

from kalshi_markets.discord import DISCORD_CONTENT_LIMIT
from kalshi_markets.incentives import ET, Change, Period

SECTIONS = {
    "active": "🟢 Active",
    "upcoming": "📅 Upcoming",
    "new": "🆕 New active",
    "started": "🟢 Started",
    "announced": "📅 New upcoming",
    "improved": "📈 Pool increased",
    "reduced": "📉 Pool decreased",
    "changed": "✏️ Terms changed",
    "ending": "⏳ Ending before next report",
    "ended": "🔴 Ended",
    "early": "🔴 Ended early",
    "withdrawn": "❌ Withdrawn",
}


def event_url(p: Period) -> str:
    slug = re.sub("[^a-z0-9]+", "-", p.series_title.lower()).strip("-")
    if not slug:
        return ""
    path = "/".join(
        quote(x.lower(), safe="") for x in (p.series_ticker, slug, p.event_ticker)
    )
    return "https://kalshi.com/markets/" + path


def _cell(value):
    if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@")):
        return "'" + value  # Keep exchange-provided text inert in spreadsheets.
    return value


def render_csv(changes: list[Change], now: datetime) -> str:
    output = io.StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(
        [
            "category",
            "event_title",
            "market_title",
            "outcome",
            "event_ticker",
            "market_ticker",
            "incentive_id",
            "incentive_status",
            "trading_status",
            "change",
            "first_seen",
            "reward_pool_usd",
            "reward_pool_per_day_usd",
            "previous_pool_per_day_usd",
            "change_percent",
            "target_size",
            "discount_factor",
            "max_reward_per_account_usd",
            "start_et",
            "end_et",
            "hours_remaining",
            "market_open",
            "market_close",
            "yes_bid_usd",
            "yes_ask_usd",
            "spread_usd",
            "volume_24h",
            "open_interest",
            "event_url",
            "observed_at",
        ]
    )
    for change in sorted(
        changes,
        key=lambda c: (
            c.period.category,
            c.period.event_ticker,
            c.period.ticker,
            c.period.start,
        ),
    ):
        p = change.period
        m = p.market
        bid, ask = m.get("yes_bid_dollars"), m.get("yes_ask_dollars")
        spread = Decimal(ask) - Decimal(bid) if bid and ask else None
        remaining = max(0, (p.end - max(now, p.start)).total_seconds() / 3600)
        row = [
            p.category,
            p.event_title,
            m.get("title"),
            m.get("yes_sub_title"),
            p.event_ticker,
            p.ticker,
            p.id,
            change.status,
            m["status"],
            "|".join(change.labels),
            p.first_seen,
            p.pool,
            round(p.daily, 4),
            round(change.prior.daily, 4) if change.prior else None,
            round(change.percent, 4) if change.percent is not None else None,
            p.target_size_fp,
            Decimal(p.discount_factor_bps) / 10000
            if p.discount_factor_bps is not None
            else None,
            Decimal(p.max_reward_per_account) / 10000
            if p.max_reward_per_account is not None
            else None,
            p.start.astimezone(ET).isoformat(),
            p.end.astimezone(ET).isoformat(),
            round(remaining, 2) if change.status in ("active", "upcoming") else 0,
            m.get("open_time"),
            m.get("close_time"),
            bid,
            ask,
            spread,
            m.get("volume_24h_fp"),
            m.get("open_interest_fp"),
            event_url(p),
            now.isoformat(),
        ]
        writer.writerow(map(_cell, row))
    return output.getvalue()


def _amount(values: list[Decimal]) -> str:
    low, high = min(values), max(values)
    return f"${low:,.2f}" if low == high else f"${low:,.2f}–${high:,.2f}"


def _event(label: str, group: list[Change]) -> str:
    periods = [c.period for c in group]
    p = periods[0]
    title = " ".join(p.event_title.split())[:240].replace("[", "(").replace("]", ")")
    link = event_url(p)
    if link and len(link) < 350:
        title = f"[{title}](<{link}>)"
    count = len({q.ticker for q in periods})
    size = "1 market" if count == 1 else f"{count} markets"
    daily = _amount([q.daily for q in periods])
    if label in ("improved", "reduced"):
        before = _amount([c.prior.daily for c in group if c.prior])
        reward = f"{before} → {daily}/day"
        percentages = {round(c.percent, 2) for c in group if c.percent is not None}
        if len(percentages) == 1:
            reward += f" ({percentages.pop():+.2f}%)"
    else:
        reward = f"{_amount([q.pool for q in periods])} pool · {daily}/day"
    if count > 1:
        reward += " each"
    windows = {(q.start, q.end) for q in periods}
    if len(windows) == 1:
        dates = f"{p.start.astimezone(ET):%b %d %H:%M} → {p.end.astimezone(ET):%b %d %H:%M} ET"
    else:
        dates = "multiple periods (see CSV)"
    if label in ("withdrawn", "early"):
        dates = "originally " + dates
    return f"• **{title}** · {size}\n-# {reward} · {dates}"


def messages(changes: list[Change], now: datetime, initial: bool) -> list[str]:
    groups = defaultdict(lambda: defaultdict(lambda: defaultdict(list)))
    active, upcoming = set(), set()
    for c in changes:
        p = c.period
        if c.status == "active":
            active.add(p.ticker)
        elif c.status == "upcoming":
            upcoming.add(p.ticker)
        for label in c.labels:
            if label in SECTIONS:
                groups[label][p.category][p.event_ticker].append(c)
    heading = (
        f"💎 **Kalshi liquidity incentives** · {now.astimezone(ET):%b %d, %Y %H:%M} ET"
    )
    if initial:
        heading += " · Initial inventory"
    summary = [
        heading,
        f"{len(active):,} active markets · {len(upcoming):,} with upcoming periods",
    ]
    for label, section in SECTIONS.items():
        if label in groups:
            tickers = {
                c.period.ticker
                for events in groups[label].values()
                for items in events.values()
                for c in items
            }
            summary.append(f"{section} · {len(tickers):,}")
    if not groups:
        summary.append(
            "No matching incentives." if initial else "No reportable changes."
        )
    batches = ["\n".join(summary)]
    body = ""
    for label, section in SECTIONS.items():
        for category, events in sorted(groups[label].items()):
            header = f"**{section} · {category[:100]}**\n"
            prefix = header
            for group in sorted(
                events.values(),
                key=lambda rows: (
                    -max(c.period.daily for c in rows),
                    rows[0].period.event_ticker,
                ),
            ):
                entry = _event(label, group) + "\n"
                if (
                    len((body + prefix + entry).encode("utf-16-le"))
                    > 2 * DISCORD_CONTENT_LIMIT
                ):
                    batches.append(body.strip())
                    body, prefix = "", header
                body += prefix + entry
                prefix = ""
    if body:
        batches.append(body.strip())
    return batches
