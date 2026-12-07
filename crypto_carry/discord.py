from __future__ import annotations

from decimal import Decimal

import requests

from crypto_carry.carry import ALERT_THRESHOLD
from crypto_carry.common import parse_timestamp
from crypto_carry.config import Settings
from crypto_carry.models import CarrySnapshot, WeeklyRange

DIRECTIONS = {
    "forward": "buy spot / short futures",
    "reverse": "short spot / buy futures",
}


def build_alert(snapshot: CarrySnapshot) -> str:
    observed = int(parse_timestamp(snapshot.observed_at).timestamp())
    lines = [
        f"**BTC carry yield above {ALERT_THRESHOLD}%**",
        f"BTC ${Decimal(snapshot.spot_price):,.2f} · <t:{observed}:F>",
    ]
    for row in snapshot.rows:
        access = " · view-only in Coinbase's public listing" if row.view_only else ""
        lines.append(
            f"• {row.product_id}  **{Decimal(row.yield_percent):.2f}%**"
            f"  {DIRECTIONS[row.direction]}{access}"
        )
    return "\n".join(lines)


def build_weekly_report(spot_price: Decimal, yields: WeeklyRange) -> str:
    lines = [
        "**BTC carry weekly report**",
        f"BTC ${spot_price:,.2f}",
    ]
    if yields.minimum is None or yields.maximum is None:
        lines.append("No carry yields recorded in the past week.")
    else:
        lines.append(
            f"Past week · minimum **{Decimal(yields.minimum):.2f}%**"
            f" · maximum **{Decimal(yields.maximum):.2f}%**"
            f" · {yields.observation_count:,} contract observations"
        )
    return "\n".join(lines)


def send_discord_message(content: str, settings: Settings) -> None:
    try:
        response = requests.post(
            settings.discord_webhook_url,
            params={"wait": "true"},
            json={"content": content, "allowed_mentions": {"parse": []}},
            headers={"User-Agent": "finance-tools-crypto-carry/0.1"},
            timeout=settings.http_timeout_seconds,
        )
    except requests.RequestException as exc:
        raise RuntimeError(
            f"Discord webhook request failed ({type(exc).__name__})"
        ) from None
    if not response.ok:
        raise RuntimeError(f"Discord webhook returned HTTP {response.status_code}")
