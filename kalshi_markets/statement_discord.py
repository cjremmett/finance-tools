from __future__ import annotations

from datetime import datetime
from decimal import Decimal

from kalshi_markets.discord import DISCORD_CONTENT_LIMIT
from kalshi_markets.statement import ZERO, Row, Statement


def _money(value: Decimal, *, signed: bool = False) -> str:
    amount = round(value, 2)
    prefix = "-" if amount < 0 else "+" if signed and amount else ""
    return f"{prefix}${abs(amount):,.2f}"


def _order_line(order: Row) -> str:
    filled = Decimal(order["fill_count_fp"])
    initial = Decimal(order["initial_count_fp"])
    remaining = Decimal(order["remaining_count_fp"])
    # New API orders may only specify directional exposure.
    side = order.get("side") or order["outcome_side"]
    action = order.get("action") or "bid"
    price = Decimal(order[f"{side}_price_dollars"])
    return (
        f"• `{order['ticker']}` {action} {side.upper()} @ ${price:f} · "
        f"{filled:f}/{initial:f} filled ({100 * filled / initial:.1f}%) · {remaining:f} left"
    )


def statement_messages(
    statement: Statement,
    observed_at: datetime,
    previous_at: datetime | None,
    previous_pnl: dict[str, str],
) -> list[str]:
    s = statement
    heading = f"**Kalshi account statement** · <t:{int(observed_at.timestamp())}:f>"
    proceeds = sum((h.proceeds for h in s.holdings), ZERO)
    marked = sum((h.marked for h in s.holdings), ZERO)
    lines = [
        heading,
        f"**Estimated account value  {_money(s.equity)}**",
        f"Cash {_money(s.cash)} · Estimated sale proceeds after fees {_money(proceeds)}",
    ]
    if any(h.remainder for h in s.holdings):
        lines.append(
            f"Includes {_money(marked)} marked separately on unsellable contracts."
        )
    lines.extend(
        [
            f"**All-time net P&L  {_money(s.net, signed=True)}**",
            (
                f"Trading {_money(s.trading, signed=True)} · Interest {_money(s.interest, signed=True)}"
                f" · Incentives {_money(s.incentives, signed=True)}"
            ),
        ]
    )
    if s.other_credits:
        lines.append(f"Other credits {_money(s.other_credits, signed=True)}")
    if abs(s.unexplained) >= Decimal("0.005"):
        lines.append(
            f"⚠ Unreconciled cash adjustment {_money(s.unexplained, signed=True)}"
        )

    changes = {
        h.ticker: s.market_pnl[h.ticker] - Decimal(previous_pnl.get(h.ticker, "0"))
        for h in s.holdings
    }
    if previous_at is None:
        lines.append("\n**Open positions** · Change unavailable on first snapshot")
    else:
        total = _money(sum(changes.values(), ZERO), signed=True)
        lines.append(
            f"\n**Open positions  {total}** since <t:{int(previous_at.timestamp())}:f>"
        )
    if not s.holdings:
        lines.append("None")
    for h in s.holdings:
        side = "YES" if h.quantity > 0 else "NO"
        title = " ".join(h.title.split())[:140]
        line = f"• {title} (`{h.ticker}`)\n  {abs(h.quantity):f} {side} · {_money(h.value)}"
        if previous_at is not None:
            line += f" · Δ {_money(changes[h.ticker], signed=True)}"
        if h.remainder:
            line += f" · {h.remainder:f} unsellable marked at {_money(h.marked)} ({h.mark_source})"
        lines.append(line)

    lines.append("\n**Open orders**")
    lines.extend([_order_line(o) for o in s.orders] or ["None"])
    messages = []
    current = ""
    for line in lines:
        candidate = f"{current}\n{line}" if current else line
        if len(candidate) > DISCORD_CONTENT_LIMIT:
            messages.append(current)
            current = f"{heading} (continued)\n{line}"
        else:
            current = candidate
    messages.append(current)
    return messages
