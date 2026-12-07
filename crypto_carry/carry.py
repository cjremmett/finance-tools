from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal

from crypto_carry.coinbase import BookLevel, Contract, OrderBook
from crypto_carry.models import CarryRow

MIN_TIME_TO_EXPIRY = timedelta(days=7)
ALERT_THRESHOLD = Decimal("15")


def _fill_price(levels: tuple[BookLevel, ...], amount: Decimal) -> Decimal | None:
    remaining = amount
    cost = Decimal(0)
    for level in levels:
        filled = min(remaining, level.size)
        cost += level.price * filled
        remaining -= filled
        if not remaining:
            return cost / amount
    return None


def carry_row(
    contract: Contract, futures: OrderBook, spot: OrderBook, observed_at: datetime
) -> CarryRow | None:
    remaining = contract.expires_at - observed_at
    if remaining < MIN_TIME_TO_EXPIRY or not futures.is_fresh(observed_at):
        return None

    spot_bid = _fill_price(spot.bids, contract.size_btc)
    spot_ask = _fill_price(spot.asks, contract.size_btc)
    futures_bid = _fill_price(futures.bids, Decimal(1))
    futures_ask = _fill_price(futures.asks, Decimal(1))
    if spot_bid is None or spot_ask is None or futures_bid is None or futures_ask is None:
        return None

    seconds = Decimal(str(remaining.total_seconds()))
    annualize = Decimal(365 * 86400 * 100) / seconds
    forward = (futures_bid - spot_ask) / spot_ask * annualize
    reverse = (spot_bid - futures_ask) / spot_bid * annualize
    direction, best = ("forward", forward) if forward >= reverse else ("reverse", reverse)
    return CarryRow(
        contract.product_id,
        contract.expires_at.isoformat(),
        str(best),
        direction,
        contract.view_only,
    )
