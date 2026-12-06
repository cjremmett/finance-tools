from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from crypto_carry.carry import MIN_TIME_TO_EXPIRY, carry_row
from crypto_carry.coinbase import SPOT_PRODUCT, fetch_contracts, fetch_order_book, require_spot
from crypto_carry.models import CarrySnapshot


def fetch_carry_snapshot(timeout_seconds: float) -> CarrySnapshot:
    contracts = fetch_contracts(timeout_seconds)
    earliest_expiry = datetime.now(timezone.utc) + MIN_TIME_TO_EXPIRY
    contracts = [item for item in contracts if item.expires_at >= earliest_expiry]
    with ThreadPoolExecutor(max_workers=4) as executor:
        spot_fetch = executor.submit(fetch_order_book, SPOT_PRODUCT, timeout_seconds)
        books = list(
            executor.map(
                lambda contract: fetch_order_book(contract.product_id, timeout_seconds),
                contracts,
            )
        )
        spot_book = spot_fetch.result()

    observed_at = datetime.now(timezone.utc)
    spot = require_spot(spot_book, observed_at)
    rows = []
    for contract, book in zip(contracts, books, strict=True):
        if book is not None:
            row = carry_row(contract, book, spot, observed_at)
            if row is not None:
                rows.append(row)
    return CarrySnapshot(observed_at.isoformat(), str(spot.midpoint), rows)
