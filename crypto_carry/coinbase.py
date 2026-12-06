from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

from crypto_carry.common import ScrapeError, fetch_json, parse_timestamp

MARKET_URL = "https://api.coinbase.com/api/v3/brokerage/market"
SPOT_PRODUCT = "BTC-USD"
MAX_BOOK_AGE = timedelta(minutes=1)


@dataclass(frozen=True)
class Contract:
    product_id: str
    expires_at: datetime
    size_btc: Decimal
    view_only: bool


@dataclass(frozen=True)
class BookLevel:
    price: Decimal
    size: Decimal


@dataclass(frozen=True)
class OrderBook:
    observed_at: datetime
    bids: tuple[BookLevel, ...]
    asks: tuple[BookLevel, ...]

    def is_fresh(self, now: datetime) -> bool:
        return abs(now - self.observed_at) <= MAX_BOOK_AGE

    @property
    def midpoint(self) -> Decimal:
        return (self.bids[0].price + self.asks[0].price) / 2


def _positive_decimal(value: Any) -> Decimal:
    try:
        number = Decimal(str(value))
    except InvalidOperation as exc:
        raise ScrapeError(f"invalid decimal: {value!r}") from exc
    if not number.is_finite() or number <= 0:
        raise ScrapeError(f"expected positive decimal, got {value!r}")
    return number


def parse_contracts(payload: Any) -> list[Contract]:
    if not isinstance(payload, dict) or not isinstance(payload.get("products"), list):
        raise ScrapeError("invalid Coinbase futures product list")
    contracts = []
    for product in payload["products"]:
        details = product.get("future_product_details") or {}
        if (
            details.get("contract_code") != "BIT"
            or details.get("contract_expiry_type") != "EXPIRING"
            or details.get("venue") != "cde"
        ):
            continue
        session = product.get("fcm_trading_session_details") or {}
        if (
            product.get("is_disabled")
            or product.get("trading_disabled")
            or product.get("cancel_only")
            or product.get("auction_mode")
            or session.get("is_session_open") is False
        ):
            continue
        contracts.append(
            Contract(
                product_id=product["product_id"],
                expires_at=parse_timestamp(details["contract_expiry"]),
                size_btc=_positive_decimal(details["contract_size"]),
                view_only=bool(product.get("view_only")),
            )
        )
    return contracts


def fetch_contracts(timeout_seconds: float) -> list[Contract]:
    params: dict[str, str | int] = {
        "product_type": "FUTURE",
        "contract_expiry_type": "EXPIRING",
        "limit": 100,
    }
    contracts: dict[str, Contract] = {}
    while True:
        payload = fetch_json(f"{MARKET_URL}/products", timeout_seconds, params=params)
        contracts.update((item.product_id, item) for item in parse_contracts(payload))
        pagination = payload.get("pagination") or {}
        if not pagination.get("has_next"):
            return sorted(contracts.values(), key=lambda contract: contract.expires_at)
        cursor = pagination.get("next_cursor")
        if not cursor or cursor == params.get("cursor"):
            raise ScrapeError("invalid Coinbase product list pagination")
        params["cursor"] = cursor


def _levels(payload: Any) -> tuple[BookLevel, ...]:
    if not isinstance(payload, list):
        raise ScrapeError("invalid Coinbase order book levels")
    return tuple(
        BookLevel(_positive_decimal(level["price"]), _positive_decimal(level["size"]))
        for level in payload
    )


def parse_order_book(payload: Any, product_id: str) -> OrderBook | None:
    book = payload.get("pricebook") if isinstance(payload, dict) else None
    if not isinstance(book, dict) or book.get("product_id") != product_id:
        raise ScrapeError(f"invalid Coinbase order book for {product_id}")
    bids = _levels(book.get("bids"))
    asks = _levels(book.get("asks"))
    if not bids or not asks:
        return None
    bids = tuple(sorted(bids, key=lambda level: level.price, reverse=True))
    asks = tuple(sorted(asks, key=lambda level: level.price))
    if bids[0].price > asks[0].price:
        return None
    return OrderBook(parse_timestamp(book.get("time")), bids, asks)


def fetch_order_book(product_id: str, timeout_seconds: float) -> OrderBook | None:
    spot = product_id == SPOT_PRODUCT
    payload = fetch_json(
        f"{MARKET_URL}/product_book",
        timeout_seconds,
        params={"product_id": product_id, "limit": 50 if spot else 1},
        missing_ok=not spot,
    )
    return None if payload is None else parse_order_book(payload, product_id)


def require_spot(book: OrderBook | None, now: datetime) -> OrderBook:
    if book is None or not book.is_fresh(now):
        raise ScrapeError("Coinbase BTC-USD has no fresh two-sided order book")
    return book
