"""Read-only valuation of the primary Kalshi Predictions account."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from typing import Any

from kalshi_markets.kalshi import KalshiClient, _parse_datetime

Row = dict[str, Any]
ZERO = Decimal(0)
TAKER_RATE = Decimal("0.07")
QUADRATIC_FEES = {
    "quadratic",
    "quadratic_with_maker_fees",
    "quadratic_with_combo_maker_fees",
}


@dataclass(frozen=True)
class Holding:
    ticker: str
    title: str
    quantity: Decimal
    proceeds: Decimal
    remainder: Decimal
    marked: Decimal
    mark_source: str

    @property
    def value(self) -> Decimal:
        return self.proceeds + self.marked


@dataclass(frozen=True)
class Statement:
    cash: Decimal
    funding: Decimal
    interest: Decimal
    incentives: Decimal
    other_credits: Decimal
    trading: Decimal
    holdings: list[Holding]
    orders: list[Row]
    # Includes flat, unsettled markets so reopening doesn't count past gains again.
    market_pnl: dict[str, Decimal]

    @property
    def equity(self) -> Decimal:
        return self.cash + sum(h.value for h in self.holdings)

    @property
    def net(self) -> Decimal:
        return self.equity - self.funding

    @property
    def unexplained(self) -> Decimal:
        return (
            self.net
            - self.trading
            - self.interest
            - self.incentives
            - self.other_credits
        )


def taker_rate(market: Row, event: Row, series: Row, now: datetime) -> Decimal:
    waiver = market.get("fee_waiver_expiration_time")
    if waiver and _parse_datetime(waiver) > now:
        return ZERO
    fee_type = event.get("fee_type_override") or series["fee_type"]
    multiplier = event.get("fee_multiplier_override")
    if multiplier is None:
        multiplier = series["fee_multiplier"]
    if fee_type not in QUADRATIC_FEES:
        raise ValueError(f"Unsupported Kalshi fee model: {fee_type}")
    return TAKER_RATE * Decimal(str(multiplier))


def liquidate(
    market: Row,
    quantity: Decimal,
    bids: list[list[str]],
    rate: Decimal,
    orders: list[Row],
) -> Holding:
    """Estimate one taker order, excluding our own bids at each price."""
    side = "yes" if quantity > 0 else "no"
    own = defaultdict(Decimal)
    for order in orders:
        if order["ticker"] == market["ticker"] and order["outcome_side"] == side:
            own[Decimal(order[f"{side}_price_dollars"])] += Decimal(
                order["remaining_count_fp"]
            )

    remaining = abs(quantity)
    net = ZERO
    levels = sorted(((Decimal(p), Decimal(n)) for p, n in bids), reverse=True)
    for price, size in levels:
        taken = min(remaining, max(ZERO, size - own[price]))
        # Kalshi reports aggregate levels, not individual counterparties.
        fee = (rate * taken * price * (1 - price)).quantize(
            Decimal("0.000001"), rounding=ROUND_CEILING
        )
        net += taken * price - fee
        remaining -= taken
        if not remaining:
            break

    # Direct members' balances settle to centicents across the order.
    proceeds = net.quantize(Decimal("0.0001"), rounding=ROUND_FLOOR)
    marked = ZERO
    source = ""
    if remaining:
        settlement = market.get("yes_settlement_value_dollars") or market.get(
            "settlement_value_dollars"
        )
        source = "settlement" if settlement is not None else "last trade"
        yes_price = Decimal(
            settlement if settlement is not None else market["last_price_dollars"]
        )
        marked = remaining * (yes_price if side == "yes" else 1 - yes_price)
    return Holding(
        market["ticker"], market["title"], quantity, proceeds, remaining, marked, source
    )


def _cash_pnl(position: Row) -> Decimal:
    return (
        Decimal(position["realized_pnl_dollars"])
        - Decimal(position["fees_paid_dollars"])
        - Decimal(position["market_exposure_dollars"])
    )


class StatementClient(KalshiClient):
    def _funding(self) -> Decimal:
        total = ZERO
        for kind, sign in (("deposits", 1), ("withdrawals", -1)):
            for row in self._paginate(f"/portfolio/{kind}", kind, {}):
                if row["status"] == "applied":
                    total += sign * Decimal(row["amount_cents"]) / 100
        for row in self._paginate("/portfolio/subaccounts/transfers", "transfers", {}):
            direction = (row["to_subaccount"] == 0) - (row["from_subaccount"] == 0)
            total += direction * Decimal(row["amount_cents"]) / 100
        for row in self._paginate(
            "/portfolio/intra_exchange_instance_transfers", "transfers", {}
        ):
            if row["status"] == "complete":
                direction = (row["destination"] == "event_contract") - (
                    row["source"] == "event_contract"
                )
                total += direction * Decimal(row["amount"])
        return total

    def _holdings(
        self, positions: list[Row], orders: list[Row], now: datetime
    ) -> list[Holding]:
        status = self._get("/exchange/status")
        tradable = {
            index["exchange_index"]: index["trading_active"]
            and index["exchange_active"]
            for index in status.get("exchange_index_statuses", [])
        }
        holdings = []
        events: dict[str, Row] = {}
        series: dict[str, Row] = {}
        for position in positions:
            quantity = Decimal(position["position_fp"])
            if not quantity:
                continue
            path = "/markets/" + position["ticker"]
            market = self._get(path)["market"]
            if Decimal(market["notional_value_dollars"]) != 1:
                raise ValueError("Unsupported Kalshi contract notional")
            bids = []
            rate = ZERO
            trading = tradable.get(
                position["exchange_index"],
                status["trading_active"] and status["exchange_active"],
            )
            if trading and market["status"] == "active":
                event_id = market["event_ticker"]
                if event_id not in events:
                    events[event_id] = self._get("/events/" + event_id)["event"]
                event = events[event_id]
                series_id = event["series_ticker"]
                if series_id not in series:
                    series[series_id] = self._get("/series/" + series_id)["series"]
                rate = taker_rate(market, event, series[series_id], now)
                book = self._get(path + "/orderbook", {"depth": 0})["orderbook_fp"]
                bids = book["yes_dollars" if quantity > 0 else "no_dollars"] or []
            holdings.append(liquidate(market, quantity, bids, rate, orders))
        return sorted(holdings, key=lambda h: h.ticker)

    def snapshot(self, now: datetime) -> Statement:
        account = {"subaccount": 0}
        funding = self._funding()
        credits = defaultdict(Decimal)
        for row in self._paginate("/portfolio/credit_history", "credits", {}):
            if row["status"] == "applied":
                credits[row["type"]] += Decimal(row["amount_dollars"])
        interest = credits.pop("interest", ZERO)
        incentives = credits.pop("incentive", ZERO)

        # Read live before archived to cover a handoff. Deduplicate by ticker.
        positions = self._paginate("/portfolio/positions", "market_positions", account)
        settled = self._paginate(
            "/portfolio/positions",
            "market_positions",
            {**account, "settlement_status": "settled"},
        )
        archived = self._paginate("/historical/positions", "market_positions", account)
        closed = {p["ticker"]: _cash_pnl(p) for p in settled + archived}
        resting = {**account, "status": "resting"}
        orders = self._paginate("/portfolio/orders", "orders", resting)
        holdings = self._holdings(positions, orders, now)
        cash = Decimal(self._get("/portfolio/balance", account)["balance_dollars"])
        # A fill during collection could otherwise count both cash and contracts.
        refreshed = self._paginate("/portfolio/positions", "market_positions", account)
        refreshed_orders = self._paginate("/portfolio/orders", "orders", resting)
        if {p["ticker"]: p for p in positions} != {
            p["ticker"]: p for p in refreshed
        } or {o["order_id"]: o for o in orders} != {
            o["order_id"]: o for o in refreshed_orders
        }:
            raise RuntimeError(
                "Kalshi holdings or orders changed during valuation, retrying"
            )
        market_pnl = {p["ticker"]: _cash_pnl(p) for p in positions}
        for holding in holdings:
            market_pnl[holding.ticker] += holding.value
        return Statement(
            cash=cash,
            funding=funding,
            interest=interest,
            incentives=incentives,
            other_credits=sum(credits.values(), ZERO),
            trading=sum(closed.values(), ZERO) + sum(market_pnl.values(), ZERO),
            holdings=holdings,
            orders=orders,
            market_pnl=market_pnl,
        )
