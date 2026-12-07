from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from temporalio import workflow
from temporalio.worker.workflow_sandbox import SandboxedWorkflowRunner

from crypto_carry.carry import ALERT_THRESHOLD, carry_row
from crypto_carry.coinbase import (
    BookLevel,
    Contract,
    OrderBook,
    parse_contracts,
    parse_order_book,
    require_spot,
)
from crypto_carry.common import ScrapeError
from crypto_carry.discord import build_alert, build_weekly_report
from crypto_carry.models import CarrySnapshot, WeeklyRange
from crypto_carry.workflows import CryptoCarryWeeklyWorkflow, CryptoCarryWorkflow

NOW = datetime(2026, 12, 5, 20, tzinfo=timezone.utc)
CONTRACT = Contract("BIT-24DEC26-CDE", NOW + timedelta(days=10), Decimal("0.01"), False)


def book(bid: str, ask: str, *, age_seconds: int = 0, size: str = "1") -> OrderBook:
    return OrderBook(
        NOW - timedelta(seconds=age_seconds),
        (BookLevel(Decimal(bid), Decimal(size)),),
        (BookLevel(Decimal(ask), Decimal(size)),),
    )


@pytest.mark.parametrize(
    ("bid", "ask", "direction", "expected"),
    [
        ("10100", "10110", "forward", Decimal("100") / 10000 * 3650),
        ("9890", "9900", "reverse", Decimal("90") / 9990 * 3650),
        ("9995", "10005", "forward", Decimal("-5") / 10000 * 3650),
    ],
)
def test_carry_chooses_higher_signed_yield(bid, ask, direction, expected) -> None:
    row = carry_row(CONTRACT, book(bid, ask), book("9990", "10000"), NOW)
    assert row is not None
    assert row.direction == direction
    assert Decimal(row.yield_percent) == expected


def test_carry_uses_enough_spot_depth_for_one_contract() -> None:
    spot = OrderBook(
        NOW,
        (BookLevel(Decimal("9990"), Decimal("0.02")),),
        (BookLevel(Decimal("10000"), Decimal("0.005")),
         BookLevel(Decimal("10020"), Decimal("0.005"))),
    )
    futures = book("10110", "10120")
    row = carry_row(CONTRACT, futures, spot, NOW)
    assert row is not None
    assert Decimal(row.yield_percent) == Decimal("100") / 10010 * 3650
    assert carry_row(CONTRACT, futures, book("9990", "10000", size="0.005"), NOW) is None


def test_carry_skips_stale_and_near_expiry_quotes() -> None:
    spot = book("9990", "10000")
    assert carry_row(CONTRACT, book("10100", "10110", age_seconds=61), spot, NOW) is None
    expiry = Contract("BIT-24DEC26-CDE", NOW + timedelta(days=7), Decimal("0.01"), False)
    assert carry_row(expiry, book("10100", "10110"), spot, NOW) is not None
    assert carry_row(
        expiry, book("10100", "10110"), spot, NOW + timedelta(seconds=1)
    ) is None
    with pytest.raises(ScrapeError, match="no fresh"):
        require_spot(book("9990", "10000", age_seconds=61), NOW)


def test_contract_discovery_keeps_only_dated_coinbase_bit() -> None:
    bit = {
        "product_id": CONTRACT.product_id,
        "view_only": True,
        "future_product_details": {
            "contract_code": "BIT",
            "contract_expiry_type": "EXPIRING",
            "contract_expiry": "2026-12-24T16:00:00Z",
            "contract_size": "0.01",
            "venue": "cde",
        },
    }
    filtered = parse_contracts(
        {
            "products": [
                bit,
                dict(bit, trading_disabled=True),
                dict(bit, fcm_trading_session_details={"is_session_open": False}),
                dict(bit, future_product_details=dict(bit["future_product_details"], contract_code="ET")),
                dict(bit, future_product_details=dict(bit["future_product_details"], contract_expiry_type="PERPETUAL")),
                {"product_id": "BTC-USD"},
            ]
        }
    )
    assert filtered == [
        Contract(
            CONTRACT.product_id, datetime(2026, 12, 24, 16, tzinfo=timezone.utc),
            Decimal("0.01"), True,
        )
    ]


def test_order_book_requires_two_uncrossed_sides() -> None:
    data = {
        "product_id": "BTC-USD",
        "time": NOW.isoformat(),
        "bids": [{"price": "99", "size": "2"}, {"price": "100", "size": "1"}],
        "asks": [{"price": "102", "size": "1"}],
    }
    parsed = parse_order_book({"pricebook": data}, "BTC-USD")
    assert parsed is not None and parsed.midpoint == 101
    assert parse_order_book({"pricebook": dict(data, asks=[])}, "BTC-USD") is None
    assert parse_order_book(
        {"pricebook": dict(data, asks=[{"price": "98", "size": "1"}])}, "BTC-USD"
    ) is None


def test_alert_and_weekly_message_show_bitcoin_and_yields() -> None:
    row = carry_row(CONTRACT, book("9890", "9900"), book("9990", "10000"), NOW)
    assert row is not None
    alert = build_alert(CarrySnapshot(NOW.isoformat(), "9995", [row]))
    assert "BTC $9,995.00" in alert
    assert f"above {ALERT_THRESHOLD}%" in alert
    assert "short spot / buy futures" in alert
    assert CONTRACT.product_id in alert
    report = build_weekly_report(Decimal("40000"), WeeklyRange("-0.35", "10.50", 20))
    assert all(value in report for value in ("$40,000.00", "-0.35%", "10.50%", "20"))
    assert "No carry yields" in build_weekly_report(Decimal("40000"), WeeklyRange(None, None, 0))


def test_workflows_pass_temporal_sandbox_validation() -> None:
    async def validate() -> None:
        for cls in (CryptoCarryWorkflow, CryptoCarryWeeklyWorkflow):
            SandboxedWorkflowRunner().prepare_workflow(workflow._Definition.must_from_class(cls))

    asyncio.run(validate())
