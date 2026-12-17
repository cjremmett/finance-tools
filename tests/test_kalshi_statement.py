import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal as D
from unittest.mock import Mock

import pytest
import requests
from sqlalchemy.orm import Session
from temporalio import workflow
from temporalio.worker.workflow_sandbox import SandboxedWorkflowRunner

from kalshi_markets import statement_job as job
from kalshi_markets.config import Settings
from kalshi_markets.database import AccountStatement, Base, get_engine
from kalshi_markets.statement import StatementClient, liquidate, taker_rate
from kalshi_markets.statement_discord import statement_messages
from kalshi_markets.workflows import KalshiAccountStatementWorkflow

NOW = datetime(2026, 12, 15, 10, tzinfo=UTC)
MARKET = {
    "ticker": "ABC",
    "event_ticker": "E",
    "title": "Will it snow?",
    "status": "active",
    "last_price_dollars": "0.65",
    "notional_value_dollars": "1.00",
}
ORDER = {
    "ticker": "ABC",
    "order_id": "id",
    "action": "buy",
    "side": "yes",
    "outcome_side": "yes",
    "initial_count_fp": "2.00",
    "fill_count_fp": "0.50",
    "remaining_count_fp": "1.50",
    "yes_price_dollars": "0.5000",
    "no_price_dollars": "0.5000",
}


def test_walks_depth_and_removes_own_bids_before_fees():
    h = liquidate(MARKET, D("4.5"), [["0.40", "10"], ["0.50", "4"]], D(".07"), [ORDER])
    # 2.5 at 50c and 2 at 40c less $0.04375 + $0.03360, rounded down.
    assert h.proceeds == D("1.9726")
    assert h.remainder == h.marked == 0


def test_no_partial_liquidity_and_settlement_marks():
    h = liquidate(MARKET, D(-5), [["0.32", "3"]], D(".07"), [ORDER])
    assert h.proceeds == D("0.9143")
    assert h.remainder == 2 and h.marked == D(".70")
    assert h.mark_source == "last trade"
    settled = liquidate(
        dict(MARKET, settlement_value_dollars="0.0000"), D(-5), [], D(0), []
    )
    assert settled.marked == 5 and settled.proceeds == 0
    assert settled.mark_source == "settlement"


def test_fee_overrides_and_waivers():
    series = {"fee_type": "quadratic_with_maker_fees", "fee_multiplier": 0.5}
    assert taker_rate(MARKET, {}, series, NOW) == D(".035")
    assert taker_rate(MARKET, {"fee_multiplier_override": 0}, series, NOW) == 0
    waived = dict(MARKET, fee_waiver_expiration_time="2026-12-16T00:00:00Z")
    assert taker_rate(waived, {}, series, NOW) == 0
    assert taker_rate(waived, {}, series, NOW + timedelta(days=1)) == D(".035")
    with pytest.raises(ValueError, match="fee model"):
        taker_rate(MARKET, {"fee_type_override": "flat"}, series, NOW)


def position(ticker, qty, realized, basis, fees):
    return {
        "ticker": ticker,
        "position_fp": qty,
        "exchange_index": 0,
        "realized_pnl_dollars": realized,
        "market_exposure_dollars": basis,
        "fees_paid_dollars": fees,
    }


class FakeAccount(StatementClient):
    def __init__(self):
        self.positions = [
            position("ABC", "4", "1.50", "2.00", "0.05"),
            position("FLAT", "0", "1", "0", "0.02"),
            position("NEW", "-3", "0", "1.50", "0.01"),
        ]
        self.settled = position("SETTLED", "0", "2", "0", "0.50")
        self.changes = False
        self.reads = 0

    def _get(self, path, params=None):
        if path == "/portfolio/positions":
            if params.get("settlement_status") == "settled":
                return {"market_positions": [self.settled]}
            self.reads += 1
            return {
                "market_positions": []
                if self.changes and self.reads > 1
                else self.positions
            }
        if path == "/portfolio/credit_history":
            if not params.get("cursor"):
                return {
                    "credits": [
                        {
                            "status": "applied",
                            "type": "interest",
                            "amount_dollars": "3.00",
                        }
                    ],
                    "cursor": "next",
                }
            return {
                "credits": [
                    {
                        "status": "applied",
                        "type": "incentive",
                        "amount_dollars": "0.50",
                    },
                    {"status": "pending", "type": "interest", "amount_dollars": "50"},
                ]
            }
        if path == "/portfolio/orders":
            assert params == {"status": "resting", "subaccount": 0}
            return {"orders": [ORDER]}
        if path == "/markets/ABC/orderbook":
            assert params == {"depth": 0}
            return {"orderbook_fp": {"yes_dollars": [["0.60", "4"]], "no_dollars": []}}
        return {
            "/portfolio/deposits": {
                "deposits": [
                    {"status": "applied", "amount_cents": 10000},
                    {"status": "failed", "amount_cents": 9999},
                ]
            },
            "/portfolio/withdrawals": {
                "withdrawals": [{"status": "applied", "amount_cents": 1000}]
            },
            "/portfolio/subaccounts/transfers": {
                "transfers": [
                    {"from_subaccount": 0, "to_subaccount": 1, "amount_cents": 100}
                ]
            },
            "/portfolio/intra_exchange_instance_transfers": {
                "transfers": [
                    {
                        "source": "margined",
                        "destination": "event_contract",
                        "amount": "2",
                        "status": "complete",
                    }
                ]
            },
            "/historical/positions": {
                "market_positions": [self.settled, position("OLD", "0", "-1", "0", "0")]
            },
            "/portfolio/balance": {
                "balance_dollars": "93.92",
                "portfolio_value_dollars": "10000000",
            },
            "/exchange/status": {"exchange_active": True, "trading_active": True},
            "/markets/ABC": {"market": MARKET},
            "/markets/NEW": {"market": dict(MARKET, ticker="NEW", status="closed")},
            "/events/E": {"event": {"series_ticker": "S"}},
            "/series/S": {"series": {"fee_type": "quadratic", "fee_multiplier": 1}},
        }[path]


def test_account_reconciliation_and_open_positions_only():
    s = FakeAccount().snapshot(NOW)
    assert s.funding == 91
    assert s.interest == 3 and s.incentives == D(".50")
    assert s.market_pnl == {"ABC": D("1.7828"), "NEW": D("-.46"), "FLAT": D(".98")}
    assert s.trading == D("2.8028")
    assert s.equity == D("97.3028")
    assert s.net == D("6.3028") and s.unexplained == 0
    previous = NOW - timedelta(days=3)
    (message,) = statement_messages(
        s, NOW, previous, {"ABC": "1.00", "FLAT": "-5", "OLD": "5"}
    )
    assert "Open positions  +$0.32" in message
    assert f"since <t:{int(previous.timestamp())}:f>" in message
    assert "Δ +$0.78" in message and "Δ -$0.46" in message
    assert "FLAT" not in message and "OLD" not in message
    assert "0.50/2.00 filled (25.0%) · 1.50 left" in message
    assert "3 unsellable marked at $1.05 (last trade)" in message
    (first,) = statement_messages(s, NOW, None, {})
    assert "unavailable" in first and "Δ" not in first


def test_retries_if_filled_during_collection():
    client = FakeAccount()
    client.changes = True
    with pytest.raises(RuntimeError, match="changed"):
        client.snapshot(NOW)


def test_silent_baseline_and_private_retry(monkeypatch, tmp_path):
    url = f"sqlite:///{tmp_path / 'statement.db'}"
    engine = get_engine(url)
    Base.metadata.create_all(engine)
    for name, value in {
        "DATABASE_URL": url,
        "KALSHI_DISCORD_WEBHOOK_URL": "https://example.org/screener",
        "KALSHI_API_KEY_ID": "id",
        "KALSHI_PRIVATE_KEY_BASE64": "unused",
        "KALSHI_CATEGORY_WHITELIST": "Sports",
        "KALSHI_DISCORD_BATCH_DELAY_SECONDS": "0",
        "KALSHI_STATEMENT_DISCORD_WEBHOOK_URL": "",
    }.items():
        monkeypatch.setenv(name, value)
    snapshot = FakeAccount().snapshot(NOW)
    client = Mock()
    client.return_value.snapshot.return_value = snapshot
    monkeypatch.setattr(job, "StatementClient", client)
    send = Mock()
    monkeypatch.setattr(job, "send_discord_message", send)
    job.record_kalshi_statement("silent")
    job.notify_kalshi_statement_failure("silent")
    send.assert_not_called()
    with Session(engine) as session:
        saved = session.get(AccountStatement, "silent")
        assert saved.pending_messages == [] and D(saved.market_pnl["FLAT"]) == D(".98")
    monkeypatch.setenv(
        "KALSHI_STATEMENT_DISCORD_WEBHOOK_URL", "https://example.org/private"
    )
    client.return_value.snapshot.return_value = replace(snapshot, orders=[ORDER] * 65)
    send.side_effect = [None, requests.HTTPError("private-url")]
    with pytest.raises(RuntimeError, match="delivery failed"):
        job.record_kalshi_statement("today")
    first = send.call_args_list[0].args[0]
    assert "since <t:" in first and "Δ $0.00" in first
    send.side_effect = None
    job.record_kalshi_statement("today")
    job.record_kalshi_statement("today")
    assert send.call_args_list[1] == send.call_args_list[2]
    assert client.call_count == 2
    assert [call.args[0] for call in send.call_args_list].count(first) == 1
    for call in send.call_args_list:
        assert len(call.args[0]) <= 2000
        assert call.args[1].discord_webhook_url == "https://example.org/private"
    assert Settings.from_env().discord_webhook_url == "https://example.org/screener"
    with Session(engine) as session:
        assert not session.get(AccountStatement, "today").pending_messages


def test_statement_sandbox():
    async def validate():
        SandboxedWorkflowRunner().prepare_workflow(
            workflow._Definition.must_from_class(KalshiAccountStatementWorkflow)
        )

    asyncio.run(validate())
