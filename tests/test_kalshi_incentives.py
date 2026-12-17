import asyncio
import csv
import io
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import Mock

import pytest
import requests
from sqlalchemy.orm import Session
from temporalio import workflow
from temporalio.worker.workflow_sandbox import SandboxedWorkflowRunner

from kalshi_markets import incentive_job as job
from kalshi_markets.config import Settings
from kalshi_markets.database import Base, IncentiveReport, get_engine
from kalshi_markets.incentive_report import messages, render_csv
from kalshi_markets.incentives import (
    Change,
    IncentiveClient,
    Inventory,
    Period,
    compare,
    next_report,
)
from kalshi_markets.workflows import KalshiIncentiveMonitorWorkflow

DAY = timedelta(days=1)
NOW = datetime(2026, 12, 17, 10, 30, tzinfo=UTC)
MARKET = {
    "ticker": "A",
    "event_ticker": "E",
    "status": "active",
    "title": "Will it rain?",
    "yes_sub_title": "Yes",
    "open_time": (NOW - DAY * 3).isoformat(),
    "close_time": (NOW + DAY * 4).isoformat(),
    "yes_bid_dollars": "0.2300",
    "yes_ask_dollars": "0.2510",
    "open_interest_fp": "81.00",
    "volume_24h_fp": "12.50",
}


@pytest.fixture
def settings(tmp_path, monkeypatch):
    config = Settings(
        temporal_address="localhost",
        temporal_namespace="default",
        temporal_task_queue="finance-tools",
        database_url=f"sqlite:///{tmp_path}/test.db",
        discord_webhook_url="other",
        kalshi_api_key_id="unused",
        kalshi_private_key_base64="unused",
        category_whitelist=("Economics",),
        http_timeout_seconds=10,
        discord_batch_delay_seconds=0,
        kalshi_requests_per_second=10,
        kalshi_event_resolution_timeout_seconds=0,
        minimum_market_duration_days=7,
        incentives_discord_webhook_url="private",
    )
    monkeypatch.setattr(Settings, "from_env", lambda: config)
    Base.metadata.create_all(get_engine(config.database_url))
    return config


def period(id="p", start=-2, end=2, dollars=100, **kwargs):
    return replace(
        Period(
            id=id,
            ticker="A",
            start_date=(NOW + start * DAY).isoformat(),
            end_date=(NOW + end * DAY).isoformat(),
            period_reward=dollars * 10000,
            target_size_fp="1000",
            discount_factor_bps=5000,
            max_reward_per_account=None,
            first_seen=(NOW - DAY).isoformat(),
            category="Economics",
            series_ticker="S",
            series_title="Test Series",
            event_ticker="E",
            event_title="Rain this year?",
            market=MARKET,
        ),
        **kwargs,
    )


def diff(old, new, now=NOW):
    return compare(old, now - DAY, Inventory(new, {"A": MARKET}), now)


def test_lifecycle_and_distinct_periods():
    p = period(start=0.5, end=4)
    assert diff([], [p])[0].labels == ("announced",)
    assert diff([p], [p])[0].labels == ()
    assert diff([p], [p], NOW + DAY)[0].labels == ("started",)
    assert diff([], [p], NOW + DAY)[0].labels == ("new",)
    assert diff([p], [p], NOW + 3 * DAY)[0].labels == ("ending",)
    assert diff([p], [], NOW + 4 * DAY)[0].labels == ("ended",)
    assert diff([p], [])[0].labels == ("withdrawn",)
    assert diff([p], [], NOW + 2 * DAY)[0].labels == ("early",)
    assert compare([p], NOW - DAY, Inventory([], {}), NOW) == []


@pytest.mark.parametrize(
    "dollars,label",
    [(200, "renewal"), (209, "renewal"), (210, "improved"), (190, "reduced")],
)
def test_continuity_and_normalization_at_announcement_and_start(dollars, label):
    first = period(start=-1.5, end=0.5, dollars=100)
    later = period("later", start=0.5, end=4.5, dollars=dollars)
    one, two = diff([first], [first, later])
    assert not one.labels  # No warning when coverage continues.
    assert two.labels == (label,)
    assert two.prior == first
    assert two.percent == Decimal(dollars - 200) / 2
    (start,) = diff([first, later], [later], NOW + DAY)
    assert start.labels == (label,)
    if label == "renewal":
        assert "No reportable changes" in messages([start], NOW + DAY, False)[0]
    assert diff([later], [later], NOW + 2 * DAY)[0].labels == ()


def test_overlap_and_gap():
    p = period(end=0.25)
    next_p = period("second", start=0.5, end=5)
    assert [c.labels for c in diff([p], [p, next_p])] == [("ending",), ("announced",)]
    assert [c.labels for c in diff([p, next_p], [next_p], NOW + DAY)] == [
        ("started",),
        ("ended",),
    ]
    overlap = period("overlap", start=0, end=4)
    assert diff([p], [p, overlap])[0].labels == ()
    assert len(diff([p, overlap], [overlap], NOW + DAY)) == 1


@pytest.mark.parametrize(
    "edits",
    [
        {"discount_factor_bps": 4000},
        {"target_size_fp": "900.00"},
        {"max_reward_per_account": 1000},
        {"end_date": (NOW + 3 * DAY).isoformat()},
    ],
)
def test_edited_terms(edits):
    p = period()
    assert "changed" in diff([p], [replace(p, **edits)])[0].labels
    assert diff([p], [period(dollars=101)])[0].labels == ("minor",)


def test_next_report_handles_dst_and_manual_run():
    before = datetime(2027, 3, 13, 10, 30, tzinfo=UTC)
    assert next_report(before) - before == timedelta(hours=23)
    assert next_report(before - timedelta(minutes=10)) == before


def test_csv_individual_terms_quotes_and_removed_market():
    p = period(
        max_reward_per_account=50000,
        market=dict(MARKET, title="=cmd", yes_ask_dollars=None),
    )
    rows = list(
        csv.DictReader(
            io.StringIO(
                render_csv(
                    [
                        Change(p, "active", ("improved",), period(dollars=80)),
                        *diff([p], []),
                    ],
                    NOW,
                )
            )
        )
    )
    row = rows[0]
    assert row["reward_pool_usd"] == "100"
    assert Decimal(row["reward_pool_per_day_usd"]) == 25
    assert Decimal(row["change_percent"]) == 25
    assert row["discount_factor"] == "0.5"
    assert row["max_reward_per_account_usd"] == "5"
    assert row["market_title"] == "'=cmd"
    assert row["spread_usd"] == ""
    assert row["event_url"] == "https://kalshi.com/markets/s/test-series/e"
    assert rows[1]["incentive_status"] == "early"
    assert rows[1]["spread_usd"] == "0.0210"
    assert rows[1]["hours_remaining"] == "0"
    assert rows[1]["volume_24h"] == "12.50"
    assert rows[1]["open_interest"] == "81.00"


def test_first_digest_groups_by_category_event_and_splits():
    rows = [period(), period("b", ticker="B", dollars=200)]
    rows.extend(
        period(
            str(i),
            ticker=str(i),
            event_ticker=f"X{i}",
            event_title=f"Event {i}?",
            category="Politics",
        )
        for i in range(100)
    )
    result = messages(compare([], None, Inventory(rows, {}), NOW), NOW, True)
    assert len(result) > 2 and "102 active" in result[0]
    assert all(len(m.encode("utf-16-le")) // 2 <= 2000 for m in result)
    assert "2 markets" in result[1] and "$25.00–$50.00/day" in result[1]
    assert "Politics" in result[-1]
    assert "".join(result).count("Rain this year?") == 1
    assert "".join(result).count("Event ") == 100


def fake_client(settings, pages):
    client = object.__new__(IncentiveClient)
    client.settings = settings
    client._get = Mock(side_effect=pages)
    return client


def program(ticker, **overrides):
    return dict(
        {
            "id": ticker,
            "market_ticker": ticker,
            "series_ticker": "S",
            "incentive_type": "liquidity",
            "period_reward": 10000,
            "start_date": (NOW - DAY).isoformat(),
            "end_date": (NOW + DAY).isoformat(),
        },
        **overrides,
    )


def test_live_shape_pagination_status_category_duration_and_dedup(settings):
    client = fake_client(
        settings,
        [
            {"incentive_programs": [program("A")], "next_cursor": "next"},
            {
                "incentive_programs": [
                    program("B"),
                    program("C"),
                    program("D"),
                    program("E"),
                ]
            },
            {
                "incentive_programs": [
                    program("A"),
                    program("F", series_ticker="X"),
                    program("G", incentive_type="volume"),
                    program("H", start_date=(NOW + DAY * 2).isoformat()),
                ]
            },
            {
                "series": [
                    {"ticker": "S", "category": "Economics"},
                    {"ticker": "X", "category": "Sports"},
                ]
            },
            {
                "markets": [
                    MARKET,
                    dict(MARKET, ticker="B", status="inactive"),
                    dict(MARKET, ticker="C", status="finalized"),
                    dict(MARKET, ticker="D", status="closed"),
                    dict(MARKET, ticker="E", open_time=NOW.isoformat()),
                ]
            },
            {"events": [{"event_ticker": "E", "series_ticker": "S", "title": "Title"}]},
        ],
    )
    snap = client.snapshot(NOW, [period("A")])
    (a,) = snap.periods
    assert a.ticker == "A" and a.event_title == "Title"
    assert a.first_seen == (NOW - DAY).isoformat()
    assert list(snap.markets) == ["A"]
    calls = client._get.call_args_list
    assert calls[1].args[1]["cursor"] == "next"
    assert calls[2].args[1]["status"] == "active"
    assert calls[4].args[1]["tickers"] == "A,B,C,D,E"


def test_incomplete_snapshot_fails(settings):
    page = {"incentive_programs": [], "next_cursor": "same"}
    with pytest.raises(RuntimeError, match="repeated"):
        fake_client(settings, [page, page]).snapshot(NOW, [])
    with pytest.raises(RuntimeError, match="omitted"):
        fake_client(settings, [{}]).snapshot(NOW, [])
    with pytest.raises(RuntimeError, match="market metadata"):
        fake_client(
            settings,
            [
                {"incentive_programs": [program("A")]},
                {"incentive_programs": []},
                {"series": [{"ticker": "S", "category": "Economics"}]},
                {"markets": []},
            ],
        ).snapshot(NOW, [])


def test_recheck_unexpected_drop_and_allow_natural_expiry(monkeypatch):
    monkeypatch.setattr(job.time, "sleep", Mock())
    client = Mock()
    previous = [period(), period("q", ticker="B")]
    full = Inventory(previous, {})
    empty = Inventory([], {})
    client.snapshot.side_effect = [
        empty,
        full,
        empty,
        Inventory(previous[:1], {}),
        empty,
    ]
    assert job._snapshot(client, NOW, previous) == full
    with pytest.raises(RuntimeError, match="Inconsistent"):
        job._snapshot(client, NOW, previous)
    assert job._snapshot(client, NOW + 3 * DAY, previous) == empty
    assert client.snapshot.call_count == 5


def test_webhook_blank_skips_baseline(settings, monkeypatch):
    monkeypatch.setattr(
        Settings,
        "from_env",
        lambda: replace(settings, incentives_discord_webhook_url=""),
    )
    poll = Mock()
    monkeypatch.setattr(job, "IncentiveClient", poll)
    job.report_incentives("disabled")
    job.notify_incentive_failure("disabled")
    poll.assert_not_called()
    with Session(get_engine(settings.database_url)) as db:
        assert db.get(IncentiveReport, "disabled") is None


def test_discord_retry_and_failure_redaction(settings, monkeypatch):
    post = Mock(
        side_effect=[
            Mock(status_code=429, headers={"Retry-After": "0"}),
            Mock(status_code=200),
            requests.RequestException("https://secret"),
        ]
    )
    monkeypatch.setattr(requests, "post", post)
    job._send(settings, "csv", attachment=("daily.csv", b"content", "text/csv"))
    assert post.call_count == 2 and post.call_args.args[0] == "private"
    kwargs = post.call_args.kwargs
    assert kwargs["files"]["files[0]"][1] == b"content"
    assert json.loads(kwargs["data"]["payload_json"])["allowed_mentions"] == {
        "parse": []
    }
    with pytest.raises(RuntimeError, match="delivery failed") as e:
        job.notify_incentive_failure("test")
    assert "secret" not in str(e.value)


def test_partial_delivery_recovery_and_failed_poll(settings, monkeypatch):
    client = Mock()
    client.snapshot.side_effect = [
        Inventory([period()], {"A": MARKET}),
        RuntimeError("poll failed"),
        Inventory([period()], {"A": MARKET}),
    ]
    monkeypatch.setattr(job, "IncentiveClient", lambda s: client)
    send = Mock(side_effect=[None, requests.RequestException(), None, None])
    monkeypatch.setattr(job, "send_discord_message", send)
    with pytest.raises(RuntimeError, match="delivery"):
        job.report_incentives("one")
    assert send.call_args_list[0].kwargs["attachment"][0].endswith(".csv")
    assert not send.call_args_list[0].kwargs["silent"]
    with pytest.raises(RuntimeError, match="poll failed"):
        job.report_incentives("two")
    assert send.call_args_list[1] == send.call_args_list[2]
    assert send.call_args.kwargs == {"silent": True, "attachment": None}
    with Session(get_engine(settings.database_url)) as db:
        assert db.get(IncentiveReport, "one").next_batch == 2
        assert db.get(IncentiveReport, "two") is None
    job.report_incentives("two")
    job.report_incentives("two")
    assert "No reportable changes" in send.call_args.args[0]
    assert send.call_count == 4 and client.snapshot.call_count == 3


def test_incentive_workflow_sandbox():
    async def validate():
        SandboxedWorkflowRunner().prepare_workflow(
            workflow._Definition.must_from_class(KalshiIncentiveMonitorWorkflow)
        )

    asyncio.run(validate())


def test_warning_once_per_deadline_and_again_if_renewal_withdrawn():
    p = period(end=0.5)
    next_p = period("next", start=0.5, end=4)
    inventory = Inventory([p], {"A": MARKET})
    assert compare([p], NOW, inventory, NOW + timedelta(hours=1))[0].labels == ()
    rows = compare([p, next_p], NOW, inventory, NOW + timedelta(hours=1))
    assert [r.labels for r in rows] == [("ending",), ("withdrawn",)]
    delayed = replace(p, end_date=(NOW + timedelta(hours=23)).isoformat())
    assert "ending" in diff([p], [delayed])[0].labels


def test_seven_day_pool_change_at_exact_threshold():
    old = period(start=-2, end=5)
    new = replace(old, period_reward=1_050_000)
    changes = diff([old], [new])
    assert changes[0].labels == ("improved",)
    assert "+5.00%" in messages(changes, NOW, False)[1]
