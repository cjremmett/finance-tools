from __future__ import annotations

from datetime import datetime, timezone

from temporalio import activity

from crypto_carry.coinbase import SPOT_PRODUCT, fetch_order_book, require_spot
from crypto_carry.common import parse_timestamp
from crypto_carry.config import Settings
from crypto_carry.database import record_snapshot, send_pending_alert, weekly_range
from crypto_carry.discord import build_weekly_report, send_discord_message
from crypto_carry.models import CarrySnapshot, RecordRequest
from crypto_carry.snapshot import fetch_carry_snapshot


@activity.defn(name="sample_bitcoin_carry")
def sample_bitcoin_carry_activity() -> CarrySnapshot:
    settings = Settings.from_env()
    return fetch_carry_snapshot(settings.http_timeout_seconds)


@activity.defn(name="record_bitcoin_carry")
def record_bitcoin_carry_activity(request: RecordRequest) -> str | None:
    return record_snapshot(request, Settings.from_env().database_url)


@activity.defn(name="send_bitcoin_carry_alert")
def send_bitcoin_carry_alert_activity(run_id: str) -> bool:
    return send_pending_alert(run_id, Settings.from_env())


@activity.defn(name="prepare_bitcoin_carry_weekly")
def prepare_bitcoin_carry_weekly_activity(through: str) -> str:
    settings = Settings.from_env()
    book = fetch_order_book(SPOT_PRODUCT, settings.http_timeout_seconds)
    spot = require_spot(book, datetime.now(timezone.utc))
    summary = weekly_range(parse_timestamp(through), settings.database_url)
    return build_weekly_report(spot.midpoint, summary)


@activity.defn(name="send_crypto_carry_discord_message")
def send_crypto_carry_discord_message_activity(content: str) -> None:
    send_discord_message(content, Settings.from_env())
