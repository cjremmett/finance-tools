from __future__ import annotations

import time
from dataclasses import replace
from datetime import UTC, datetime

import requests
from sqlalchemy import select
from sqlalchemy.orm import Session
from temporalio import activity

from kalshi_markets.config import Settings
from kalshi_markets.database import AccountStatement, get_engine
from kalshi_markets.discord import send_discord_message
from kalshi_markets.statement import StatementClient
from kalshi_markets.statement_discord import statement_messages


def _send_private(message: str, settings: Settings) -> None:
    url = settings.statement_discord_webhook_url
    if not url:
        return
    try:
        send_discord_message(message, replace(settings, discord_webhook_url=url))
    except requests.RequestException:
        # HTTP exceptions can contain the full webhook URL in Temporal history.
        raise RuntimeError("Kalshi statement Discord delivery failed") from None


@activity.defn(name="record_kalshi_statement")
def record_kalshi_statement(run_id: str) -> None:
    """Checkpoint each delivery without putting account data in workflow history."""
    settings = Settings.from_env()
    engine = get_engine(settings.database_url)
    with Session(engine, expire_on_commit=False) as session:
        saved = session.get(AccountStatement, run_id)
        session.commit()  # Release the connection before the API calls.
        if saved is None:
            now = datetime.now(UTC)
            snapshot = StatementClient(settings).snapshot(now)
            prior = session.scalar(
                select(AccountStatement)
                .where(AccountStatement.observed_at < now)
                .order_by(AccountStatement.observed_at.desc())
                .limit(1)
            )
            messages = []
            if settings.statement_discord_webhook_url:
                previous_at = prior.observed_at if prior else None
                if previous_at and previous_at.tzinfo is None:
                    previous_at = previous_at.replace(tzinfo=UTC)
                messages = statement_messages(
                    snapshot, now, previous_at, prior.market_pnl if prior else {}
                )
            saved = AccountStatement(
                run_id=run_id,
                observed_at=now,
                market_pnl={k: str(v) for k, v in snapshot.market_pnl.items()},
                pending_messages=messages,
            )
            session.add(saved)
            session.commit()

        while saved.pending_messages and settings.statement_discord_webhook_url:
            _send_private(saved.pending_messages[0], settings)
            saved.pending_messages = saved.pending_messages[1:]
            session.commit()
            if saved.pending_messages:
                time.sleep(settings.discord_batch_delay_seconds)


@activity.defn(name="notify_kalshi_statement_failure")
def notify_kalshi_statement_failure(run_id: str) -> None:
    _send_private(
        f"⚠️ **Kalshi account statement failed after retries**\nRun `{run_id}`",
        Settings.from_env(),
    )
