"""Persist inventory and checkpoint Discord batches outside Temporal history."""

import io
import logging
import time
import zipfile
from dataclasses import asdict, replace
from datetime import UTC, datetime

import requests
from sqlalchemy import select, text
from sqlalchemy.orm import Session
from temporalio import activity

from kalshi_markets.config import Settings
from kalshi_markets.database import IncentiveReport, get_engine
from kalshi_markets.discord import send_discord_message
from kalshi_markets.incentive_report import messages, render_csv
from kalshi_markets.incentives import ET, IncentiveClient, Inventory, Period, compare

LOGGER = logging.getLogger(__name__)


def _snapshot(
    client: IncentiveClient, now: datetime, previous: list[Period]
) -> Inventory:
    result = client.snapshot(now, previous)
    expected = {p.id for p in previous if p.end > now}
    missing = expected - {p.id for p in result.periods}
    # Confirm large unexpected drops independently. Natural expirations are
    # deliberately excluded, even if the whole program expires at once.
    if missing and len(missing) >= len(expected) * 0.2:
        LOGGER.warning(
            "Rechecking %d missing unexpired Kalshi incentives", len(missing)
        )
        time.sleep(5)
        result = client.snapshot(now, previous)
        still_missing = expected - {p.id for p in result.periods}
        if still_missing and still_missing != missing:
            raise RuntimeError("Inconsistent Kalshi incentive inventories")
    return result


def _stage(
    session: Session, run_id: str, latest: IncentiveReport | None, settings: Settings
):
    now = datetime.now(UTC)
    previous = [Period(**p) for p in latest.periods] if latest else []
    observed = latest.observed_at if latest else None
    if observed and observed.tzinfo is None:
        observed = observed.replace(tzinfo=UTC)
    inventory = _snapshot(IncentiveClient(settings), now, previous)
    changes = compare(previous, observed, inventory, now)
    session.add(
        IncentiveReport(
            run_id=run_id,
            observed_at=now,
            periods=[asdict(p) for p in inventory.periods],
            messages=messages(changes, now, latest is None),
            csv_content=render_csv(changes, now),
        )
    )


def _attachment(report: IncentiveReport) -> tuple[str, bytes, str]:
    when = report.observed_at
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    name = f"kalshi-incentives-{when.astimezone(ET):%Y-%m-%d}"
    data = report.csv_content.encode("utf-8-sig")
    if len(data) < 9_000_000:
        return name + ".csv", data, "text/csv"
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(name + ".csv", data)
    return name + ".zip", stream.getvalue(), "application/zip"


def _send(settings: Settings, message: str, **kwargs) -> None:
    target = replace(
        settings, discord_webhook_url=settings.incentives_discord_webhook_url
    )
    try:
        send_discord_message(message, target, **kwargs)
    except requests.RequestException:
        raise RuntimeError("Kalshi incentive Discord delivery failed") from None


@activity.defn(name="report_kalshi_incentives")
def report_incentives(run_id: str) -> None:
    settings = Settings.from_env()
    if not settings.incentives_discord_webhook_url:
        return
    engine = get_engine(settings.database_url)
    while True:
        # Serialize manual and scheduled runs. Only the latest snapshot can
        # be pending. Each successful send commits before the next attempt.
        with Session(engine) as session, session.begin():
            if engine.dialect.name == "postgresql":
                session.execute(
                    text("SELECT pg_advisory_xact_lock(hashtext('kalshi_incentives'))")
                )
            latest = session.scalar(
                select(IncentiveReport)
                .order_by(IncentiveReport.observed_at.desc())
                .limit(1)
            )
            if latest and latest.next_batch < len(latest.messages):
                index = latest.next_batch
                _send(
                    settings,
                    latest.messages[index],
                    silent=index > 0,
                    attachment=_attachment(latest) if index == 0 else None,
                )
                latest.next_batch += 1
                if (
                    latest.next_batch == len(latest.messages)
                    and latest.run_id == run_id
                ):
                    return
            elif session.get(IncentiveReport, run_id):
                return
            else:
                _stage(session, run_id, latest, settings)
                continue
        time.sleep(settings.discord_batch_delay_seconds)


@activity.defn(name="notify_kalshi_incentive_failure")
def notify_incentive_failure(run_id: str) -> None:
    settings = Settings.from_env()
    if settings.incentives_discord_webhook_url:
        _send(
            settings,
            f"⚠️ **Kalshi incentive monitor failed after retries**\nRun `{run_id}`",
        )
