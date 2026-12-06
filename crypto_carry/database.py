from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal
from functools import lru_cache
from zoneinfo import ZoneInfo

from sqlalchemy import DateTime, MetaData, Numeric, String, Text, create_engine, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Engine
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column

from crypto_carry.carry import ALERT_THRESHOLD
from crypto_carry.common import parse_timestamp
from crypto_carry.config import Settings
from crypto_carry.discord import build_alert, send_discord_message
from crypto_carry.models import RecordRequest, WeeklyRange

DB_SCHEMA = "crypto_carry"
STATE_ID = 1


class Base(DeclarativeBase):
    metadata = MetaData(schema=DB_SCHEMA)


class CarryYield(Base):
    __tablename__ = "carry_yield"

    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True)
    product_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    spot_price: Mapped[Decimal] = mapped_column(Numeric)
    yield_percent: Mapped[Decimal] = mapped_column(Numeric)
    direction: Mapped[str] = mapped_column(String(8))


class AlertState(Base):
    __tablename__ = "alert_state"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=False)
    armed: Mapped[bool]
    last_observed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    pending_run_id: Mapped[str | None] = mapped_column(String(255))
    pending_message: Mapped[str | None] = mapped_column(Text)


@lru_cache
def _engine(database_url: str) -> Engine:
    return create_engine(database_url, pool_pre_ping=True)


def _lock_alert_state(session: Session) -> AlertState:
    return session.scalars(
        select(AlertState).where(AlertState.id == STATE_ID).with_for_update()
    ).one()


def record_snapshot(request: RecordRequest, database_url: str) -> str | None:
    snapshot = request.snapshot
    if not snapshot.rows:
        return None
    observed_at = parse_timestamp(snapshot.observed_at)
    observations = [
        {
            "observed_at": observed_at,
            "product_id": row.product_id,
            "expires_at": parse_timestamp(row.expires_at),
            "spot_price": Decimal(snapshot.spot_price),
            "yield_percent": Decimal(row.yield_percent),
            "direction": row.direction,
        }
        for row in snapshot.rows
    ]
    highest = max(row["yield_percent"] for row in observations)

    with Session(_engine(database_url)) as session, session.begin():
        session.execute(insert(CarryYield).values(observations).on_conflict_do_nothing())
        state = _lock_alert_state(session)
        if state.last_observed_at is not None and observed_at < state.last_observed_at:
            return None
        if state.last_observed_at != observed_at:
            state.last_observed_at = observed_at
            if highest < ALERT_THRESHOLD:
                state.armed = True
                state.pending_run_id = None
                state.pending_message = None
            elif highest > ALERT_THRESHOLD and state.armed:
                state.armed = False
                state.pending_run_id = request.run_id
                state.pending_message = build_alert(snapshot)
        if highest > ALERT_THRESHOLD:
            return state.pending_run_id
        return None


def send_pending_alert(run_id: str, settings: Settings) -> bool:
    with Session(_engine(settings.database_url)) as session, session.begin():
        state = _lock_alert_state(session)
        if state.pending_run_id != run_id or state.pending_message is None:
            return False
        send_discord_message(state.pending_message, settings)
        state.pending_run_id = None
        state.pending_message = None
        return True


def weekly_range(through: datetime, database_url: str) -> WeeklyRange:
    # Keep the same Eastern wall-clock boundary across daylight saving changes.
    since = through.astimezone(ZoneInfo("America/New_York")) - timedelta(days=7)
    statement = select(
        func.min(CarryYield.yield_percent),
        func.max(CarryYield.yield_percent),
        func.count(),
    ).where(CarryYield.observed_at >= since, CarryYield.observed_at < through)
    with Session(_engine(database_url)) as session:
        minimum, maximum, count = session.execute(statement).one()
    return WeeklyRange(
        str(minimum) if minimum is not None else None,
        str(maximum) if maximum is not None else None,
        count,
    )
