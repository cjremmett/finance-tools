from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class CarryRow:
    product_id: str
    expires_at: str
    yield_percent: str
    direction: str
    view_only: bool = False


@dataclass(frozen=True)
class CarrySnapshot:
    observed_at: str
    spot_price: str
    rows: list[CarryRow]


@dataclass(frozen=True)
class RecordRequest:
    run_id: str
    snapshot: CarrySnapshot


@dataclass(frozen=True)
class WeeklyRange:
    minimum: str | None
    maximum: str | None
    observation_count: int


@dataclass(frozen=True)
class WorkflowResult:
    btc_contract_count: int
    alert_sent: bool
