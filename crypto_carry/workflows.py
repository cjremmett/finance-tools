from __future__ import annotations

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from crypto_carry.models import CarrySnapshot, RecordRequest, WorkflowResult

ACTIVITY_OPTIONS = {
    "start_to_close_timeout": timedelta(seconds=60),
    "schedule_to_close_timeout": timedelta(minutes=5),
    "retry_policy": RetryPolicy(
        initial_interval=timedelta(seconds=5),
        maximum_interval=timedelta(minutes=1),
        maximum_attempts=3,
    ),
}


@workflow.defn(name="CryptoCarryWorkflow")
class CryptoCarryWorkflow:
    @workflow.run
    async def run(self) -> WorkflowResult:
        snapshot = await workflow.execute_activity(
            "sample_bitcoin_carry", result_type=CarrySnapshot, **ACTIVITY_OPTIONS
        )
        pending = await workflow.execute_activity(
            "record_bitcoin_carry",
            RecordRequest(workflow.info().run_id, snapshot),
            result_type=str | None,
            **ACTIVITY_OPTIONS,
        )
        sent = False
        if pending is not None:
            sent = await workflow.execute_activity(
                "send_bitcoin_carry_alert",
                pending,
                result_type=bool,
                **ACTIVITY_OPTIONS,
            )
        return WorkflowResult(len(snapshot.rows), sent)


@workflow.defn(name="CryptoCarryWeeklyWorkflow")
class CryptoCarryWeeklyWorkflow:
    @workflow.run
    async def run(self) -> None:
        content = await workflow.execute_activity(
            "prepare_bitcoin_carry_weekly",
            workflow.now().isoformat(),
            result_type=str,
            **ACTIVITY_OPTIONS,
        )
        await workflow.execute_activity(
            "send_crypto_carry_discord_message", content, **ACTIVITY_OPTIONS
        )
