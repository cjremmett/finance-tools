from __future__ import annotations

import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor

from temporalio.client import Client
from temporalio.worker import Worker

from crypto_carry.activities import (
    prepare_bitcoin_carry_weekly_activity,
    record_bitcoin_carry_activity,
    sample_bitcoin_carry_activity,
    send_bitcoin_carry_alert_activity,
    send_crypto_carry_discord_message_activity,
)
from crypto_carry.config import Settings
from crypto_carry.workflows import CryptoCarryWeeklyWorkflow, CryptoCarryWorkflow


async def run_worker() -> None:
    settings = Settings.from_env()
    client = await Client.connect(
        settings.temporal_address, namespace=settings.temporal_namespace
    )
    with ThreadPoolExecutor(
        max_workers=4, thread_name_prefix="crypto-carry-activity"
    ) as activity_executor:
        worker = Worker(
            client,
            task_queue=settings.temporal_task_queue,
            workflows=[CryptoCarryWorkflow, CryptoCarryWeeklyWorkflow],
            activities=[
                sample_bitcoin_carry_activity,
                record_bitcoin_carry_activity,
                send_bitcoin_carry_alert_activity,
                prepare_bitcoin_carry_weekly_activity,
                send_crypto_carry_discord_message_activity,
            ],
            activity_executor=activity_executor,
        )
        logging.info(
            "Polling Temporal at %s/%s on task queue %s",
            settings.temporal_address,
            settings.temporal_namespace,
            settings.temporal_task_queue,
        )
        await worker.run()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    asyncio.run(run_worker())


if __name__ == "__main__":
    main()
