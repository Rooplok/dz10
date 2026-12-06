import asyncio
import logging
import os
from datetime import datetime, timezone
from uuid import UUID

from aio_pika.abc import AbstractIncomingMessage
from pydantic import ValidationError

from broker import RESULTS, TASKS, JobCompleted, JobTask, connect, publish

logger = logging.getLogger(__name__)


async def run():
    ack_delay = float(os.getenv("ACK_DELAY_SECONDS", "0"))
    completed: dict[UUID, JobCompleted] = {}
    processing_lock = asyncio.Lock()

    async with await connect() as connection:
        publisher = await connection.channel(on_return_raises=True)
        await publisher.declare_queue(RESULTS, durable=True)
        consumer = await connection.channel(publisher_confirms=False)
        await consumer.set_qos(prefetch_count=1)
        tasks = await consumer.declare_queue(TASKS, durable=True)

        async def on_task(message: AbstractIncomingMessage):
            try:
                task = JobTask.model_validate_json(message.body)
            except ValidationError:
                logger.warning("Rejected invalid task message %s", message.message_id)
                await message.reject(requeue=False)
                return

            async with processing_lock, message.process(requeue=True):
                logger.info("Received job %s (redelivered=%s)", task.id, message.redelivered)
                event = completed.get(task.id)
                if event is None:
                    await asyncio.sleep(2.5)
                    event = JobCompleted(
                        id=task.id,
                        result=task.text.upper(),
                        completedAt=datetime.now(timezone.utc),
                    )
                    completed[task.id] = event
                    logger.info("Processed job %s", task.id)
                else:
                    logger.info("Reusing result for job %s", task.id)

                async with asyncio.timeout(4):
                    await publisher.ready()
                    await publish(publisher.default_exchange, RESULTS, event)
                logger.info("Published JobCompleted for %s", task.id)

                if ack_delay > 0 and not message.redelivered:
                    logger.info("Waiting %s seconds before ACK for %s", ack_delay, task.id)
                    await asyncio.sleep(ack_delay)

        await tasks.consume(on_task)
        logger.info("Listening on %s", TASKS)
        await asyncio.Future()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(run())
