import os
from datetime import datetime
from typing import Literal
from uuid import UUID

import aio_pika
from aio_pika.abc import AbstractExchange
from pydantic import BaseModel, Field

TASKS = "tasks"
RESULTS = "results"


class JobInput(BaseModel):
    text: str = Field(min_length=1, max_length=4000)


class JobTask(JobInput):
    id: UUID


class JobCompleted(BaseModel):
    type: Literal["JobCompleted"] = "JobCompleted"
    id: UUID
    result: str
    completedAt: datetime


async def connect():
    return await aio_pika.connect_robust(os.environ["AMQP_URL"], timeout=5)


async def publish(exchange: AbstractExchange, queue: str, event: JobTask | JobCompleted):
    await exchange.publish(
        aio_pika.Message(
            body=event.model_dump_json().encode("utf-8"),
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=str(event.id),
        ),
        routing_key=queue,
        mandatory=True,
        timeout=3,
    )
