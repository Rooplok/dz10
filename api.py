import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Literal
from uuid import UUID, uuid4

from aio_pika.abc import AbstractIncomingMessage
from aio_pika.exceptions import AMQPException
from fastapi import FastAPI, HTTPException, Request, Response
from pydantic import BaseModel, ValidationError

from broker import RESULTS, TASKS, JobCompleted, JobInput, JobTask, connect, publish

logger = logging.getLogger("uvicorn.error")


class AcceptedJob(BaseModel):
    id: UUID
    status: Literal["ACCEPTED"] = "ACCEPTED"


class DoneJob(BaseModel):
    id: UUID
    status: Literal["DONE"] = "DONE"
    result: str
    completedAt: datetime


@asynccontextmanager
async def lifespan(app: FastAPI):
    jobs: dict[UUID, AcceptedJob | DoneJob] = {}

    async def on_result(message: AbstractIncomingMessage):
        try:
            event = JobCompleted.model_validate_json(message.body)
        except ValidationError:
            logger.warning("Rejected invalid result message %s", message.message_id)
            await message.reject(requeue=False)
            return

        async with message.process(requeue=True):
            if isinstance(jobs.get(event.id), AcceptedJob):
                jobs[event.id] = DoneJob(
                    id=event.id, result=event.result, completedAt=event.completedAt
                )

    async with await connect() as connection:
        publisher = await connection.channel(on_return_raises=True)
        await publisher.declare_queue(TASKS, durable=True)
        consumer = await connection.channel(publisher_confirms=False)
        results = await consumer.declare_queue(RESULTS, durable=True)
        await results.consume(on_result)
        app.state.jobs = jobs
        app.state.publisher = publisher
        yield


app = FastAPI(title="Jobs API", lifespan=lifespan)


@app.post("/jobs", status_code=202)
async def create_job(job: JobInput, request: Request, response: Response) -> AcceptedJob:
    accepted = AcceptedJob(id=uuid4())
    jobs = request.app.state.jobs
    publisher = request.app.state.publisher
    jobs[accepted.id] = accepted
    try:
        async with asyncio.timeout(4):
            await publisher.ready()
            await publish(publisher.default_exchange, TASKS, JobTask(id=accepted.id, text=job.text))
    except (AMQPException, OSError, TimeoutError) as error:
        jobs.pop(accepted.id, None)
        logger.warning("Could not confirm publication of job %s: %s", accepted.id, error)
        raise HTTPException(503, "Could not confirm publication of the job") from error

    response.headers["Location"] = f"/jobs/{accepted.id}"
    return accepted


@app.get("/jobs/{job_id}")
async def get_job(job_id: UUID, request: Request) -> AcceptedJob | DoneJob:
    job = request.app.state.jobs.get(job_id)
    if job is None:
        raise HTTPException(404, "Job not found")
    return job
