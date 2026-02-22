import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI

from consumer.app.worker import consume
from shared.config import get_rabbitmq_connection


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Start consumer as a background task
    connection = await get_rabbitmq_connection()
    task = asyncio.create_task(consume(connection))
    yield
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    await connection.close()


app = FastAPI(lifespan=lifespan)


@app.get("/health")
async def health():
    return {"status": "ok"}
