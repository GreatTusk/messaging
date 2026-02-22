from contextlib import asynccontextmanager
import httpx

from fastapi import FastAPI

from producer.app.controller import router
from shared.config import get_rabbitmq_connection
from shared.database import init_db


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Store connection in app state for reuse
    app.state.rabbitmq_connection = await get_rabbitmq_connection()
    # Async client for communication with consumer
    app.state.http_client = httpx.AsyncClient(base_url="http://consumer:8001")
    yield
    await app.state.rabbitmq_connection.close()
    await app.state.http_client.aclose()


app = FastAPI(lifespan=lifespan)
app.include_router(router)


@app.get("/health")
async def health():
    return {"status": "ok"}
