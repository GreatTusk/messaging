from contextlib import asynccontextmanager

from fastapi import FastAPI

from producer.app.controller import router
from shared.config import get_rabbitmq_connection
from shared.database import init_db


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Initialize DB
    await init_db()
    # Store connection in app state for reuse
    app.state.rabbitmq_connection = await get_rabbitmq_connection()
    yield
    await app.state.rabbitmq_connection.close()


app = FastAPI(lifespan=lifespan)
app.include_router(router)


@app.get("/health")
async def health():
    return {"status": "ok"}
