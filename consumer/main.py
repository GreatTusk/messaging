import asyncio
from contextlib import asynccontextmanager

import aio_pika
from fastapi import FastAPI
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")
    rabbitmq_host: str = "localhost"
    rabbitmq_port: int = 5672
    rabbitmq_user: str = "guest"
    rabbitmq_pass: str = "guest"
    queue_name: str = "messages"


settings = Settings()


async def heavy_work(message: str):
    await asyncio.sleep(1.5)
    return message


async def process_message(message: aio_pika.abc.AbstractIncomingMessage):
    async with message.process():
        body = message.body.decode()
        await heavy_work(body)
        print(f" [x] Received {body}", flush=True)


async def consume():
    while True:
        try:
            connection = await aio_pika.connect_robust(
                host=settings.rabbitmq_host,
                port=settings.rabbitmq_port,
                login=settings.rabbitmq_user,
                password=settings.rabbitmq_pass,
            )
            async with connection:
                channel = await connection.channel()
                queue = await channel.declare_queue(settings.queue_name)
                print(" [*] Waiting for messages. To exit press CTRL+C", flush=True)
                await queue.consume(process_message)
                # Keep the consumer running
                await asyncio.Future()
        except Exception as e:
            print(f" [!] Connection error: {e}, retrying in 5 seconds...", flush=True)
            await asyncio.sleep(5)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Start consumer as a background task
    task = asyncio.create_task(consume())
    yield
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass


app = FastAPI(lifespan=lifespan)


@app.get("/health")
async def health():
    return {"status": "ok"}
