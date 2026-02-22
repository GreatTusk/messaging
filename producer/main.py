import asyncio
from contextlib import asynccontextmanager
from typing import Annotated, AsyncGenerator

import aio_pika
from fastapi import Depends, FastAPI, HTTPException, BackgroundTasks
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")
    rabbitmq_host: str = "localhost"
    rabbitmq_port: int = 5672
    rabbitmq_user: str = "guest"
    rabbitmq_pass: str = "guest"
    queue_name: str = "messages"


settings = Settings()


async def get_rabbitmq_connection() -> aio_pika.abc.AbstractRobustConnection:
    return await aio_pika.connect_robust(
        host=settings.rabbitmq_host,
        port=settings.rabbitmq_port,
        login=settings.rabbitmq_user,
        password=settings.rabbitmq_pass,
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Store connection in app state for reuse
    app.state.rabbitmq_connection = await get_rabbitmq_connection()
    yield
    await app.state.rabbitmq_connection.close()


app = FastAPI(lifespan=lifespan)


async def get_rabbitmq_channel() -> AsyncGenerator[aio_pika.abc.AbstractChannel, None]:
    connection = await get_rabbitmq_connection()
    async with connection:
        channel = await connection.channel()
        yield channel


RabbitMQChannelDep = Annotated[aio_pika.abc.AbstractChannel, Depends(get_rabbitmq_channel)]

async def send_multiple_messages(message: str, connection: aio_pika.abc.AbstractRobustConnection):
    try:
        async with connection.channel() as channel:
            await channel.declare_queue(settings.queue_name)
            for i in range(10):
                payload = f"{message} {i}"
                await channel.default_exchange.publish(
                    message=aio_pika.Message(body=payload.encode()),
                    routing_key=settings.queue_name,
                )
    except Exception as e:
        print(f"Error in background task: {e}")


@app.post("/send")
async def send_message(
        message: str,
        background_tasks: BackgroundTasks
):
    try:
        background_tasks.add_task(
            send_multiple_messages,
            message=message,
            connection=app.state.rabbitmq_connection
        )
        return {"status": "Message sent", "message": message}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
