from typing import Annotated, AsyncGenerator

import aio_pika
from fastapi import Depends, FastAPI, HTTPException
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")
    rabbitmq_host: str = "localhost"
    rabbitmq_port: int = 5672
    rabbitmq_user: str = "guest"
    rabbitmq_pass: str = "guest"
    queue_name: str = "messages"


settings = Settings()

app = FastAPI()


async def get_rabbitmq_channel() -> AsyncGenerator[aio_pika.abc.AbstractChannel, None]:
    connection = await aio_pika.connect_robust(
        host=settings.rabbitmq_host,
        port=settings.rabbitmq_port,
        login=settings.rabbitmq_user,
        password=settings.rabbitmq_pass,
    )
    async with connection:
        channel = await connection.channel()
        yield channel


@app.post("/send")
async def send_message(
    message: str,
    channel: Annotated[aio_pika.abc.AbstractChannel, Depends(get_rabbitmq_channel)],
):
    try:
        await channel.declare_queue(settings.queue_name)
        await channel.default_exchange.publish(
            aio_pika.Message(body=message.encode()),
            routing_key=settings.queue_name,
        )
        return {"status": "Message sent", "message": message}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
