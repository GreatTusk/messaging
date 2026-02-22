import aio_pika

from shared.config import settings
from shared.models import PersonData


async def publish_person_data(connection: aio_pika.abc.AbstractRobustConnection, person: PersonData):
    async with connection.channel() as channel:
        await channel.declare_queue(settings.queue_name)
        await channel.default_exchange.publish(
            aio_pika.Message(body=person.model_dump_json().encode()),
            routing_key=settings.queue_name,
        )
