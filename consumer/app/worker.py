import asyncio
import json

import aio_pika

from consumer.app.service import generate_mock_report
from shared.config import settings
from shared.database import async_session, ReportRecord
from shared.models import PersonData


async def process_message(message: aio_pika.abc.AbstractIncomingMessage):
    async with message.process():
        body = message.body.decode()
        data = json.loads(body)
        person = PersonData(**data)

        # Generate report (heavy work)
        report = await generate_mock_report(person)

        # Save to database
        async with async_session() as session:
            record = await session.get(ReportRecord, person.national_id)
            if record:
                record.status = "completed"
                record.name = report.name
                record.age = report.age
                record.cars = report.cars
                record.properties = report.properties
                record.debt = report.debt
                session.add(record)
                await session.commit()


async def consume(connection: aio_pika.abc.AbstractRobustConnection):
    async with connection:
        channel = await connection.channel()
        # Ensure only one message is processed at a time if we want to observe the delay easily
        await channel.set_qos(prefetch_count=1)
        queue = await channel.declare_queue(settings.queue_name)
        await queue.consume(process_message)
        await asyncio.Future()
