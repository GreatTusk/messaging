import asyncio
import random

from faker import Faker

from shared.models import PersonData, PersonReport

fake = Faker()


async def generate_mock_report(person: PersonData) -> PersonReport:
    # Simulate heavy work
    print(f"Starting heavy work for {person.national_id}...", flush=True)
    await asyncio.sleep(random.randint(15, 20))

    report = PersonReport(
        national_id=person.national_id,
        name=fake.name(),
        age=random.randint(18, 90),
        cars=random.randint(0, 5),
        properties=random.randint(0, 3),
        debt=round(random.uniform(0, 100000), 2)
    )
    print(f"Finished heavy work for {person.national_id}", flush=True)
    return report
