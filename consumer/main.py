import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI, Depends, HTTPException
from fastapi.responses import JSONResponse
from sqlmodel.ext.asyncio.session import AsyncSession

from consumer.app.worker import consume
from shared.config import get_rabbitmq_connection
from shared.database import init_db, get_session, ReportRecord
from shared.models import PersonData, PersonReport, ReportStatus


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Initialize local DB
    await init_db()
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


@app.post("/reports")
async def prepare_report(person: PersonData, db: AsyncSession = Depends(get_session)):
    # Check if already exists
    existing = await db.get(ReportRecord, person.national_id)
    if existing:
        if existing.status == "completed":
            return JSONResponse(
                status_code=409,
                content={"message": "Report already exists", "national_id": person.national_id}
            )
        return JSONResponse(
            status_code=409,
            content={"message": "Report is being processed", "national_id": person.national_id}
        )

    # Create pending record
    new_report = ReportRecord(national_id=person.national_id, status="pending")
    db.add(new_report)
    await db.commit()
    return {"message": "Report record created", "national_id": person.national_id}


@app.get("/report/{national_id}", response_model=ReportStatus)
async def get_report(national_id: str, db: AsyncSession = Depends(get_session)):
    record = await db.get(ReportRecord, national_id)
    if not record:
        raise HTTPException(status_code=404, detail="Report not found")

    report: PersonReport | None = None
    if record.status == "completed":
        report = PersonReport(
            national_id=record.national_id,
            name=record.name,
            age=record.age,
            cars=record.cars,
            properties=record.properties,
            debt=record.debt
        )

    return ReportStatus(national_id=national_id, status=record.status, report=report)
