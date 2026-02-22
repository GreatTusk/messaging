from fastapi import APIRouter, Depends, HTTPException, BackgroundTasks, Request
from sqlmodel.ext.asyncio.session import AsyncSession

from producer.app.service import publish_person_data
from shared.database import get_session, ReportRecord
from shared.models import PersonData, PersonReport, ReportStatus

router = APIRouter()


@router.post("/report", response_model=dict)
async def request_report(
        person: PersonData,
        background_tasks: BackgroundTasks,
        request: Request,
        db: AsyncSession = Depends(get_session)
):
    # Check if already exists
    existing = await db.get(ReportRecord, person.national_id)
    if existing:
        if existing.status == "completed":
            return {"message": "Report already exists", "national_id": person.national_id}
        return {"message": "Report is being processed", "national_id": person.national_id}

    # Create pending record
    new_report = ReportRecord(national_id=person.national_id, status="pending")
    db.add(new_report)
    await db.commit()

    # Publish to RabbitMQ
    background_tasks.add_task(
        publish_person_data,
        connection=request.app.state.rabbitmq_connection,
        person=person
    )

    return {"message": "Report requested", "national_id": person.national_id}


@router.get("/report/{national_id}", response_model=ReportStatus)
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
