from fastapi import APIRouter, Depends, HTTPException, BackgroundTasks, Request
import httpx

from producer.app.service import publish_person_data
from shared.models import PersonData, PersonReport, ReportStatus

router = APIRouter()


@router.post("/report", response_model=dict)
async def request_report(
        person: PersonData,
        background_tasks: BackgroundTasks,
        request: Request
):
    client: httpx.AsyncClient = request.app.state.http_client

    # 1. Ask if consumer is ready
    try:
        ready_resp = await client.get("/health")
        if ready_resp.status_code != 200 or not ready_resp.json().get("status"):
            raise HTTPException(status_code=503, detail="Consumer is not ready")
    except httpx.RequestError:
        raise HTTPException(status_code=503, detail="Consumer service unavailable")

    # 2. Forward data to consumer (tell it to prepare)
    # This also acts as a check if it already exists/pending in consumer
    prepare_resp = await client.post("/reports", json=person.model_dump())
    if prepare_resp.status_code == 409: # Conflict - already exists
        return prepare_resp.json()
    if prepare_resp.status_code != 200:
        raise HTTPException(status_code=prepare_resp.status_code, detail=prepare_resp.text)

    # 3. Publish to RabbitMQ
    background_tasks.add_task(
        publish_person_data,
        connection=request.app.state.rabbitmq_connection,
        person=person
    )

    return {"message": "Report requested", "national_id": person.national_id}


@router.get("/report/{national_id}", response_model=ReportStatus)
async def get_report(national_id: str, request: Request):
    client: httpx.AsyncClient = request.app.state.http_client
    try:
        resp = await client.get(f"/report/{national_id}")
        if resp.status_code == 404:
            raise HTTPException(status_code=404, detail="Report not found")
        if resp.status_code != 200:
            raise HTTPException(status_code=resp.status_code, detail=resp.text)
        return ReportStatus(**resp.json())
    except httpx.RequestError:
        raise HTTPException(status_code=503, detail="Consumer service unavailable")
