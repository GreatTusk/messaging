from sqlmodel import SQLModel, Field


class PersonDataBase(SQLModel):
    national_id: str = Field(primary_key=True)


class PersonData(PersonDataBase):
    pass


class PersonReport(SQLModel):
    national_id: str
    name: str
    age: int
    cars: int
    properties: int
    debt: float
    status: str = "completed"


class ReportStatus(SQLModel):
    national_id: str
    status: str
    report: PersonReport | None = None
