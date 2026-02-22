from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import sessionmaker
from sqlmodel import SQLModel, Field
from sqlmodel.ext.asyncio.session import AsyncSession

from shared.models import PersonDataBase

DATABASE_URL = "sqlite+aiosqlite:///./shared/reports.db"

engine = create_async_engine(DATABASE_URL)
async_session = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


class ReportRecord(PersonDataBase, table=True):
    __tablename__ = "reports"

    status: str = Field(default="pending")
    name: str | None = Field(default=None)
    age: int | None = Field(default=None)
    cars: int | None = Field(default=None)
    properties: int | None = Field(default=None)
    debt: float | None = Field(default=None)


async def init_db():
    async with engine.begin() as conn:
        await conn.run_sync(SQLModel.metadata.create_all)


async def get_session() -> AsyncSession:
    async with async_session() as session:
        yield session
