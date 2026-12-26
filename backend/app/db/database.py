from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase
from sqlalchemy.pool import StaticPool

from backend.app.core.config import settings


def _make_engine(url: str):
    if url.startswith("sqlite"):
        kwargs = {
            "echo": settings.database_echo,
            "connect_args": {"check_same_thread": False},
        }
        if ":memory:" in url:
            kwargs["poolclass"] = StaticPool
        return create_async_engine(url, **kwargs)
    return create_async_engine(url, echo=settings.database_echo, pool_pre_ping=True)


engine = _make_engine(settings.database_url)

async_session = async_sessionmaker(
    engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


class Base(DeclarativeBase):
    pass


async def get_db():
    async with async_session() as session:
        yield session


async def init_db() -> None:
    from backend.app.models import JobQueueItem, RunTrace, WorkflowRun  # noqa: F401

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


async def test_database_connection() -> int:
    async with engine.connect() as connection:
        result = await connection.execute(text("SELECT 1"))
        return int(result.scalar() or 0)
