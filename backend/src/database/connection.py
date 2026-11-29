from __future__ import annotations

from collections.abc import AsyncIterator

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase

from src.config.settings import get_settings
from src.core.logger import get_logger


logger = get_logger("database_connection")


class Base(DeclarativeBase):
    """القاعدة الموحدة لجميع نماذج SQLAlchemy 2.0 في النظام."""

    pass


def build_async_engine() -> AsyncEngine:
    settings = get_settings()

    return create_async_engine(
        settings.async_database_url,
        echo=False,
        pool_size=20,
        max_overflow=10,
        pool_timeout=30,
        pool_pre_ping=True,
        pool_recycle=1800,
    )


engine: AsyncEngine = build_async_engine()


AsyncSessionFactory = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autoflush=False,
)


async def get_db_session() -> AsyncIterator[AsyncSession]:
    """Dependency لإعطاء جلسة قاعدة بيانات نظيفة لـ FastAPI endpoints."""

    async with AsyncSessionFactory() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise