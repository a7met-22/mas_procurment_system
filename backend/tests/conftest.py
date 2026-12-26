import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.engine import make_url

from src.config.settings import get_settings
from src.eventing.persistence.models import (
    EventConsumerReceiptModel,
    EventDeadLetterModel,
)


TEST_DATABASE_NAME = "mas_procurement_test"
TEST_DATABASE_HOST = "127.0.0.1"
TEST_DATABASE_PORT = 5433


@pytest_asyncio.fixture
async def test_engine():
    settings = get_settings()

    # Reuse application credentials, but never its database target.
    database_url = make_url(settings.async_database_url).set(
        host=TEST_DATABASE_HOST,
        port=TEST_DATABASE_PORT,
        database=TEST_DATABASE_NAME,
    )

    if database_url.database != TEST_DATABASE_NAME:
        raise RuntimeError("Refusing to run tests against an unexpected database.")

    engine = create_async_engine(
        database_url,
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=0,
    )

    try:
        async with engine.begin() as connection:
            current_database = await connection.scalar(
                text("SELECT current_database()")
            )

            if current_database != TEST_DATABASE_NAME:
                raise RuntimeError(
                    "Unsafe test database connection. "
                    f"Expected {TEST_DATABASE_NAME!r}, got {current_database!r}."
                )

            await connection.run_sync(
                lambda sync_connection: (
                    EventConsumerReceiptModel.__table__.create(
                        sync_connection,
                        checkfirst=True,
                    )
                )
            )

            await connection.run_sync(
                lambda sync_connection: (
                    EventDeadLetterModel.__table__.create(
                        sync_connection,
                        checkfirst=True,
                    )
                )
            )

        yield engine

    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def db_session_factory(test_engine):
    factory = async_sessionmaker(
        bind=test_engine,
        expire_on_commit=False,
        autoflush=False,
    )

    async with test_engine.begin() as connection:
        current_database = await connection.scalar(
            text("SELECT current_database()")
        )

        if current_database != TEST_DATABASE_NAME:
            raise RuntimeError("Refusing to truncate a non-test database.")

        await connection.execute(
            text("TRUNCATE TABLE event_consumer_receipts")
        )

    yield factory



@pytest_asyncio.fixture
async def dlq_session_factory(test_engine):
    factory = async_sessionmaker(
        bind=test_engine,
        expire_on_commit=False,
        autoflush=False,
    )

    async with test_engine.begin() as connection:
        current_database = await connection.scalar(
            text("SELECT current_database()")
        )

        if current_database != TEST_DATABASE_NAME:
            raise RuntimeError("Refusing to truncate a non-test database.")

        await connection.execute(
            text("TRUNCATE TABLE event_dead_letters")
        )

    yield factory
