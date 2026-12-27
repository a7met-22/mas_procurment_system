from contextlib import asynccontextmanager

from fastapi import FastAPI
from redis.asyncio import Redis
from sqlalchemy import text

from src.config.settings import get_settings
from src.core.logger import setup_logger, get_logger
from src.database.connection import AsyncSessionFactory, engine
from src.eventing.config.event_settings import get_event_settings
from src.eventing.runtime.wiring import build_event_bus_runtime


setup_logger()
logger = get_logger("main_app")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Own shared infrastructure and supervise Event Bus workers."""

    settings = get_settings()
    event_settings = get_event_settings()

    redis_client: Redis | None = None
    event_bus_runtime = None

    app.state.redis_client = None
    app.state.event_bus_runtime = None

    logger.info(
        "system_starting",
        env=settings.app_env,
        port=settings.app_port,
    )

    try:
        # Build one application-owned Redis client shared by Event Bus workers.
        redis_client = Redis.from_url(
            settings.redis_url,
            encoding="utf-8",
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=5,
            health_check_interval=30,
        )

        # Fail startup when required infrastructure is unavailable.
        redis_available = await redis_client.ping()

        if not redis_available:
            raise RuntimeError("Redis health check failed")

        async with engine.connect() as connection:
            database_result = await connection.execute(text("SELECT 1"))

            if database_result.scalar_one() != 1:
                raise RuntimeError("PostgreSQL health check failed")

        event_bus_runtime = build_event_bus_runtime(
            session_factory=AsyncSessionFactory,
            redis_client=redis_client,
            settings=event_settings,
        )

        app.state.redis_client = redis_client
        app.state.event_bus_runtime = event_bus_runtime

        await event_bus_runtime.start()

        logger.info(
            "system_started",
            event_bus_state=event_bus_runtime.state.value,
        )

        yield

    finally:
        logger.info("system_shutting_down")

        # Stop workers before closing the infrastructure they depend on.
        try:
            if event_bus_runtime is not None:
                await event_bus_runtime.stop()

        finally:
            try:
                if redis_client is not None:
                    await redis_client.aclose()

            finally:
                try:
                    await engine.dispose()

                finally:
                    app.state.redis_client = None
                    app.state.event_bus_runtime = None

        logger.info("system_shutdown_completed")


app = FastAPI(
    title="Enterprise MAS Procurement & Accounting System",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health", tags=["System"])
async def health_check():
    logger.info("health_check_requested")

    return {
        "status": "healthy",
        "service": "mas_orchestrator",
    }