from contextlib import asynccontextmanager
from fastapi import FastAPI
from src.config.settings import get_settings
from src.core.logger import setup_logger, get_logger

setup_logger()
logger = get_logger("main_app")


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    logger.info("system_starting", env=settings.app_env, port=settings.app_port)
    yield
    logger.info("system_shutting_down")


app = FastAPI(
    title="Enterprise MAS Procurement & Accounting System",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health", tags=["System"])
async def health_check():
    logger.info("health_check_requested")
    return {"status": "healthy", "service": "mas_orchestrator"}
