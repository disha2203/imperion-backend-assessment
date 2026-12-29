import logging
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response

from app.api import health, leads, webhooks
from app.config import settings
from app.db import engine
from app.logging_config import bind_log_context, configure_logging, reset_log_context

configure_logging(settings.LOG_LEVEL)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    logger.info(
        "Imperion API starting up",
        extra={"event": "api_startup"},
    )
    yield
    await engine.dispose()
    logger.info(
        "Imperion API shutting down",
        extra={"event": "api_shutdown"},
    )


app = FastAPI(
    title="Imperion Lead Ingestion & Qualification API",
    version="1.0.0",
    lifespan=lifespan,
)


@app.middleware("http")
async def correlation_and_access_log_middleware(request: Request, call_next) -> Response:
    corr_id = (
        request.headers.get("X-Correlation-ID", "").strip() or str(uuid.uuid4())
    )
    tokens = bind_log_context(correlation_id=corr_id)
    started_at = time.monotonic()
    try:
        response = await call_next(request)
        duration_ms = round((time.monotonic() - started_at) * 1000, 2)
        response.headers["X-Correlation-ID"] = corr_id
        logger.info(
            "HTTP request completed",
            extra={
                "event": "http_request",
                "method": request.method,
                "path": request.url.path,
                "status_code": response.status_code,
                "duration_ms": duration_ms,
            },
        )
        return response
    finally:
        reset_log_context(tokens)


app.include_router(health.router)
app.include_router(webhooks.router)
app.include_router(leads.router)
