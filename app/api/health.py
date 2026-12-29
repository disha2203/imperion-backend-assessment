import asyncio
from typing import Any

import redis.asyncio as aioredis
from fastapi import APIRouter, Response, status
from sqlalchemy import text

from app.celery_app import celery_app
from app.config import settings
from app.db import AsyncSessionLocal

router = APIRouter(tags=["health"])


async def _check_postgres() -> tuple[bool, str]:
    try:
        async with AsyncSessionLocal() as session:
            await session.execute(text("SELECT 1"))
        return True, "ok"
    except Exception as exc:
        return False, f"{type(exc).__name__}: {exc}"


async def _check_redis() -> tuple[bool, str]:
    client = aioredis.from_url(settings.REDIS_URL, socket_connect_timeout=2.0)
    try:
        pong = await client.ping()
        return bool(pong), "ok" if pong else "unexpected_ping_response"
    except Exception as exc:
        return False, f"{type(exc).__name__}: {exc}"
    finally:
        await client.aclose()


async def _check_celery() -> tuple[bool, str | dict[str, Any]]:
    def _ping_workers() -> dict[str, Any] | None:
        return celery_app.control.inspect(timeout=2.0).ping()

    try:
        result = await asyncio.to_thread(_ping_workers)
        if result:
            return True, {"workers": sorted(result.keys())}
        return False, "no_responsive_celery_workers"
    except Exception as exc:
        return False, f"{type(exc).__name__}: {exc}"


@router.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/health/ready")
async def health_ready(response: Response) -> dict[str, Any]:
    (pg_ok, pg_detail), (redis_ok, redis_detail), (celery_ok, celery_detail) = (
        await asyncio.gather(
            _check_postgres(),
            _check_redis(),
            _check_celery(),
        )
    )
    all_ready = pg_ok and redis_ok and celery_ok
    if not all_ready:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE

    return {
        "status": "ready" if all_ready else "degraded",
        "checks": {
            "postgres": {"ok": pg_ok, "detail": pg_detail},
            "redis": {"ok": redis_ok, "detail": redis_detail},
            "celery": {"ok": celery_ok, "detail": celery_detail},
        },
    }
