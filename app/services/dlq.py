import json
import logging
from datetime import datetime, timezone
from typing import Any

import redis.asyncio as aioredis

from app.config import settings

logger = logging.getLogger(__name__)


async def push_to_dlq(
    *,
    stage: str,
    tenant_id: str,
    lead_id: str,
    correlation_id: str | None,
    error: str,
    payload: dict[str, Any],
    attempts: int,
) -> None:
    """Persist a poisoned/exhausted event payload onto the Redis Dead-Letter Queue."""
    envelope = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "stage": stage,
        "tenant_id": tenant_id,
        "lead_id": lead_id,
        "correlation_id": correlation_id,
        "attempts": attempts,
        "error": error,
        "payload": payload,
    }
    client = aioredis.from_url(settings.REDIS_URL, decode_responses=True)
    try:
        await client.rpush(settings.DLQ_REDIS_KEY, json.dumps(envelope, default=str))
        logger.error(
            "Event routed to Dead-Letter Queue",
            extra={
                "event": "dlq_enqueued",
                "stage": stage,
                "attempts": attempts,
                "error": error,
                "dlq_key": settings.DLQ_REDIS_KEY,
            },
        )
    finally:
        await client.aclose()
