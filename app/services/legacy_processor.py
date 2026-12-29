import logging
import time
import uuid
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

import httpx
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.config import settings
from app.db import set_tenant_context
from app.logging_config import bind_log_context, reset_log_context
from app.models import (
    DeliveryAttempt,
    Lead,
    LeadStatus,
    OutboxEvent,
    OutboxEventType,
    OutboxStatus,
    Tenant,
)
from app.security import validate_webhook_url

logger = logging.getLogger(__name__)


def _clean_required_str(value: Any, field_name: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"Field '{field_name}' must be a non-empty string")
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"Field '{field_name}' must be a non-empty string")
    return cleaned


def _clean_optional_str(value: Any, default: str = "") -> str:
    if value is None:
        return default
    if not isinstance(value, str):
        raise ValueError("Optional text fields must be strings")
    return value.strip()


def normalize_lead_payload(raw_payload: dict[str, Any]) -> dict[str, Any]:
    """Validate and normalize an inbound webhook payload without None-to-'None' coercion."""
    if not isinstance(raw_payload, dict):
        raise ValueError("Payload must be a JSON object")

    external_lead_id = _clean_required_str(
        raw_payload.get("external_lead_id"), "external_lead_id"
    )
    email = _clean_required_str(raw_payload.get("email"), "email")
    if "@" not in email or "." not in email.split("@")[-1]:
        raise ValueError("Payload must include a valid email address")

    source_metadata = raw_payload.get("source_metadata")
    if source_metadata is None:
        source_metadata = {}
    elif not isinstance(source_metadata, dict):
        raise ValueError("Field 'source_metadata' must be an object")

    return {
        "external_lead_id": external_lead_id,
        "name": _clean_optional_str(raw_payload.get("name")),
        "company": _clean_optional_str(raw_payload.get("company")),
        "email": email,
        "message": _clean_optional_str(raw_payload.get("message")),
        "source_metadata": source_metadata,
    }


async def process_legacy_lead_forward(
    session: AsyncSession,
    tenant_id: UUID,
    raw_payload: dict[str, Any],
    correlation_id: str | None = None,
    delivery_id: str | None = None,
    http_client: httpx.AsyncClient | None = None,
) -> dict[str, Any]:
    """Parse an inbound webhook payload, persist safely under tenant RLS, and forward async to the CRM.

    Refactored in-place from the starter implementation to resolve:
    1. Missing tenant scoping on Lead lookup (cross-tenant read/overwrite leak).
    2. Check-then-insert TOCTOU race condition -> atomic INSERT ... ON CONFLICT.
    3. Blocking requests.post inside async def -> async httpx.AsyncClient.
    4. Async SQLAlchemy lazy-load crash (MissingGreenlet) on lead.notes after commit.
    5. Missing X-Delivery-ID header required by downstream CRM idempotency.
    6. Swallowed exceptions falsely returning forwarded=True (split-brain drift).
    7. Missing PostgreSQL RLS transaction context (SET LOCAL app.current_tenant_id).
    8. Unsafe str(None) coercion and inconsistent outbound field normalization.
    9. Unvalidated tenant CRM webhook URL scheme and missing outbox/attempt audit trail.
    """
    corr_id = correlation_id or str(uuid.uuid4())
    normalized = normalize_lead_payload(raw_payload)
    external_lead_id = normalized["external_lead_id"]

    log_tokens = bind_log_context(correlation_id=corr_id, tenant_id=str(tenant_id))
    try:
        tenant_result = await session.execute(
            select(Tenant).where(Tenant.id == tenant_id)
        )
        tenant = tenant_result.scalar_one_or_none()
        if tenant is None:
            raise ValueError(f"Unknown tenant: {tenant_id}")

        target_crm_url = validate_webhook_url(
            tenant.crm_webhook_url or settings.MOCK_CRM_URL
        )

        # Enforce PostgreSQL Row-Level Security for all tenant-owned table access.
        await set_tenant_context(session, tenant_id)

        # Atomic tenant-scoped upsert eliminates TOCTOU race conditions.
        upsert_stmt = (
            pg_insert(Lead)
            .values(
                id=uuid.uuid4(),
                tenant_id=tenant_id,
                external_lead_id=external_lead_id,
                name=normalized["name"],
                company=normalized["company"],
                email=normalized["email"],
                message=normalized["message"],
                source_metadata=normalized["source_metadata"],
                raw_payload=raw_payload,
                correlation_id=corr_id,
                status=LeadStatus.DISPATCH_PENDING.value,
            )
            .on_conflict_do_update(
                constraint="uq_leads_tenant_external_id",
                set_={
                    "name": normalized["name"],
                    "company": normalized["company"],
                    "email": normalized["email"],
                    "message": normalized["message"],
                    "source_metadata": normalized["source_metadata"],
                    "raw_payload": raw_payload,
                    "correlation_id": corr_id,
                    "updated_at": datetime.now(timezone.utc),
                },
            )
            .returning(Lead.id)
        )
        lead_id: UUID = (await session.execute(upsert_stmt)).scalar_one()

        # Eager-load notes inside the active async session before committing to avoid MissingGreenlet.
        lead_result = await session.execute(
            select(Lead)
            .options(selectinload(Lead.notes))
            .where(Lead.id == lead_id, Lead.tenant_id == tenant_id)
        )
        lead = lead_result.scalar_one()

        lead_id_str = str(lead.id)
        effective_delivery_id = delivery_id or f"crm-{lead_id_str}"
        note_entries = [note.content for note in lead.notes]
        outbound_payload = {
            "lead_id": lead_id_str,
            "external_lead_id": lead.external_lead_id,
            "tenant_id": str(tenant_id),
            "name": lead.name,
            "company": lead.company,
            "email": lead.email,
            "message": lead.message,
            "notes": note_entries,
        }

        # Record a deterministic outbox row inside the same DB transaction so failures are recoverable.
        outbox_stmt = (
            pg_insert(OutboxEvent)
            .values(
                id=uuid.uuid4(),
                tenant_id=tenant_id,
                lead_id=lead.id,
                event_type=OutboxEventType.CRM_DISPATCH.value,
                delivery_id=effective_delivery_id,
                payload=outbound_payload,
                status=OutboxStatus.PROCESSING.value,
                attempts=1,
                max_attempts=settings.CRM_MAX_RETRIES,
                correlation_id=corr_id,
            )
            .on_conflict_do_update(
                constraint="uq_outbox_tenant_lead_event",
                set_={
                    "payload": outbound_payload,
                    "correlation_id": corr_id,
                    "status": OutboxStatus.PROCESSING.value,
                    "attempts": OutboxEvent.attempts + 1,
                    "updated_at": datetime.now(timezone.utc),
                },
            )
            .returning(OutboxEvent.id, OutboxEvent.delivery_id, OutboxEvent.attempts)
        )
        outbox_id, effective_delivery_id, attempt_num = (
            await session.execute(outbox_stmt)
        ).one()

        # Commit persistence BEFORE making any external network call so DB locks are released.
        await session.commit()

        lead_tokens = bind_log_context(lead_id=lead_id_str)
        headers = {
            "Content-Type": "application/json",
            "X-Delivery-ID": effective_delivery_id,
            "X-Correlation-ID": corr_id,
        }

        crm_response: dict[str, Any] | None = None
        crm_status_code: int | None = None
        error_detail: str | None = None
        response_text: str | None = None
        forwarded = False

        started_at = time.monotonic()
        try:
            if http_client is not None:
                response = await http_client.post(
                    target_crm_url,
                    json=outbound_payload,
                    headers=headers,
                    timeout=settings.CRM_TIMEOUT_SECONDS,
                )
            else:
                async with httpx.AsyncClient(
                    timeout=settings.CRM_TIMEOUT_SECONDS
                ) as client:
                    response = await client.post(
                        target_crm_url,
                        json=outbound_payload,
                        headers=headers,
                    )

            crm_status_code = response.status_code
            response_text = response.text[:1000]
            response.raise_for_status()
            crm_response = response.json()
            forwarded = True
        except Exception as exc:
            error_detail = f"{type(exc).__name__}: {exc}"
            logger.warning(
                "Legacy CRM forward failed",
                extra={
                    "event": "legacy_crm_forward_failed",
                    "external_lead_id": external_lead_id,
                    "delivery_id": effective_delivery_id,
                    "http_status": crm_status_code,
                    "error": error_detail,
                },
            )
        finally:
            duration_ms = int((time.monotonic() - started_at) * 1000)

        # Persist truthful delivery outcome and audit trail under RLS context.
        await set_tenant_context(session, tenant_id)
        session.add(
            DeliveryAttempt(
                id=uuid.uuid4(),
                tenant_id=tenant_id,
                lead_id=lead.id,
                outbox_event_id=outbox_id,
                attempt_number=attempt_num,
                delivery_id=effective_delivery_id,
                target_url=target_crm_url,
                http_status=crm_status_code,
                response_body=response_text,
                error_message=error_detail,
                duration_ms=duration_ms,
            )
        )

        lead_update_res = await session.execute(
            select(Lead).where(Lead.id == lead.id, Lead.tenant_id == tenant_id)
        )
        lead_row = lead_update_res.scalar_one()
        outbox_update_res = await session.execute(
            select(OutboxEvent).where(
                OutboxEvent.id == outbox_id, OutboxEvent.tenant_id == tenant_id
            )
        )
        outbox_row = outbox_update_res.scalar_one()

        now = datetime.now(timezone.utc)
        if forwarded:
            lead_row.status = LeadStatus.DISPATCHED.value
            lead_row.error_message = None
            outbox_row.status = OutboxStatus.COMPLETED.value
            outbox_row.dispatched_at = now
            outbox_row.last_error = None
            logger.info(
                "Legacy CRM forward succeeded",
                extra={
                    "event": "legacy_crm_forward_succeeded",
                    "delivery_id": effective_delivery_id,
                    "http_status": crm_status_code,
                    "duration_ms": duration_ms,
                },
            )
        else:
            lead_row.status = LeadStatus.DISPATCH_FAILED.value
            lead_row.error_message = error_detail
            outbox_row.status = OutboxStatus.FAILED.value
            outbox_row.last_error = error_detail
            outbox_row.next_retry_at = now

        await session.commit()
        reset_log_context(lead_tokens)

        return {
            "lead_id": lead_id_str,
            "external_lead_id": external_lead_id,
            "delivery_id": effective_delivery_id,
            "correlation_id": corr_id,
            "forwarded": forwarded,
            "crm_status_code": crm_status_code,
            "crm_response": crm_response,
            "error": error_detail,
        }
    finally:
        reset_log_context(log_tokens)
