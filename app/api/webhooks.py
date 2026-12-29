import asyncio
import json
import logging
import uuid
from datetime import datetime, timezone
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Request, Response, status
from pydantic import ValidationError
from sqlalchemy import or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db import get_db, set_tenant_context
from app.logging_config import (
    bind_log_context,
    correlation_id_ctx,
    reset_log_context,
)
from app.models import (
    Lead,
    LeadStatus,
    OutboxEvent,
    OutboxEventType,
    OutboxStatus,
    Tenant,
)
from app.schemas import LeadWebhookPayload, WebhookAckResponse
from app.security import verify_hmac_signature
from app.services.legacy_processor import process_legacy_lead_forward
from app.tasks import enqueue_qualify_lead

logger = logging.getLogger(__name__)
router = APIRouter(tags=["webhooks"])


async def _verify_webhook_tenant(
    tenant_slug: str,
    request: Request,
    x_imperion_signature: str | None,
    session: AsyncSession,
) -> tuple[Tenant, bytes]:
    raw_body = await request.body()

    result = await session.execute(select(Tenant).where(Tenant.slug == tenant_slug))
    tenant = result.scalar_one_or_none()
    if tenant is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Tenant not found",
        )

    if not verify_hmac_signature(raw_body, x_imperion_signature, tenant.webhook_secret):
        logger.warning(
            "Webhook signature verification failed",
            extra={
                "event": "webhook_signature_invalid",
                "tenant_id": str(tenant.id),
                "tenant_slug": tenant_slug,
            },
        )
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing X-Imperion-Signature",
        )

    return tenant, raw_body


@router.post(
    "/v1/webhooks/{tenant_slug}/leads",
    response_model=WebhookAckResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def ingest_lead_webhook(
    tenant_slug: str,
    request: Request,
    response: Response,
    x_imperion_signature: str | None = Header(
        default=None, alias="X-Imperion-Signature"
    ),
    x_idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
    x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
    session: AsyncSession = Depends(get_db),
) -> WebhookAckResponse:
    tenant, raw_body = await _verify_webhook_tenant(
        tenant_slug, request, x_imperion_signature, session
    )

    corr_id = (
        x_correlation_id.strip()
        if x_correlation_id and x_correlation_id.strip()
        else (correlation_id_ctx.get() or str(uuid.uuid4()))
    )
    tokens = bind_log_context(correlation_id=corr_id, tenant_id=str(tenant.id))

    try:
        try:
            raw_json = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Invalid JSON payload: {exc}",
            ) from exc

        try:
            payload = LeadWebhookPayload.model_validate(raw_json)
        except ValidationError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=json.loads(exc.json()),
            ) from exc

        idem_key = (
            x_idempotency_key.strip()
            if x_idempotency_key and x_idempotency_key.strip()
            else None
        )

        # Enforce transaction-scoped PostgreSQL RLS.
        await set_tenant_context(session, tenant.id)

        new_lead_id = uuid.uuid4()
        now = datetime.now(timezone.utc)

        # Atomic INSERT ... ON CONFLICT DO NOTHING across ALL unique indexes
        # ((tenant_id, external_lead_id) and partial (tenant_id, idempotency_key)).
        insert_lead_stmt = (
            pg_insert(Lead)
            .values(
                id=new_lead_id,
                tenant_id=tenant.id,
                external_lead_id=payload.external_lead_id,
                idempotency_key=idem_key,
                name=payload.name,
                company=payload.company,
                email=payload.email,
                message=payload.message,
                source_metadata=payload.source_metadata,
                raw_payload=raw_json,
                correlation_id=corr_id,
                status=LeadStatus.INGESTED.value,
                created_at=now,
                updated_at=now,
            )
            .on_conflict_do_nothing()
            .returning(Lead.id, Lead.status)
        )
        inserted_row = (await session.execute(insert_lead_stmt)).one_or_none()

        if inserted_row is not None:
            lead_id: UUID = inserted_row[0]
            lead_status: str = inserted_row[1]

            # Transactional outbox record written atomically with the lead.
            await session.execute(
                pg_insert(OutboxEvent)
                .values(
                    id=uuid.uuid4(),
                    tenant_id=tenant.id,
                    lead_id=lead_id,
                    event_type=OutboxEventType.LEAD_QUALIFY.value,
                    delivery_id=f"llm-{lead_id}",
                    payload={
                        "lead_id": str(lead_id),
                        "external_lead_id": payload.external_lead_id,
                    },
                    status=OutboxStatus.PENDING.value,
                    attempts=0,
                    max_attempts=settings.LLM_MAX_TRANSIENT_RETRIES + 1,
                    next_retry_at=now,
                    correlation_id=corr_id,
                    created_at=now,
                    updated_at=now,
                )
                .on_conflict_do_nothing(constraint="uq_outbox_tenant_lead_event")
            )
            await session.commit()

            lead_tokens = bind_log_context(lead_id=str(lead_id))
            try:
                # Non-blocking enqueue after DB commit; if Redis hiccups, Beat reconciles outbox.
                try:
                    await asyncio.to_thread(
                        enqueue_qualify_lead,
                        str(lead_id),
                        str(tenant.id),
                        corr_id,
                    )
                except Exception as exc:
                    logger.warning(
                        "Broker enqueue failed after outbox commit; reconciliation will recover",
                        extra={
                            "event": "webhook_enqueue_deferred",
                            "error": str(exc),
                        },
                    )

                logger.info(
                    "Lead webhook accepted and queued",
                    extra={
                        "event": "lead_ingested",
                        "external_lead_id": payload.external_lead_id,
                        "duplicate": False,
                    },
                )
            finally:
                reset_log_context(lead_tokens)

            response.status_code = status.HTTP_202_ACCEPTED
            return WebhookAckResponse(
                lead_id=lead_id,
                external_lead_id=payload.external_lead_id,
                status=lead_status,
                duplicate=False,
                correlation_id=corr_id,
            )

        # Duplicate webhook under concurrency: fetch existing row inside RLS context without re-enqueueing.
        filters = [Lead.external_lead_id == payload.external_lead_id]
        if idem_key is not None:
            filters.append(Lead.idempotency_key == idem_key)

        existing_res = await session.execute(
            select(Lead.id, Lead.status, Lead.external_lead_id, Lead.correlation_id)
            .where(Lead.tenant_id == tenant.id, or_(*filters))
            .limit(1)
        )
        existing_row = existing_res.one()
        existing_lead_id, existing_status, existing_ext_id, existing_corr_id = (
            existing_row
        )
        await session.commit()

        logger.info(
            "Duplicate lead webhook suppressed",
            extra={
                "event": "lead_duplicate_suppressed",
                "lead_id": str(existing_lead_id),
                "external_lead_id": existing_ext_id,
                "duplicate": True,
            },
        )
        response.status_code = status.HTTP_200_OK
        return WebhookAckResponse(
            lead_id=existing_lead_id,
            external_lead_id=existing_ext_id,
            status=existing_status,
            duplicate=True,
            correlation_id=existing_corr_id or corr_id,
        )
    finally:
        reset_log_context(tokens)


@router.post("/v1/legacy/webhooks/{tenant_slug}/leads")
async def ingest_legacy_lead_webhook(
    tenant_slug: str,
    request: Request,
    x_imperion_signature: str | None = Header(
        default=None, alias="X-Imperion-Signature"
    ),
    x_idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
    x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
    session: AsyncSession = Depends(get_db),
) -> dict:
    """Backward-compatible endpoint integrating the audited & refactored legacy_processor.py."""
    tenant, raw_body = await _verify_webhook_tenant(
        tenant_slug, request, x_imperion_signature, session
    )
    try:
        raw_json = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid JSON payload: {exc}",
        ) from exc

    corr_id = (
        x_correlation_id.strip()
        if x_correlation_id and x_correlation_id.strip()
        else (correlation_id_ctx.get() or str(uuid.uuid4()))
    )
    try:
        return await process_legacy_lead_forward(
            session=session,
            tenant_id=tenant.id,
            raw_payload=raw_json,
            correlation_id=corr_id,
            delivery_id=(
                x_idempotency_key.strip()
                if x_idempotency_key and x_idempotency_key.strip()
                else None
            ),
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=str(exc),
        ) from exc
