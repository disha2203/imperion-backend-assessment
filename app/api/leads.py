import asyncio
import logging
import uuid
from datetime import datetime, timezone
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query, status
from sqlalchemy import and_, func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.api.deps import get_authenticated_tenant, get_tenant_session
from app.config import settings
from app.logging_config import bind_log_context, correlation_id_ctx, reset_log_context
from app.models import (
    Lead,
    LeadStatus,
    OutboxEvent,
    OutboxEventType,
    OutboxStatus,
    QualificationResult,
    Tenant,
)
from app.schemas import (
    LeadDetailResponse,
    LeadListResponse,
    LeadResponse,
    ReplayResponse,
)
from app.tasks import enqueue_dispatch_crm

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/v1/leads", tags=["leads"])


@router.get("", response_model=LeadListResponse)
async def list_leads(
    status_filter: str | None = Query(default=None, alias="status"),
    tier_filter: str | None = Query(default=None, alias="tier"),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    tenant: Tenant = Depends(get_authenticated_tenant),
    session: AsyncSession = Depends(get_tenant_session),
) -> LeadListResponse:
    base_conditions = [Lead.tenant_id == tenant.id]
    if status_filter:
        base_conditions.append(Lead.status == status_filter.strip().upper())

    stmt = (
        select(Lead)
        .options(selectinload(Lead.qualification_result))
        .where(*base_conditions)
    )
    count_stmt = select(func.count(Lead.id)).where(*base_conditions)

    if tier_filter:
        normalized_tier = tier_filter.strip().upper()
        stmt = stmt.join(
            QualificationResult,
            and_(
                QualificationResult.lead_id == Lead.id,
                QualificationResult.tenant_id == tenant.id,
            ),
        ).where(QualificationResult.tier == normalized_tier)
        count_stmt = count_stmt.join(
            QualificationResult,
            and_(
                QualificationResult.lead_id == Lead.id,
                QualificationResult.tenant_id == tenant.id,
            ),
        ).where(QualificationResult.tier == normalized_tier)

    total = int((await session.execute(count_stmt)).scalar_one())
    items_res = await session.execute(
        stmt.order_by(Lead.created_at.desc(), Lead.id.desc())
        .limit(limit)
        .offset(offset)
    )
    leads = items_res.scalars().all()

    return LeadListResponse(
        items=[LeadResponse.model_validate(lead) for lead in leads],
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get("/{lead_id}", response_model=LeadDetailResponse)
async def get_lead(
    lead_id: UUID,
    tenant: Tenant = Depends(get_authenticated_tenant),
    session: AsyncSession = Depends(get_tenant_session),
) -> LeadDetailResponse:
    result = await session.execute(
        select(Lead)
        .options(
            selectinload(Lead.qualification_result),
            selectinload(Lead.delivery_attempts),
        )
        .where(Lead.id == lead_id, Lead.tenant_id == tenant.id)
    )
    lead = result.scalar_one_or_none()
    if lead is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Lead not found",
        )
    return LeadDetailResponse.model_validate(lead)


@router.post(
    "/{lead_id}/replay",
    response_model=ReplayResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def replay_lead_dispatch(
    lead_id: UUID,
    x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
    tenant: Tenant = Depends(get_authenticated_tenant),
    session: AsyncSession = Depends(get_tenant_session),
) -> ReplayResponse:
    corr_id = (
        x_correlation_id.strip()
        if x_correlation_id and x_correlation_id.strip()
        else (correlation_id_ctx.get() or str(uuid.uuid4()))
    )
    tokens = bind_log_context(
        correlation_id=corr_id,
        tenant_id=str(tenant.id),
        lead_id=str(lead_id),
    )
    try:
        lead_res = await session.execute(
            select(Lead)
            .options(selectinload(Lead.qualification_result))
            .where(Lead.id == lead_id, Lead.tenant_id == tenant.id)
        )
        lead = lead_res.scalar_one_or_none()
        if lead is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Lead not found",
            )

        if lead.status == LeadStatus.DISPATCHED.value:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Lead has already been dispatched to the CRM",
            )

        if lead.status == LeadStatus.FAILED_PERMANENT.value:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Lead failed qualification permanently and cannot be replayed to CRM",
            )

        outbox_res = await session.execute(
            select(OutboxEvent)
            .where(
                OutboxEvent.tenant_id == tenant.id,
                OutboxEvent.lead_id == lead.id,
                OutboxEvent.event_type == OutboxEventType.CRM_DISPATCH.value,
            )
            .with_for_update()
        )
        outbox = outbox_res.scalar_one_or_none()
        now = datetime.now(timezone.utc)
        delivery_id = outbox.delivery_id if outbox else f"crm-{lead.id}"

        if outbox is not None:
            if outbox.status == OutboxStatus.COMPLETED.value:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="CRM dispatch already completed",
                )
            outbox.status = OutboxStatus.PENDING.value
            outbox.attempts = 0
            outbox.next_retry_at = now
            outbox.last_error = None
            outbox.correlation_id = corr_id
            outbox.updated_at = now
        else:
            payload = {
                "lead_id": str(lead.id),
                "external_lead_id": lead.external_lead_id,
                "tenant_id": str(tenant.id),
                "name": lead.name,
                "company": lead.company,
                "email": lead.email,
                "message": lead.message,
                "source_metadata": lead.source_metadata or {},
            }
            if lead.qualification_result is not None:
                payload["qualification"] = {
                    "score": lead.qualification_result.score,
                    "tier": lead.qualification_result.tier,
                    "intent_category": lead.qualification_result.intent_category,
                    "reasoning": lead.qualification_result.reasoning,
                    "model_used": lead.qualification_result.model_used,
                }
            await session.execute(
                pg_insert(OutboxEvent)
                .values(
                    id=uuid.uuid4(),
                    tenant_id=tenant.id,
                    lead_id=lead.id,
                    event_type=OutboxEventType.CRM_DISPATCH.value,
                    delivery_id=delivery_id,
                    payload=payload,
                    status=OutboxStatus.PENDING.value,
                    attempts=0,
                    max_attempts=settings.CRM_MAX_RETRIES,
                    next_retry_at=now,
                    correlation_id=corr_id,
                )
                .on_conflict_do_nothing(constraint="uq_outbox_tenant_lead_event")
            )

        lead.status = LeadStatus.DISPATCH_PENDING.value
        lead.error_message = None
        lead.updated_at = now
        await session.commit()

        await asyncio.to_thread(
            enqueue_dispatch_crm,
            str(lead.id),
            str(tenant.id),
            corr_id,
        )
        logger.info(
            "Manual CRM replay queued",
            extra={
                "event": "lead_replay_queued",
                "delivery_id": delivery_id,
            },
        )
        return ReplayResponse(
            lead_id=lead.id,
            status=LeadStatus.DISPATCH_PENDING.value,
            delivery_id=delivery_id,
            correlation_id=corr_id,
            queued=True,
            message="CRM dispatch replay enqueued",
        )
    finally:
        reset_log_context(tokens)
