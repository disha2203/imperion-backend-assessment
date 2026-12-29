import asyncio
import logging
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

import httpx
from sqlalchemy import and_, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.celery_app import celery_app
from app.config import settings
from app.db import create_worker_session_factory, set_tenant_context
from app.logging_config import bind_log_context, reset_log_context
from app.models import (
    DeliveryAttempt,
    Lead,
    LeadStatus,
    OutboxEvent,
    OutboxEventType,
    OutboxStatus,
    QualificationResult,
    Tenant,
)
from app.security import validate_webhook_url
from app.services.dlq import push_to_dlq
from app.services.llm_client import (
    MalformedLLMOutputError,
    TransientLLMError,
    compute_backoff_delay,
    qualify_lead_with_llm,
)

logger = logging.getLogger(__name__)

RETRYABLE_CRM_STATUSES = frozenset({429, 500, 502, 503, 504})


def _extract_correlation_id(
    explicit_id: str | None, task_headers: dict[str, Any] | None
) -> str:
    if explicit_id:
        return str(explicit_id)
    if task_headers and task_headers.get("correlation_id"):
        return str(task_headers["correlation_id"])
    return str(uuid.uuid4())


def enqueue_qualify_lead(
    lead_id: str,
    tenant_id: str,
    correlation_id: str,
    countdown: float | None = None,
) -> None:
    kwargs: dict[str, Any] = {
        "args": [lead_id, tenant_id, correlation_id],
        "headers": {"correlation_id": correlation_id},
        "queue": "qualification",
    }
    if countdown is not None and countdown > 0:
        kwargs["countdown"] = countdown
    qualify_lead_task.apply_async(**kwargs)


def enqueue_dispatch_crm(
    lead_id: str,
    tenant_id: str,
    correlation_id: str,
    countdown: float | None = None,
) -> None:
    kwargs: dict[str, Any] = {
        "args": [lead_id, tenant_id, correlation_id],
        "headers": {"correlation_id": correlation_id},
        "queue": "dispatch",
    }
    if countdown is not None and countdown > 0:
        kwargs["countdown"] = countdown
    dispatch_crm_task.apply_async(**kwargs)


async def _run_qualify_lead(
    lead_id_str: str, tenant_id_str: str, correlation_id: str
) -> dict[str, Any]:
    lead_id = UUID(lead_id_str)
    tenant_id = UUID(tenant_id_str)
    log_tokens = bind_log_context(
        correlation_id=correlation_id,
        tenant_id=tenant_id_str,
        lead_id=lead_id_str,
    )
    worker_engine, session_factory = create_worker_session_factory()
    try:
        # Phase 1: Atomically claim the LEAD_QUALIFY outbox row under tenant RLS.
        async with session_factory() as session:
            await set_tenant_context(session, tenant_id)
            outbox_res = await session.execute(
                select(OutboxEvent)
                .where(
                    OutboxEvent.tenant_id == tenant_id,
                    OutboxEvent.lead_id == lead_id,
                    OutboxEvent.event_type == OutboxEventType.LEAD_QUALIFY.value,
                )
                .with_for_update(skip_locked=True)
            )
            outbox = outbox_res.scalar_one_or_none()
            if outbox is None:
                logger.info(
                    "Qualification outbox row locked or missing; skipping",
                    extra={"event": "qualify_skipped_locked"},
                )
                return {"status": "skipped_locked"}

            if outbox.status in {
                OutboxStatus.COMPLETED.value,
                OutboxStatus.FAILED_PERMANENT.value,
                OutboxStatus.PROCESSING.value,
            }:
                logger.info(
                    "Qualification already claimed or finished; skipping",
                    extra={
                        "event": "qualify_skipped_status",
                        "outbox_status": outbox.status,
                    },
                )
                return {"status": f"skipped_{outbox.status.lower()}"}

            now = datetime.now(timezone.utc)
            if outbox.status == OutboxStatus.FAILED.value and outbox.next_retry_at > now:
                return {"status": "skipped_backoff"}

            lead_res = await session.execute(
                select(Lead).where(Lead.id == lead_id, Lead.tenant_id == tenant_id)
            )
            lead = lead_res.scalar_one_or_none()
            if lead is None:
                return {"status": "lead_not_found"}

            outbox.status = OutboxStatus.PROCESSING.value
            outbox.attempts += 1
            outbox.updated_at = now
            lead.status = LeadStatus.QUALIFYING.value
            lead.updated_at = now
            outbox_id = outbox.id
            attempt_number = outbox.attempts
            max_attempts = outbox.max_attempts
            effective_corr_id = outbox.correlation_id or correlation_id
            lead_snapshot = {
                "lead_id": str(lead.id),
                "external_lead_id": lead.external_lead_id,
                "tenant_id": str(lead.tenant_id),
                "name": lead.name,
                "company": lead.company,
                "email": lead.email,
                "message": lead.message,
                "source_metadata": lead.source_metadata or {},
            }
            await session.commit()

        # Phase 2: Execute LLM qualification OUTSIDE any open DB transaction.
        bind_log_context(correlation_id=effective_corr_id)
        try:
            llm_result = await qualify_lead_with_llm(
                lead_snapshot,
                correlation_id=effective_corr_id,
            )
        except MalformedLLMOutputError as exc:
            error_msg = str(exc)
            async with session_factory() as session:
                await set_tenant_context(session, tenant_id)
                now = datetime.now(timezone.utc)
                lead = (
                    await session.execute(
                        select(Lead).where(
                            Lead.id == lead_id, Lead.tenant_id == tenant_id
                        )
                    )
                ).scalar_one()
                outbox = (
                    await session.execute(
                        select(OutboxEvent).where(
                            OutboxEvent.id == outbox_id,
                            OutboxEvent.tenant_id == tenant_id,
                        )
                    )
                ).scalar_one()

                lead.status = LeadStatus.FAILED_PERMANENT.value
                lead.error_message = error_msg
                lead.updated_at = now
                outbox.status = OutboxStatus.FAILED_PERMANENT.value
                outbox.last_error = error_msg
                outbox.updated_at = now

                session.add(
                    DeliveryAttempt(
                        id=uuid.uuid4(),
                        tenant_id=tenant_id,
                        lead_id=lead_id,
                        outbox_event_id=outbox_id,
                        attempt_number=attempt_number,
                        delivery_id=f"llm-{lead_id_str}",
                        target_url=(
                            settings.OPENAI_API_BASE_URL
                            if settings.OPENAI_API_KEY
                            else settings.MOCK_LLM_URL
                        ),
                        http_status=None,
                        response_body=exc.raw_response,
                        error_message=error_msg,
                        duration_ms=None,
                    )
                )
                await session.commit()

            await push_to_dlq(
                stage="LLM_QUALIFICATION",
                tenant_id=tenant_id_str,
                lead_id=lead_id_str,
                correlation_id=effective_corr_id,
                error=error_msg,
                payload=lead_snapshot,
                attempts=exc.attempts,
            )
            return {"status": LeadStatus.FAILED_PERMANENT.value, "error": error_msg}

        except TransientLLMError as exc:
            error_msg = str(exc)
            retry_delay: float | None = None
            permanently_failed = False

            async with session_factory() as session:
                await set_tenant_context(session, tenant_id)
                now = datetime.now(timezone.utc)
                lead = (
                    await session.execute(
                        select(Lead).where(
                            Lead.id == lead_id, Lead.tenant_id == tenant_id
                        )
                    )
                ).scalar_one()
                outbox = (
                    await session.execute(
                        select(OutboxEvent).where(
                            OutboxEvent.id == outbox_id,
                            OutboxEvent.tenant_id == tenant_id,
                        )
                    )
                ).scalar_one()

                if attempt_number >= max_attempts:
                    permanently_failed = True
                    lead.status = LeadStatus.FAILED_PERMANENT.value
                    lead.error_message = error_msg
                    outbox.status = OutboxStatus.FAILED_PERMANENT.value
                else:
                    retry_delay = compute_backoff_delay(
                        attempt_number,
                        settings.LLM_BACKOFF_BASE_SECONDS,
                        settings.LLM_BACKOFF_MAX_SECONDS,
                        settings.LLM_BACKOFF_JITTER_SECONDS,
                    )
                    lead.status = LeadStatus.INGESTED.value
                    lead.error_message = error_msg
                    outbox.status = OutboxStatus.FAILED.value
                    outbox.next_retry_at = now + timedelta(seconds=retry_delay)

                outbox.last_error = error_msg
                outbox.updated_at = now
                lead.updated_at = now
                await session.commit()

            if permanently_failed:
                await push_to_dlq(
                    stage="LLM_QUALIFICATION_TRANSIENT_EXHAUSTED",
                    tenant_id=tenant_id_str,
                    lead_id=lead_id_str,
                    correlation_id=effective_corr_id,
                    error=error_msg,
                    payload=lead_snapshot,
                    attempts=attempt_number,
                )
                return {"status": LeadStatus.FAILED_PERMANENT.value, "error": error_msg}

            enqueue_qualify_lead(
                lead_id_str,
                tenant_id_str,
                effective_corr_id,
                countdown=retry_delay,
            )
            return {
                "status": "retry_scheduled",
                "delay_seconds": retry_delay,
                "error": error_msg,
            }

        # Phase 3: Commit qualification_result + CRM_DISPATCH outbox row atomically.
        delivery_id = f"crm-{lead_id_str}"
        crm_payload = {
            **lead_snapshot,
            "qualification": {
                "score": llm_result.output.score,
                "tier": llm_result.output.tier,
                "intent_category": llm_result.output.intent_category,
                "reasoning": llm_result.output.reasoning,
                "model_used": llm_result.model_used,
            },
        }
        async with session_factory() as session:
            await set_tenant_context(session, tenant_id)
            now = datetime.now(timezone.utc)

            await session.execute(
                pg_insert(QualificationResult)
                .values(
                    id=uuid.uuid4(),
                    tenant_id=tenant_id,
                    lead_id=lead_id,
                    score=llm_result.output.score,
                    tier=llm_result.output.tier,
                    intent_category=llm_result.output.intent_category,
                    reasoning=llm_result.output.reasoning,
                    model_used=llm_result.model_used,
                    attempts=llm_result.attempts,
                    raw_response=llm_result.raw_response,
                )
                .on_conflict_do_update(
                    constraint="uq_qualification_results_lead_id",
                    set_={
                        "score": llm_result.output.score,
                        "tier": llm_result.output.tier,
                        "intent_category": llm_result.output.intent_category,
                        "reasoning": llm_result.output.reasoning,
                        "model_used": llm_result.model_used,
                        "attempts": llm_result.attempts,
                        "raw_response": llm_result.raw_response,
                    },
                )
            )

            outbox = (
                await session.execute(
                    select(OutboxEvent).where(
                        OutboxEvent.id == outbox_id, OutboxEvent.tenant_id == tenant_id
                    )
                )
            ).scalar_one()
            outbox.status = OutboxStatus.COMPLETED.value
            outbox.last_error = None
            outbox.dispatched_at = now
            outbox.updated_at = now

            lead = (
                await session.execute(
                    select(Lead).where(Lead.id == lead_id, Lead.tenant_id == tenant_id)
                )
            ).scalar_one()
            lead.status = LeadStatus.SCORED.value
            lead.error_message = None
            lead.updated_at = now
            logger.info(
                "Lead qualified and scored",
                extra={
                    "event": "lead_scored",
                    "score": llm_result.output.score,
                    "tier": llm_result.output.tier,
                    "intent_category": llm_result.output.intent_category,
                    "model_used": llm_result.model_used,
                },
            )

            await session.execute(
                pg_insert(OutboxEvent)
                .values(
                    id=uuid.uuid4(),
                    tenant_id=tenant_id,
                    lead_id=lead_id,
                    event_type=OutboxEventType.CRM_DISPATCH.value,
                    delivery_id=delivery_id,
                    payload=crm_payload,
                    status=OutboxStatus.PENDING.value,
                    attempts=0,
                    max_attempts=settings.CRM_MAX_RETRIES,
                    next_retry_at=now,
                    correlation_id=effective_corr_id,
                )
                .on_conflict_do_nothing(constraint="uq_outbox_tenant_lead_event")
            )

            lead.status = LeadStatus.DISPATCH_PENDING.value
            lead.updated_at = now
            await session.commit()

        # Enqueue CRM dispatch AFTER the transactional outbox commit succeeds.
        enqueue_dispatch_crm(lead_id_str, tenant_id_str, effective_corr_id)
        logger.info(
            "CRM dispatch enqueued from transactional outbox",
            extra={
                "event": "crm_dispatch_queued",
                "delivery_id": delivery_id,
            },
        )
        return {
            "status": LeadStatus.DISPATCH_PENDING.value,
            "score": llm_result.output.score,
            "tier": llm_result.output.tier,
        }
    finally:
        await worker_engine.dispose()
        reset_log_context(log_tokens)


async def _run_dispatch_crm(
    lead_id_str: str, tenant_id_str: str, correlation_id: str
) -> dict[str, Any]:
    lead_id = UUID(lead_id_str)
    tenant_id = UUID(tenant_id_str)
    log_tokens = bind_log_context(
        correlation_id=correlation_id,
        tenant_id=tenant_id_str,
        lead_id=lead_id_str,
    )
    worker_engine, session_factory = create_worker_session_factory()
    try:
        # Phase 1: Atomically lock and claim the CRM_DISPATCH outbox row.
        async with session_factory() as session:
            tenant = (
                await session.execute(select(Tenant).where(Tenant.id == tenant_id))
            ).scalar_one_or_none()
            if tenant is None:
                return {"status": "tenant_not_found"}

            target_crm_url = validate_webhook_url(
                tenant.crm_webhook_url or settings.MOCK_CRM_URL
            )

            await set_tenant_context(session, tenant_id)
            outbox_res = await session.execute(
                select(OutboxEvent)
                .where(
                    OutboxEvent.tenant_id == tenant_id,
                    OutboxEvent.lead_id == lead_id,
                    OutboxEvent.event_type == OutboxEventType.CRM_DISPATCH.value,
                )
                .with_for_update(skip_locked=True)
            )
            outbox = outbox_res.scalar_one_or_none()
            if outbox is None:
                return {"status": "skipped_locked"}

            if outbox.status in {
                OutboxStatus.COMPLETED.value,
                OutboxStatus.FAILED_PERMANENT.value,
                OutboxStatus.PROCESSING.value,
            }:
                logger.info(
                    "CRM dispatch already claimed or completed; skipping",
                    extra={
                        "event": "crm_dispatch_skipped",
                        "outbox_status": outbox.status,
                        "delivery_id": outbox.delivery_id,
                    },
                )
                return {"status": f"skipped_{outbox.status.lower()}"}

            now = datetime.now(timezone.utc)
            if outbox.status == OutboxStatus.FAILED.value and outbox.next_retry_at > now:
                return {"status": "skipped_backoff"}

            outbox.status = OutboxStatus.PROCESSING.value
            outbox.attempts += 1
            outbox.updated_at = now

            outbox_id = outbox.id
            delivery_id = outbox.delivery_id
            payload = dict(outbox.payload or {})
            attempt_number = outbox.attempts
            max_attempts = outbox.max_attempts
            effective_corr_id = outbox.correlation_id or correlation_id
            await session.commit()

        # Phase 2: Send HTTP POST to downstream CRM with deterministic X-Delivery-ID.
        bind_log_context(correlation_id=effective_corr_id)
        headers = {
            "Content-Type": "application/json",
            "X-Delivery-ID": delivery_id,
            "X-Correlation-ID": effective_corr_id,
        }

        http_status: int | None = None
        response_body: str | None = None
        error_msg: str | None = None
        retryable = False
        succeeded = False

        started_at = time.monotonic()
        try:
            async with httpx.AsyncClient(timeout=settings.CRM_TIMEOUT_SECONDS) as client:
                response = await client.post(
                    target_crm_url,
                    json=payload,
                    headers=headers,
                )
            http_status = response.status_code
            response_body = response.text[:1000]
            if 200 <= response.status_code < 300:
                succeeded = True
            elif response.status_code in RETRYABLE_CRM_STATUSES:
                retryable = True
                error_msg = f"CRM returned retryable HTTP {response.status_code}"
            else:
                retryable = False
                error_msg = f"CRM returned non-retryable HTTP {response.status_code}: {response_body[:200]}"
        except (httpx.TimeoutException, httpx.RequestError) as exc:
            retryable = True
            error_msg = f"{type(exc).__name__}: {exc}"
        finally:
            duration_ms = int((time.monotonic() - started_at) * 1000)

        # Phase 3: Persist DeliveryAttempt and update outbox + lead state machine.
        retry_delay: float | None = None
        permanently_failed = False

        async with session_factory() as session:
            await set_tenant_context(session, tenant_id)
            now = datetime.now(timezone.utc)

            session.add(
                DeliveryAttempt(
                    id=uuid.uuid4(),
                    tenant_id=tenant_id,
                    lead_id=lead_id,
                    outbox_event_id=outbox_id,
                    attempt_number=attempt_number,
                    delivery_id=delivery_id,
                    target_url=target_crm_url,
                    http_status=http_status,
                    response_body=response_body,
                    error_message=error_msg,
                    duration_ms=duration_ms,
                )
            )

            lead = (
                await session.execute(
                    select(Lead).where(Lead.id == lead_id, Lead.tenant_id == tenant_id)
                )
            ).scalar_one()
            outbox = (
                await session.execute(
                    select(OutboxEvent).where(
                        OutboxEvent.id == outbox_id, OutboxEvent.tenant_id == tenant_id
                    )
                )
            ).scalar_one()

            if succeeded:
                outbox.status = OutboxStatus.COMPLETED.value
                outbox.dispatched_at = now
                outbox.last_error = None
                lead.status = LeadStatus.DISPATCHED.value
                lead.error_message = None
                logger.info(
                    "CRM dispatch succeeded",
                    extra={
                        "event": "crm_dispatch_succeeded",
                        "delivery_id": delivery_id,
                        "attempt": attempt_number,
                        "http_status": http_status,
                        "duration_ms": duration_ms,
                    },
                )
            elif retryable and attempt_number < max_attempts:
                retry_delay = compute_backoff_delay(
                    attempt_number,
                    settings.CRM_BACKOFF_BASE_SECONDS,
                    settings.CRM_BACKOFF_MAX_SECONDS,
                    settings.CRM_BACKOFF_JITTER_SECONDS,
                )
                outbox.status = OutboxStatus.FAILED.value
                outbox.next_retry_at = now + timedelta(seconds=retry_delay)
                outbox.last_error = error_msg
                lead.status = LeadStatus.DISPATCH_PENDING.value
                lead.error_message = error_msg
                logger.warning(
                    "CRM dispatch failed, scheduling retry",
                    extra={
                        "event": "crm_dispatch_retry",
                        "delivery_id": delivery_id,
                        "attempt": attempt_number,
                        "max_attempts": max_attempts,
                        "http_status": http_status,
                        "delay_seconds": retry_delay,
                        "duration_ms": duration_ms,
                        "error": error_msg,
                    },
                )
            else:
                permanently_failed = True
                outbox.status = OutboxStatus.FAILED_PERMANENT.value
                outbox.last_error = error_msg
                lead.status = LeadStatus.DISPATCH_FAILED.value
                lead.error_message = error_msg
                logger.error(
                    "CRM dispatch failed permanently",
                    extra={
                        "event": "crm_dispatch_failed",
                        "delivery_id": delivery_id,
                        "attempt": attempt_number,
                        "http_status": http_status,
                        "duration_ms": duration_ms,
                        "error": error_msg,
                    },
                )

            outbox.updated_at = now
            lead.updated_at = now
            await session.commit()

        if succeeded:
            return {
                "status": LeadStatus.DISPATCHED.value,
                "delivery_id": delivery_id,
                "http_status": http_status,
                "attempts": attempt_number,
            }

        if permanently_failed:
            await push_to_dlq(
                stage="CRM_DISPATCH",
                tenant_id=tenant_id_str,
                lead_id=lead_id_str,
                correlation_id=effective_corr_id,
                error=error_msg or "CRM dispatch permanently failed",
                payload=payload,
                attempts=attempt_number,
            )
            return {
                "status": LeadStatus.DISPATCH_FAILED.value,
                "delivery_id": delivery_id,
                "http_status": http_status,
                "error": error_msg,
            }

        enqueue_dispatch_crm(
            lead_id_str,
            tenant_id_str,
            effective_corr_id,
            countdown=retry_delay,
        )
        return {
            "status": "retry_scheduled",
            "delivery_id": delivery_id,
            "delay_seconds": retry_delay,
            "attempt": attempt_number,
        }
    finally:
        await worker_engine.dispose()
        reset_log_context(log_tokens)


async def _run_reconcile_pending_events() -> dict[str, int]:
    """Sweep every tenant under strict RLS to recover stale/stuck outbox events and leads."""
    worker_engine, session_factory = create_worker_session_factory()
    recovered_qualify = 0
    recovered_dispatch = 0
    recreated_outbox = 0
    try:
        async with session_factory() as session:
            tenant_ids = list((await session.execute(select(Tenant.id))).scalars().all())

        now = datetime.now(timezone.utc)
        sla_cutoff = now - timedelta(seconds=settings.RECONCILE_SLA_SECONDS)

        for tenant_id in tenant_ids:
            to_qualify: list[tuple[str, str, str]] = []
            to_dispatch: list[tuple[str, str, str]] = []

            async with session_factory() as session:
                await set_tenant_context(session, tenant_id)

                # Find stuck PENDING, due FAILED, or stale PROCESSING outbox rows.
                stale_events_res = await session.execute(
                    select(OutboxEvent)
                    .where(
                        OutboxEvent.tenant_id == tenant_id,
                        or_(
                            and_(
                                OutboxEvent.status == OutboxStatus.PENDING.value,
                                OutboxEvent.updated_at <= sla_cutoff,
                            ),
                            and_(
                                OutboxEvent.status == OutboxStatus.PROCESSING.value,
                                OutboxEvent.updated_at <= sla_cutoff,
                            ),
                            and_(
                                OutboxEvent.status == OutboxStatus.FAILED.value,
                                OutboxEvent.next_retry_at <= now,
                                OutboxEvent.updated_at <= sla_cutoff,
                            ),
                        ),
                    )
                    .order_by(OutboxEvent.updated_at.asc())
                    .limit(settings.RECONCILE_BATCH_SIZE)
                    .with_for_update(skip_locked=True)
                )
                stale_events = stale_events_res.scalars().all()

                for event in stale_events:
                    if event.status == OutboxStatus.PROCESSING.value:
                        event.status = OutboxStatus.PENDING.value
                    event.updated_at = now
                    corr_id = event.correlation_id or str(uuid.uuid4())
                    item = (str(event.lead_id), str(tenant_id), corr_id)
                    if event.event_type == OutboxEventType.LEAD_QUALIFY.value:
                        to_qualify.append(item)
                    elif event.event_type == OutboxEventType.CRM_DISPATCH.value:
                        to_dispatch.append(item)

                # Recover leads stuck in DISPATCH_PENDING past SLA with missing CRM_DISPATCH outbox row.
                stuck_leads_res = await session.execute(
                    select(Lead, QualificationResult)
                    .outerjoin(
                        QualificationResult,
                        and_(
                            QualificationResult.lead_id == Lead.id,
                            QualificationResult.tenant_id == tenant_id,
                        ),
                    )
                    .where(
                        Lead.tenant_id == tenant_id,
                        Lead.status == LeadStatus.DISPATCH_PENDING.value,
                        Lead.updated_at <= sla_cutoff,
                    )
                    .limit(settings.RECONCILE_BATCH_SIZE)
                )
                for lead, qual in stuck_leads_res.all():
                    existing_outbox = (
                        await session.execute(
                            select(OutboxEvent.id).where(
                                OutboxEvent.tenant_id == tenant_id,
                                OutboxEvent.lead_id == lead.id,
                                OutboxEvent.event_type
                                == OutboxEventType.CRM_DISPATCH.value,
                            )
                        )
                    ).scalar_one_or_none()
                    if existing_outbox is None:
                        corr_id = lead.correlation_id or str(uuid.uuid4())
                        delivery_id = f"crm-{lead.id}"
                        payload: dict[str, Any] = {
                            "lead_id": str(lead.id),
                            "external_lead_id": lead.external_lead_id,
                            "tenant_id": str(tenant_id),
                            "name": lead.name,
                            "company": lead.company,
                            "email": lead.email,
                            "message": lead.message,
                            "source_metadata": lead.source_metadata or {},
                        }
                        if qual is not None:
                            payload["qualification"] = {
                                "score": qual.score,
                                "tier": qual.tier,
                                "intent_category": qual.intent_category,
                                "reasoning": qual.reasoning,
                                "model_used": qual.model_used,
                            }
                        await session.execute(
                            pg_insert(OutboxEvent)
                            .values(
                                id=uuid.uuid4(),
                                tenant_id=tenant_id,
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
                            .on_conflict_do_nothing(
                                constraint="uq_outbox_tenant_lead_event"
                            )
                        )
                        recreated_outbox += 1
                        to_dispatch.append((str(lead.id), str(tenant_id), corr_id))

                await session.commit()

            for lead_id_s, tenant_id_s, corr_id in to_qualify:
                enqueue_qualify_lead(lead_id_s, tenant_id_s, corr_id)
                recovered_qualify += 1

            for lead_id_s, tenant_id_s, corr_id in to_dispatch:
                enqueue_dispatch_crm(lead_id_s, tenant_id_s, corr_id)
                recovered_dispatch += 1

        if recovered_qualify or recovered_dispatch or recreated_outbox:
            logger.info(
                "Reconciliation sweep recovered stuck events",
                extra={
                    "event": "reconciliation_sweep_recovered",
                    "recovered_qualify": recovered_qualify,
                    "recovered_dispatch": recovered_dispatch,
                    "recreated_outbox": recreated_outbox,
                },
            )
        return {
            "recovered_qualify": recovered_qualify,
            "recovered_dispatch": recovered_dispatch,
            "recreated_outbox": recreated_outbox,
        }
    finally:
        await worker_engine.dispose()


@celery_app.task(
    bind=True,
    name="app.tasks.qualify_lead_task",
    soft_time_limit=30,
    time_limit=45,
)
def qualify_lead_task(
    self,
    lead_id: str,
    tenant_id: str,
    correlation_id: str | None = None,
) -> dict[str, Any]:
    corr_id = _extract_correlation_id(
        correlation_id, getattr(self.request, "headers", None)
    )
    return asyncio.run(_run_qualify_lead(lead_id, tenant_id, corr_id))


@celery_app.task(
    bind=True,
    name="app.tasks.dispatch_crm_task",
    soft_time_limit=30,
    time_limit=45,
)
def dispatch_crm_task(
    self,
    lead_id: str,
    tenant_id: str,
    correlation_id: str | None = None,
) -> dict[str, Any]:
    corr_id = _extract_correlation_id(
        correlation_id, getattr(self.request, "headers", None)
    )
    return asyncio.run(_run_dispatch_crm(lead_id, tenant_id, corr_id))


@celery_app.task(
    name="app.tasks.reconcile_pending_events",
    soft_time_limit=60,
    time_limit=90,
)
def reconcile_pending_events() -> dict[str, int]:
    return asyncio.run(_run_reconcile_pending_events())
