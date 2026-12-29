import asyncio
import json
import time
import uuid
from datetime import datetime, timedelta, timezone

import httpx
import pytest
import redis.asyncio as aioredis
from sqlalchemy import func, select, text
from sqlalchemy.exc import ProgrammingError

from app.config import settings
from app.db import set_tenant_context
from app.models import (
    DeliveryAttempt,
    Lead,
    LeadStatus,
    OutboxEvent,
    OutboxEventType,
    OutboxStatus,
    QualificationResult,
)
from app.tasks import _run_reconcile_pending_events
from tests.conftest import (
    ACME_SECRET,
    ACME_SLUG,
    GLOBEX_SECRET,
    GLOBEX_SLUG,
    make_lead_payload,
    sign_payload,
    tenant_auth_headers,
    wait_for_lead_status,
)


async def test_health_ready_checks_all_dependencies(api_client: httpx.AsyncClient):
    liveness = await api_client.get("/health")
    assert liveness.status_code == 200
    assert liveness.json()["status"] == "ok"

    readiness = await api_client.get("/health/ready")
    assert readiness.status_code == 200
    body = readiness.json()
    assert body["status"] == "ready"
    assert body["checks"]["postgres"]["ok"] is True
    assert body["checks"]["redis"]["ok"] is True
    assert body["checks"]["celery"]["ok"] is True


async def test_webhook_signature_verification_and_correlation_id(
    api_client: httpx.AsyncClient,
):
    payload = make_lead_payload()
    raw_body, valid_sig = sign_payload(payload, ACME_SECRET)

    # Missing signature -> 401
    res_missing = await api_client.post(
        f"/v1/webhooks/{ACME_SLUG}/leads",
        content=raw_body,
        headers={"Content-Type": "application/json"},
    )
    assert res_missing.status_code == 401

    # Invalid signature -> 401
    res_invalid = await api_client.post(
        f"/v1/webhooks/{ACME_SLUG}/leads",
        content=raw_body,
        headers={
            "Content-Type": "application/json",
            "X-Imperion-Signature": "deadbeef" * 8,
        },
    )
    assert res_invalid.status_code == 401

    # Unknown tenant -> 404
    res_unknown = await api_client.post(
        "/v1/webhooks/nonexistent-tenant/leads",
        content=raw_body,
        headers={
            "Content-Type": "application/json",
            "X-Imperion-Signature": valid_sig,
        },
    )
    assert res_unknown.status_code == 404

    # Valid signature with sha256= prefix + correlation ID -> 202
    corr_id = f"corr-{uuid.uuid4().hex}"
    res_valid = await api_client.post(
        f"/v1/webhooks/{ACME_SLUG}/leads",
        content=raw_body,
        headers={
            "Content-Type": "application/json",
            "X-Imperion-Signature": f"sha256={valid_sig}",
            "X-Idempotency-Key": f"idem-{uuid.uuid4().hex}",
            "X-Correlation-ID": corr_id,
        },
    )
    assert res_valid.status_code == 202
    assert res_valid.headers["X-Correlation-ID"] == corr_id
    body = res_valid.json()
    assert body["duplicate"] is False
    assert body["correlation_id"] == corr_id


async def test_concurrency_burst_single_lead_llm_and_crm(
    api_client: httpx.AsyncClient,
    db_session_factory,
    seeded_tenants,
):
    """Fire 30 parallel identical webhooks and verify 1 lead row, 1 LLM result, and 1 CRM sync."""
    acme_id = seeded_tenants[ACME_SLUG].id
    ext_id = f"burst-{uuid.uuid4().hex[:12]}"
    idem_key = f"idem-burst-{uuid.uuid4().hex[:12]}"
    payload = make_lead_payload(external_lead_id=ext_id)
    raw_body, sig = sign_payload(payload, ACME_SECRET)

    mock_stats_url = settings.MOCK_CRM_URL.rsplit("/", 1)[0] + "/stats"
    async with httpx.AsyncClient(timeout=5.0) as mock_client:
        stats_before = (await mock_client.get(mock_stats_url)).json()

    headers = {
        "Content-Type": "application/json",
        "X-Imperion-Signature": sig,
        "X-Idempotency-Key": idem_key,
        "X-Correlation-ID": f"burst-corr-{uuid.uuid4().hex[:8]}",
    }

    async def _send_one():
        return await api_client.post(
            f"/v1/webhooks/{ACME_SLUG}/leads",
            content=raw_body,
            headers=headers,
        )

    responses = await asyncio.gather(*[_send_one() for _ in range(30)])
    status_codes = [r.status_code for r in responses]
    assert all(code in {200, 202} for code in status_codes), status_codes
    assert status_codes.count(202) == 1, status_codes
    assert status_codes.count(200) == 29, status_codes

    lead_ids = {r.json()["lead_id"] for r in responses}
    assert len(lead_ids) == 1
    lead_id = next(iter(lead_ids))

    # Wait for async Celery qualification + CRM retry sequence (503 -> 503 -> 200)
    lead_detail = await wait_for_lead_status(
        api_client,
        ACME_SLUG,
        ACME_SECRET,
        lead_id,
        {LeadStatus.DISPATCHED.value},
        timeout_seconds=25.0,
    )
    assert lead_detail["qualification_result"] is not None
    qual = lead_detail["qualification_result"]
    assert 0 <= qual["score"] <= 100
    assert qual["tier"] in {"HOT", "WARM", "COLD"}
    assert len(qual["reasoning"]) <= 250

    async with db_session_factory() as session:
        await set_tenant_context(session, acme_id)
        lead_count = (
            await session.execute(
                select(func.count(Lead.id)).where(
                    Lead.tenant_id == acme_id, Lead.external_lead_id == ext_id
                )
            )
        ).scalar_one()
        qual_count = (
            await session.execute(
                select(func.count(QualificationResult.id)).where(
                    QualificationResult.lead_id == uuid.UUID(lead_id)
                )
            )
        ).scalar_one()
        outbox_rows = (
            await session.execute(
                select(OutboxEvent).where(OutboxEvent.lead_id == uuid.UUID(lead_id))
            )
        ).scalars().all()
        attempts = (
            await session.execute(
                select(DeliveryAttempt)
                .where(DeliveryAttempt.lead_id == uuid.UUID(lead_id))
                .order_by(DeliveryAttempt.attempt_number.asc())
            )
        ).scalars().all()

    assert lead_count == 1
    assert qual_count == 1
    by_type = {row.event_type: row for row in outbox_rows}
    assert set(by_type.keys()) == {
        OutboxEventType.LEAD_QUALIFY.value,
        OutboxEventType.CRM_DISPATCH.value,
    }
    assert by_type[OutboxEventType.LEAD_QUALIFY.value].status == OutboxStatus.COMPLETED.value
    assert by_type[OutboxEventType.CRM_DISPATCH.value].status == OutboxStatus.COMPLETED.value

    # Mock CRM returns 503, 503, 200 -> exactly 3 attempts with identical X-Delivery-ID.
    assert [a.http_status for a in attempts] == [503, 503, 200]
    assert len({a.delivery_id for a in attempts}) == 1

    async with httpx.AsyncClient(timeout=5.0) as mock_client:
        stats_after = (await mock_client.get(mock_stats_url)).json()
    assert stats_after["duplicate_conflicts"] == stats_before["duplicate_conflicts"]


async def test_cross_tenant_isolation_and_rls(
    api_client: httpx.AsyncClient,
    db_session_factory,
    seeded_tenants,
):
    """Verify API tenant isolation (404 cross-tenant) AND raw PostgreSQL RLS enforcement."""
    acme_id = seeded_tenants[ACME_SLUG].id
    globex_id = seeded_tenants[GLOBEX_SLUG].id

    # Same external_lead_id under TWO different tenants must both succeed independently!
    shared_ext_id = f"shared-{uuid.uuid4().hex[:12]}"
    payload_a = make_lead_payload(external_lead_id=shared_ext_id, company="Acme Client")
    payload_b = make_lead_payload(external_lead_id=shared_ext_id, company="Globex Client")

    raw_a, sig_a = sign_payload(payload_a, ACME_SECRET)
    raw_b, sig_b = sign_payload(payload_b, GLOBEX_SECRET)

    res_a = await api_client.post(
        f"/v1/webhooks/{ACME_SLUG}/leads",
        content=raw_a,
        headers={
            "Content-Type": "application/json",
            "X-Imperion-Signature": sig_a,
            "X-Idempotency-Key": f"idem-a-{uuid.uuid4().hex[:8]}",
        },
    )
    res_b = await api_client.post(
        f"/v1/webhooks/{GLOBEX_SLUG}/leads",
        content=raw_b,
        headers={
            "Content-Type": "application/json",
            "X-Imperion-Signature": sig_b,
            "X-Idempotency-Key": f"idem-b-{uuid.uuid4().hex[:8]}",
        },
    )
    assert res_a.status_code == 202
    assert res_b.status_code == 202
    lead_a_id = res_a.json()["lead_id"]
    lead_b_id = res_b.json()["lead_id"]
    assert lead_a_id != lead_b_id

    await wait_for_lead_status(
        api_client, ACME_SLUG, ACME_SECRET, lead_a_id, {LeadStatus.DISPATCHED.value}
    )
    await wait_for_lead_status(
        api_client, GLOBEX_SLUG, GLOBEX_SECRET, lead_b_id, {LeadStatus.DISPATCHED.value}
    )

    # Tenant A listing contains Lead A and never Lead B
    list_a = await api_client.get(
        "/v1/leads",
        params={"status": "DISPATCHED", "tier": "HOT", "limit": 50, "offset": 0},
        headers=tenant_auth_headers(ACME_SLUG, ACME_SECRET),
    )
    assert list_a.status_code == 200
    a_ids = {item["id"] for item in list_a.json()["items"]}
    assert lead_a_id in a_ids
    assert lead_b_id not in a_ids

    # Cross-tenant GET & REPLAY must return 404 (no existence leakage)
    cross_get = await api_client.get(
        f"/v1/leads/{lead_b_id}",
        headers=tenant_auth_headers(ACME_SLUG, ACME_SECRET),
    )
    assert cross_get.status_code == 404

    cross_replay = await api_client.post(
        f"/v1/leads/{lead_b_id}/replay",
        headers=tenant_auth_headers(ACME_SLUG, ACME_SECRET),
    )
    assert cross_replay.status_code == 404

    reverse_get = await api_client.get(
        f"/v1/leads/{lead_a_id}",
        headers=tenant_auth_headers(GLOBEX_SLUG, GLOBEX_SECRET),
    )
    assert reverse_get.status_code == 404

    # Invalid API secret -> 401
    bad_auth = await api_client.get(
        "/v1/leads",
        headers=tenant_auth_headers(ACME_SLUG, "wrong-secret"),
    )
    assert bad_auth.status_code == 401

    # Direct raw PostgreSQL query WITHOUT app.current_tenant_id MUST return 0 rows!
    async with db_session_factory() as raw_session:
        for table_name in (
            "leads",
            "lead_notes",
            "qualification_results",
            "outbox_events",
            "delivery_attempts",
        ):
            count = (
                await raw_session.execute(text(f"SELECT count(*) FROM {table_name}"))
            ).scalar_one()
            assert count == 0, f"RLS failed to block raw query on {table_name}: {count}"

    # Scoped to Tenant A, attempting to INSERT a Lead belonging to Tenant B must fail RLS WITH CHECK!
    async with db_session_factory() as scoped_session:
        await set_tenant_context(scoped_session, acme_id)
        scoped_session.add(
            Lead(
                id=uuid.uuid4(),
                tenant_id=globex_id,
                external_lead_id=f"rls-attack-{uuid.uuid4().hex[:8]}",
                name="Mallory",
                company="Evil Corp",
                email="mallory@evil.example",
                message="Cross-tenant write attempt",
            )
        )
        with pytest.raises(ProgrammingError):
            await scoped_session.flush()
        await scoped_session.rollback()


async def test_malformed_llm_json_triggers_self_correction_and_dlq(
    api_client: httpx.AsyncClient,
    db_session_factory,
    seeded_tenants,
):
    """Malformed LLM JSON exhausts bounded self-correction (max 2 retries) and routes to DLQ."""
    acme_id = seeded_tenants[ACME_SLUG].id
    payload = make_lead_payload(
        message="Please send pricing TRIGGER_MALFORMED_JSON immediately"
    )
    raw_body, sig = sign_payload(payload, ACME_SECRET)

    res = await api_client.post(
        f"/v1/webhooks/{ACME_SLUG}/leads",
        content=raw_body,
        headers={
            "Content-Type": "application/json",
            "X-Imperion-Signature": sig,
            "X-Idempotency-Key": f"idem-malformed-{uuid.uuid4().hex[:8]}",
        },
    )
    assert res.status_code == 202
    lead_id = res.json()["lead_id"]

    lead_detail = await wait_for_lead_status(
        api_client,
        ACME_SLUG,
        ACME_SECRET,
        lead_id,
        {LeadStatus.FAILED_PERMANENT.value},
        timeout_seconds=20.0,
    )
    assert lead_detail["qualification_result"] is None
    assert "3 attempts" in (lead_detail["error_message"] or "")
    assert "self-correction" in (lead_detail["error_message"] or "")

    async with db_session_factory() as session:
        await set_tenant_context(session, acme_id)
        outbox_rows = (
            await session.execute(
                select(OutboxEvent).where(OutboxEvent.lead_id == uuid.UUID(lead_id))
            )
        ).scalars().all()
    assert len(outbox_rows) == 1
    assert outbox_rows[0].event_type == OutboxEventType.LEAD_QUALIFY.value
    assert outbox_rows[0].status == OutboxStatus.FAILED_PERMANENT.value

    # Verify Redis DLQ contains the poisoned event diagnostics.
    redis_client = aioredis.from_url(settings.REDIS_URL, decode_responses=True)
    try:
        entries = await redis_client.lrange(settings.DLQ_REDIS_KEY, 0, -1)
    finally:
        await redis_client.aclose()

    parsed = [json.loads(entry) for entry in entries]
    matching = [
        e for e in parsed if e["lead_id"] == lead_id and e["stage"] == "LLM_QUALIFICATION"
    ]
    assert len(matching) == 1
    assert matching[0]["attempts"] == 3


async def test_reconciliation_sweep_recovers_stuck_dispatch_pending_lead(
    api_client: httpx.AsyncClient,
    db_session_factory,
    seeded_tenants,
):
    """Simulate a lead stuck in DISPATCH_PENDING past SLA and verify Beat reconciliation recovers it."""
    acme_id = seeded_tenants[ACME_SLUG].id
    lead_uuid = uuid.uuid4()
    delivery_id = f"crm-{lead_uuid}"
    stale_time = datetime.now(timezone.utc) - timedelta(
        seconds=settings.RECONCILE_SLA_SECONDS + 30
    )

    async with db_session_factory() as session:
        await set_tenant_context(session, acme_id)
        session.add(
            Lead(
                id=lead_uuid,
                tenant_id=acme_id,
                external_lead_id=f"reconcile-{uuid.uuid4().hex[:10]}",
                name="Grace Hopper",
                company="Compilers Inc",
                email="grace@compilers.example",
                message="Need CRM sync recovery test.",
                status=LeadStatus.DISPATCH_PENDING.value,
                correlation_id=f"corr-rec-{uuid.uuid4().hex[:8]}",
                created_at=stale_time,
                updated_at=stale_time,
            )
        )
        session.add(
            QualificationResult(
                id=uuid.uuid4(),
                tenant_id=acme_id,
                lead_id=lead_uuid,
                score=91,
                tier="HOT",
                intent_category="enterprise_upgrade",
                reasoning="Strong buyer intent verified prior to simulated crash.",
                model_used="mock-llm",
                attempts=1,
            )
        )
        session.add(
            OutboxEvent(
                id=uuid.uuid4(),
                tenant_id=acme_id,
                lead_id=lead_uuid,
                event_type=OutboxEventType.CRM_DISPATCH.value,
                delivery_id=delivery_id,
                payload={
                    "lead_id": str(lead_uuid),
                    "tenant_id": str(acme_id),
                    "email": "grace@compilers.example",
                    "qualification": {"score": 91, "tier": "HOT"},
                },
                status=OutboxStatus.PENDING.value,
                attempts=0,
                max_attempts=settings.CRM_MAX_RETRIES,
                next_retry_at=stale_time,
                created_at=stale_time,
                updated_at=stale_time,
            )
        )
        await session.commit()

    # Trigger reconciliation sweep (same coroutine executed by Celery Beat)
    result = await _run_reconcile_pending_events()
    assert result["recovered_dispatch"] >= 1

    # Wait for live Celery worker to pick up the recovered event & retry mock CRM 503->503->200
    lead_detail = await wait_for_lead_status(
        api_client,
        ACME_SLUG,
        ACME_SECRET,
        str(lead_uuid),
        {LeadStatus.DISPATCHED.value},
        timeout_seconds=25.0,
    )
    assert lead_detail["status"] == LeadStatus.DISPATCHED.value
    assert [a["http_status"] for a in lead_detail["delivery_attempts"]] == [503, 503, 200]


async def test_manual_replay_recovers_dispatch_failed_lead(
    api_client: httpx.AsyncClient,
    db_session_factory,
    seeded_tenants,
):
    """POST /v1/leads/{id}/replay recovers a DISPATCH_FAILED lead and blocks replay after DISPATCHED."""
    acme_id = seeded_tenants[ACME_SLUG].id
    lead_uuid = uuid.uuid4()
    delivery_id = f"crm-{lead_uuid}"

    async with db_session_factory() as session:
        await set_tenant_context(session, acme_id)
        session.add(
            Lead(
                id=lead_uuid,
                tenant_id=acme_id,
                external_lead_id=f"replay-{uuid.uuid4().hex[:10]}",
                name="Katherine Johnson",
                company="Orbital Systems",
                email="katherine@orbital.example",
                message="Replay after CRM outage.",
                status=LeadStatus.DISPATCH_FAILED.value,
                error_message="Simulated CRM outage",
            )
        )
        session.add(
            QualificationResult(
                id=uuid.uuid4(),
                tenant_id=acme_id,
                lead_id=lead_uuid,
                score=88,
                tier="HOT",
                intent_category="high_intent_demo",
                reasoning="Executive sponsor evaluating platform.",
                model_used="mock-llm",
                attempts=1,
            )
        )
        session.add(
            OutboxEvent(
                id=uuid.uuid4(),
                tenant_id=acme_id,
                lead_id=lead_uuid,
                event_type=OutboxEventType.CRM_DISPATCH.value,
                delivery_id=delivery_id,
                payload={
                    "lead_id": str(lead_uuid),
                    "tenant_id": str(acme_id),
                    "email": "katherine@orbital.example",
                },
                status=OutboxStatus.FAILED_PERMANENT.value,
                attempts=5,
                max_attempts=settings.CRM_MAX_RETRIES,
                last_error="Simulated CRM outage",
            )
        )
        await session.commit()

    replay_res = await api_client.post(
        f"/v1/leads/{lead_uuid}/replay",
        headers=tenant_auth_headers(ACME_SLUG, ACME_SECRET),
    )
    assert replay_res.status_code == 202
    assert replay_res.json()["delivery_id"] == delivery_id

    await wait_for_lead_status(
        api_client,
        ACME_SLUG,
        ACME_SECRET,
        str(lead_uuid),
        {LeadStatus.DISPATCHED.value},
        timeout_seconds=25.0,
    )

    # Second replay after DISPATCHED must return 409 Conflict (prevent duplicate CRM writes).
    replay_again = await api_client.post(
        f"/v1/leads/{lead_uuid}/replay",
        headers=tenant_auth_headers(ACME_SLUG, ACME_SECRET),
    )
    assert replay_again.status_code == 409
