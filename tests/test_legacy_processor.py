import uuid

import httpx
import pytest
from sqlalchemy import select

from app.db import set_tenant_context
from app.models import Lead, LeadNote, LeadStatus
from app.services.legacy_processor import process_legacy_lead_forward
from tests.conftest import ACME_SLUG, GLOBEX_SLUG


async def test_legacy_processor_tenant_isolation_notes_and_truthful_status(
    db_session_factory,
    seeded_tenants,
):
    """Verify refactored legacy_processor.py fixes cross-tenant leak, MissingGreenlet, and silent failures."""
    acme_id = seeded_tenants[ACME_SLUG].id
    globex_id = seeded_tenants[GLOBEX_SLUG].id
    shared_ext_id = f"legacy-shared-{uuid.uuid4().hex[:10]}"

    # Seed Tenant A lead with a note to verify eager loading avoids MissingGreenlet after commit.
    async with db_session_factory() as session:
        await set_tenant_context(session, acme_id)
        lead_a = Lead(
            id=uuid.uuid4(),
            tenant_id=acme_id,
            external_lead_id=shared_ext_id,
            name="Tenant A Lead",
            company="Acme",
            email="a@acme.example",
            message="Original message",
            status=LeadStatus.INGESTED.value,
        )
        session.add(lead_a)
        await session.flush()
        session.add(
            LeadNote(
                id=uuid.uuid4(),
                tenant_id=acme_id,
                lead_id=lead_a.id,
                content="Important SDR discovery note",
            )
        )
        await session.commit()
        lead_a_id = lead_a.id

    seen_requests: list[tuple[dict[str, str], dict]] = []

    def _mock_crm_handler(request: httpx.Request) -> httpx.Response:
        import json

        seen_requests.append((dict(request.headers), json.loads(request.content)))
        if len(seen_requests) == 1:
            return httpx.Response(503, json={"error": "temporary_outage"})
        return httpx.Response(200, json={"status": "synced", "crm_record_id": "crm_ok"})

    transport = httpx.MockTransport(_mock_crm_handler)
    async with httpx.AsyncClient(transport=transport) as mock_http:
        # Attempt 1 for Tenant A: CRM returns 503 -> forwarded MUST be False (not silently True!)
        async with db_session_factory() as session:
            result_a = await process_legacy_lead_forward(
                session=session,
                tenant_id=acme_id,
                raw_payload={
                    "external_lead_id": shared_ext_id,
                    "name": "Tenant A Updated",
                    "company": "Acme",
                    "email": "a@acme.example",
                    "message": "Updated msg",
                },
                correlation_id="legacy-corr-1",
                http_client=mock_http,
            )

        assert result_a["lead_id"] == str(lead_a_id)
        assert result_a["forwarded"] is False
        assert result_a["crm_status_code"] == 503
        assert result_a["error"] is not None

        # Verify X-Delivery-ID, X-Correlation-ID, and eager-loaded notes were sent!
        headers_a, body_a = seen_requests[0]
        assert headers_a["x-delivery-id"] == f"crm-{lead_a_id}"
        assert headers_a["x-correlation-id"] == "legacy-corr-1"
        assert body_a["notes"] == ["Important SDR discovery note"]

        # Attempt 2 for Tenant B with the SAME external_lead_id MUST create a distinct row
        # and NEVER overwrite Tenant A's lead!
        async with db_session_factory() as session:
            result_b = await process_legacy_lead_forward(
                session=session,
                tenant_id=globex_id,
                raw_payload={
                    "external_lead_id": shared_ext_id,
                    "name": "Tenant B Lead",
                    "company": "Globex",
                    "email": "b@globex.example",
                    "message": "Globex msg",
                },
                correlation_id="legacy-corr-2",
                http_client=mock_http,
            )

    assert result_b["lead_id"] != str(lead_a_id)
    assert result_b["forwarded"] is True
    assert result_b["crm_status_code"] == 200

    # Verify Tenant A's record was untouched by Tenant B!
    async with db_session_factory() as session:
        await set_tenant_context(session, acme_id)
        refreshed_a = (
            await session.execute(select(Lead).where(Lead.id == lead_a_id))
        ).scalar_one()
        assert refreshed_a.name == "Tenant A Updated"
        assert refreshed_a.email == "a@acme.example"
        assert refreshed_a.status == LeadStatus.DISPATCH_FAILED.value


async def test_legacy_processor_rejects_none_fields(
    db_session_factory,
    seeded_tenants,
):
    acme_id = seeded_tenants[ACME_SLUG].id
    async with db_session_factory() as session:
        with pytest.raises(ValueError):
            await process_legacy_lead_forward(
                session=session,
                tenant_id=acme_id,
                raw_payload={"external_lead_id": None, "email": None},
            )
