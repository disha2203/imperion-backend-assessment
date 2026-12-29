import asyncio
import json
import time
import uuid
from collections.abc import AsyncGenerator
from typing import Any

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import select

from app.config import settings
from app.db import create_worker_session_factory, set_tenant_context
from app.models import Tenant
from app.security import compute_hmac_signature

ACME_SLUG = "acme-corp"
ACME_SECRET = "acme-webhook-secret-local"
GLOBEX_SLUG = "globex-inc"
GLOBEX_SECRET = "globex-webhook-secret-local"


def sign_payload(payload: dict[str, Any], secret: str) -> tuple[bytes, str]:
    raw_body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    signature = compute_hmac_signature(raw_body, secret)
    return raw_body, signature


def tenant_auth_headers(slug: str, secret: str) -> dict[str, str]:
    return {
        "X-Tenant-Slug": slug,
        "X-Tenant-Secret": secret,
    }


def make_lead_payload(
    external_lead_id: str | None = None,
    message: str = "Looking for enterprise pricing and onboarding next week.",
    **overrides: Any,
) -> dict[str, Any]:
    data: dict[str, Any] = {
        "external_lead_id": external_lead_id or f"ext-{uuid.uuid4().hex[:12]}",
        "name": "Ada Lovelace",
        "company": "Analytical Engines Ltd",
        "email": "ada@analytical.example",
        "message": message,
        "source_metadata": {"source": "website", "campaign": "q4_enterprise"},
    }
    data.update(overrides)
    return data


async def wait_for_lead_status(
    client: httpx.AsyncClient,
    slug: str,
    secret: str,
    lead_id: str,
    target_statuses: set[str],
    timeout_seconds: float = 25.0,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_seconds
    last_body: dict[str, Any] | None = None
    while time.monotonic() < deadline:
        res = await client.get(
            f"/v1/leads/{lead_id}",
            headers=tenant_auth_headers(slug, secret),
        )
        if res.status_code == 200:
            body = res.json()
            last_body = body
            if body["status"] in target_statuses:
                return body
        await asyncio.sleep(0.25)
    raise AssertionError(
        f"Lead {lead_id} did not reach {target_statuses} within {timeout_seconds}s. "
        f"Last state: {last_body}"
    )


@pytest_asyncio.fixture
async def api_client() -> AsyncGenerator[httpx.AsyncClient, None]:
    async with httpx.AsyncClient(
        base_url=settings.API_BASE_URL,
        timeout=15.0,
    ) as client:
        yield client


@pytest_asyncio.fixture
async def db_session_factory():
    engine, factory = create_worker_session_factory()
    try:
        yield factory
    finally:
        await engine.dispose()


@pytest.fixture
async def seeded_tenants(db_session_factory) -> dict[str, Tenant]:
    async with db_session_factory() as session:
        result = await session.execute(
            select(Tenant).where(Tenant.slug.in_([ACME_SLUG, GLOBEX_SLUG]))
        )
        tenants = {t.slug: t for t in result.scalars().all()}
    assert ACME_SLUG in tenants and GLOBEX_SLUG in tenants
    return tenants
