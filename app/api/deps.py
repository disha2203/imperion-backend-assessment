from collections.abc import AsyncGenerator

from fastapi import Depends, Header, HTTPException, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_db, set_tenant_context
from app.logging_config import bind_log_context, reset_log_context
from app.models import Tenant
from app.security import verify_tenant_secret


def _extract_bearer_token(authorization: str | None) -> str | None:
    if not authorization:
        return None
    parts = authorization.strip().split(" ", 1)
    if len(parts) == 2 and parts[0].lower() == "bearer":
        return parts[1].strip()
    return None


async def get_authenticated_tenant(
    x_tenant_slug: str | None = Header(default=None, alias="X-Tenant-Slug"),
    x_tenant_secret: str | None = Header(default=None, alias="X-Tenant-Secret"),
    authorization: str | None = Header(default=None, alias="Authorization"),
    session: AsyncSession = Depends(get_db),
) -> Tenant:
    """Authenticate a tenant read/replay request using X-Tenant-Slug and secret (constant-time)."""
    if not x_tenant_slug or not x_tenant_slug.strip():
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing X-Tenant-Slug header",
        )

    provided_secret = x_tenant_secret or _extract_bearer_token(authorization)
    if not provided_secret:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing tenant API secret",
        )

    result = await session.execute(
        select(Tenant).where(Tenant.slug == x_tenant_slug.strip())
    )
    tenant = result.scalar_one_or_none()
    if tenant is None or not verify_tenant_secret(
        provided_secret, tenant.webhook_secret
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid tenant credentials",
        )

    return tenant


async def get_tenant_session(
    tenant: Tenant = Depends(get_authenticated_tenant),
    session: AsyncSession = Depends(get_db),
) -> AsyncGenerator[AsyncSession, None]:
    """Yield an AsyncSession already scoped to the authenticated tenant via PostgreSQL RLS."""
    tokens = bind_log_context(tenant_id=str(tenant.id))
    try:
        await set_tenant_context(session, tenant.id)
        yield session
    finally:
        reset_log_context(tokens)
