"""Initial multi-tenant schema, RLS policies, app role, and seed tenants.

Revision ID: 0001_initial_schema
Revises:
Create Date: 2026-12-29 00:00:00.000000
"""

import re
from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

from app.config import settings

# revision identifiers, used by Alembic.
revision: str = "0001_initial_schema"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

RLS_TABLES = (
    "leads",
    "lead_notes",
    "qualification_results",
    "outbox_events",
    "delivery_attempts",
)

SEED_TENANTS = (
    (
        "11111111-1111-4111-8111-111111111111",
        "acme-corp",
        "Acme Corp",
        "acme-webhook-secret-local",
    ),
    (
        "22222222-2222-4222-8222-222222222222",
        "globex-inc",
        "Globex Inc",
        "globex-webhook-secret-local",
    ),
)


def _safe_identifier(name: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(f"Unsafe SQL identifier: {name!r}")
    return name


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def upgrade() -> None:
    app_role = _safe_identifier(settings.APP_DB_USER)
    app_password = _sql_literal(settings.APP_DB_PASSWORD)

    op.execute(
        f"""
        DO $$
        BEGIN
            IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = {_sql_literal(app_role)}) THEN
                EXECUTE 'CREATE ROLE {app_role} LOGIN PASSWORD ' || quote_literal({app_password}) || ' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS';
            ELSE
                EXECUTE 'ALTER ROLE {app_role} LOGIN PASSWORD ' || quote_literal({app_password}) || ' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS';
            END IF;
        END
        $$;
        """
    )

    op.create_table(
        "tenants",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("slug", sa.String(length=100), nullable=False, unique=True),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("webhook_secret", sa.String(length=255), nullable=False),
        sa.Column("crm_webhook_url", sa.String(length=500), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
    )

    op.create_table(
        "leads",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "tenant_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("tenants.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("external_lead_id", sa.String(length=255), nullable=False),
        sa.Column("idempotency_key", sa.String(length=255), nullable=True),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("company", sa.String(length=255), nullable=False, server_default=""),
        sa.Column("email", sa.String(length=255), nullable=False),
        sa.Column("message", sa.Text(), nullable=False, server_default=""),
        sa.Column(
            "source_metadata",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column(
            "raw_payload",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column("correlation_id", sa.String(length=128), nullable=True),
        sa.Column(
            "status", sa.String(length=50), nullable=False, server_default="INGESTED"
        ),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.UniqueConstraint(
            "tenant_id", "external_lead_id", name="uq_leads_tenant_external_id"
        ),
    )
    op.create_index(
        "uq_leads_tenant_idempotency_key",
        "leads",
        ["tenant_id", "idempotency_key"],
        unique=True,
        postgresql_where=sa.text("idempotency_key IS NOT NULL"),
    )
    op.create_index(
        "ix_leads_tenant_status_created",
        "leads",
        ["tenant_id", "status", "created_at"],
    )
    op.create_index(
        "ix_leads_tenant_created_id",
        "leads",
        ["tenant_id", "created_at", "id"],
    )

    op.create_table(
        "lead_notes",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "tenant_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("tenants.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "lead_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("leads.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("content", sa.Text(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
    )
    op.create_index(
        "ix_lead_notes_tenant_lead", "lead_notes", ["tenant_id", "lead_id"]
    )

    op.create_table(
        "qualification_results",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "tenant_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("tenants.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "lead_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("leads.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("score", sa.Integer(), nullable=False),
        sa.Column("tier", sa.String(length=16), nullable=False),
        sa.Column("intent_category", sa.String(length=128), nullable=False),
        sa.Column("reasoning", sa.String(length=250), nullable=False),
        sa.Column("model_used", sa.String(length=128), nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("raw_response", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.UniqueConstraint("lead_id", name="uq_qualification_results_lead_id"),
        sa.CheckConstraint(
            "score >= 0 AND score <= 100",
            name="ck_qualification_results_score_range",
        ),
        sa.CheckConstraint(
            "tier IN ('HOT', 'WARM', 'COLD')",
            name="ck_qualification_results_tier_enum",
        ),
    )
    op.create_index(
        "ix_qualification_results_tenant_tier",
        "qualification_results",
        ["tenant_id", "tier"],
    )

    op.create_table(
        "outbox_events",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "tenant_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("tenants.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "lead_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("leads.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("event_type", sa.String(length=64), nullable=False),
        sa.Column("delivery_id", sa.String(length=128), nullable=False),
        sa.Column(
            "payload",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column(
            "status", sa.String(length=32), nullable=False, server_default="PENDING"
        ),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("max_attempts", sa.Integer(), nullable=False, server_default="5"),
        sa.Column(
            "next_retry_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("correlation_id", sa.String(length=128), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("dispatched_at", sa.DateTime(timezone=True), nullable=True),
        sa.UniqueConstraint(
            "tenant_id",
            "lead_id",
            "event_type",
            name="uq_outbox_tenant_lead_event",
        ),
    )
    op.create_index(
        "ix_outbox_status_next_retry", "outbox_events", ["status", "next_retry_at"]
    )
    op.create_index(
        "ix_outbox_tenant_status", "outbox_events", ["tenant_id", "status", "updated_at"]
    )

    op.create_table(
        "delivery_attempts",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "tenant_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("tenants.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "lead_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("leads.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "outbox_event_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("outbox_events.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("attempt_number", sa.Integer(), nullable=False),
        sa.Column("delivery_id", sa.String(length=128), nullable=False),
        sa.Column("target_url", sa.String(length=500), nullable=False),
        sa.Column("http_status", sa.Integer(), nullable=True),
        sa.Column("response_body", sa.Text(), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("duration_ms", sa.Integer(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
    )
    op.create_index(
        "ix_delivery_attempts_tenant_lead",
        "delivery_attempts",
        ["tenant_id", "lead_id"],
    )
    op.create_index(
        "ix_delivery_attempts_outbox_event",
        "delivery_attempts",
        ["outbox_event_id"],
    )

    # Enable and force PostgreSQL Row-Level Security on every tenant-owned table.
    for table_name in RLS_TABLES:
        op.execute(f"ALTER TABLE {table_name} ENABLE ROW LEVEL SECURITY")
        op.execute(f"ALTER TABLE {table_name} FORCE ROW LEVEL SECURITY")
        op.execute(
            f"""
            CREATE POLICY {table_name}_tenant_isolation ON {table_name}
            USING (
                tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid
            )
            WITH CHECK (
                tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid
            )
            """
        )

    # Grant least-privilege runtime access to the non-superuser app role.
    op.execute(f"GRANT USAGE ON SCHEMA public TO {app_role}")
    op.execute(f"GRANT SELECT ON TABLE tenants TO {app_role}")
    for table_name in RLS_TABLES:
        op.execute(
            f"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE {table_name} TO {app_role}"
        )

    # Idempotently seed local demo tenants for zero-touch boot and evaluation.
    mock_crm_url = _sql_literal(settings.MOCK_CRM_URL)
    for tenant_id, slug, name, secret in SEED_TENANTS:
        op.execute(
            f"""
            INSERT INTO tenants (id, slug, name, webhook_secret, crm_webhook_url)
            VALUES (
                {_sql_literal(tenant_id)}::uuid,
                {_sql_literal(slug)},
                {_sql_literal(name)},
                {_sql_literal(secret)},
                {mock_crm_url}
            )
            ON CONFLICT (slug) DO NOTHING
            """
        )


def downgrade() -> None:
    app_role = _safe_identifier(settings.APP_DB_USER)

    for table_name in reversed(RLS_TABLES):
        op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_isolation ON {table_name}")
        op.execute(f"REVOKE ALL ON TABLE {table_name} FROM {app_role}")

    op.execute(f"REVOKE ALL ON TABLE tenants FROM {app_role}")

    op.drop_table("delivery_attempts")
    op.drop_table("outbox_events")
    op.drop_table("qualification_results")
    op.drop_table("lead_notes")
    op.drop_table("leads")
    op.drop_table("tenants")
