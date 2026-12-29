# Architecture & Engineering Design

## 1. System Overview

This service is a **multi-tenant event ingestion, AI lead qualification, and dual-write CRM sync engine** designed for bursty webhook traffic, unreliable upstream LLMs, and transiently unavailable downstream CRMs.

```mermaid
flowchart LR
    Client["External Webhook Client"] -->|"POST /v1/webhooks/{slug}/leads\nX-Imperion-Signature\nX-Idempotency-Key\nX-Correlation-ID"| API["FastAPI Edge (api)"]
    API -->|"1. Verify HMAC (constant-time)\n2. SET LOCAL app.current_tenant_id\n3. Atomic INSERT ON CONFLICT\n4. Write LEAD_QUALIFY outbox row"| PG[("PostgreSQL 15\n(FORCE RLS, NOBYPASSRLS)")]
    API -->|"5. Enqueue after commit"| Redis[("Redis 7\nBroker / Backend / DLQ")]
    API -->|"202 Accepted / 200 Duplicate"| Client

    Redis -->|"queue: qualification"| WQual["Celery Worker\nqualify_lead_task"]
    WQual -->|"FOR UPDATE SKIP LOCKED"| PG
    WQual -->|"Structured JSON +\nbackoff + max 2 self-corrections"| LLM["Mock LLM / OpenAI"]
    WQual -->|"On permanent malformed JSON"| DLQ[("Redis DLQ\nimperion:dlq")]
    WQual -->|"Atomic commit:\nqualification_results +\nCRM_DISPATCH outbox row"| PG
    WQual -->|"Enqueue after commit"| Redis

    Redis -->|"queue: dispatch"| WDisp["Celery Worker\ndispatch_crm_task"]
    WDisp -->|"FOR UPDATE SKIP LOCKED"| PG
    WDisp -->|"POST + X-Delivery-ID\n+ X-Correlation-ID"| CRM["Downstream Mock CRM\n(503 -> 503 -> 200)"]
    WDisp -->|"Record delivery_attempts\n& update state machine"| PG

    Beat["Celery Beat\nreconcile_pending_events"] -->|"Every 10s:\nPer-tenant RLS sweep"| PG
    Beat -->|"Re-enqueue stuck events"| Redis
```

### ASCII Fallback Flow

```text
[Webhook] --(HMAC + Idempotency Key)--> [FastAPI Edge]
                                           | (1 DB tx: leads + LEAD_QUALIFY outbox)
                                           v
                                     [PostgreSQL 15 (RLS)] <---> [Celery Beat Reconciliation]
                                           | (after commit)
                                           v
                                     [Redis Broker]
                                      /          \
                                     v            v
                      [qualify_lead_task]      [dispatch_crm_task]
                             |                        |
                   [LLM / Mock LLM]             [Mock CRM / Tenant CRM]
                   (self-correct <=2)           (X-Delivery-ID, 503 backoff)
                             |                        |
                   [qualification_results]      [delivery_attempts]
                   [+ CRM_DISPATCH outbox]      [-> DISPATCHED / DISPATCH_FAILED]
                   [or Redis DLQ]               [or Redis DLQ]
```

---

## 2. Low-Latency, Concurrency-Safe Webhook Edge

Endpoint: `POST /v1/webhooks/{tenant_slug}/leads`

1. **Tenant lookup & constant-time HMAC verification** (`app/api/webhooks.py`, `app/security.py`):
   - Reads raw request bytes before JSON parsing.
   - Verifies `X-Imperion-Signature` (raw hex or `sha256=<hex>`) using HMAC-SHA256 and `hmac.compare_digest`.
   - Missing or invalid signatures return `401 Unauthorized`. Unknown tenant slugs return `404 Not Found`.
2. **Idempotency under burst concurrency**:
   - Enforced at the database layer via two unique indexes on `leads`:
     - `uq_leads_tenant_external_id`: `UNIQUE (tenant_id, external_lead_id)`
     - `uq_leads_tenant_idempotency_key`: partial `UNIQUE (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL`
   - Ingestion runs `INSERT INTO leads ... ON CONFLICT DO NOTHING RETURNING id, status` (with no specific conflict target so conflicts on *either* unique index are handled atomically without raising `IntegrityError`).
   - Only the single winning request inserts the `LEAD_QUALIFY` outbox row, commits, enqueues `qualify_lead_task` via `asyncio.to_thread`, and returns `202 Accepted` (`duplicate: false`).
   - All concurrent duplicates query the existing row inside the same tenant-scoped RLS session, skip enqueueing, and return `200 OK` (`duplicate: true`) with the identical `lead_id`.
3. **Non-blocking edge**:
   - No LLM or CRM calls happen in FastAPI workers.
   - If Redis publish briefly fails after the database commit, the API still succeeds safely because the transactional `LEAD_QUALIFY` outbox row is already persisted and will be picked up by Celery Beat reconciliation.

---

## 3. Database Schema & PostgreSQL Row-Level Security (RLS)

Managed strictly via **Alembic** (`alembic/versions/0001_initial_schema.py`) — `Base.metadata.create_all()` is never called at startup.

### Tables

| Table | Purpose | RLS Enforced | Key Constraints / Indexes |
| --- | --- | --- | --- |
| `tenants` | Tenant identity, `webhook_secret`, `crm_webhook_url` | Read-only (`SELECT`) to runtime role | `UNIQUE (slug)` |
| `leads` | Ingested lead payload & state machine status | YES (`ENABLE` + `FORCE`) | `UNIQUE (tenant_id, external_lead_id)`, partial `UNIQUE (tenant_id, idempotency_key)` |
| `lead_notes` | Legacy/CRM notes tied to a lead (with `tenant_id`) | YES (`ENABLE` + `FORCE`) | `INDEX (tenant_id, lead_id)` |
| `qualification_results` | Validated LLM output (`score`, `tier`, `intent_category`, `reasoning`) | YES (`ENABLE` + `FORCE`) | `UNIQUE (lead_id)`, `CHECK (score BETWEEN 0 AND 100)`, `CHECK (tier IN ('HOT','WARM','COLD'))` |
| `outbox_events` | Durable transactional outbox (`LEAD_QUALIFY`, `CRM_DISPATCH`) | YES (`ENABLE` + `FORCE`) | `UNIQUE (tenant_id, lead_id, event_type)`, `INDEX (status, next_retry_at)` |
| `delivery_attempts` | Immutable audit trail of LLM failures & CRM HTTP attempts | YES (`ENABLE` + `FORCE`) | `INDEX (tenant_id, lead_id)`, `INDEX (outbox_event_id)` |

### Why a Dedicated `NOBYPASSRLS` Role Matters

PostgreSQL superusers (such as the default `imperion` container user) **bypass Row-Level Security even when `FORCE ROW LEVEL SECURITY` is enabled**. To enforce genuine database-level isolation:

- `MIGRATION_DATABASE_URL` (`imperion`) is used **only** by the one-shot `migrate` service running `alembic upgrade head`.
- The migration idempotently creates the runtime role `imperion_app` with `NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS`, granting it `SELECT`-only on `tenants` and DML privileges on tenant-owned tables.
- FastAPI (`api`), `celery_worker`, and `celery_beat` all connect using `DATABASE_URL` (`imperion_app`).
- Every tenant-owned table enforces:

```sql
USING (
    tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid
)
WITH CHECK (
    tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid
)
```

- Tenant context is set via `SELECT set_config('app.current_tenant_id', :tenant_id, true)` (transaction-scoped, equivalent to `SET LOCAL`, safe against SQL injection and connection-pool bleed).
- Queries lacking `app.current_tenant_id` return **0 rows** on `SELECT` and fail `WITH CHECK` on cross-tenant `INSERT`/`UPDATE`.
- Read/replay API endpoints (`GET /v1/leads`, `GET /v1/leads/{id}`, `POST /v1/leads/{id}/replay`) require `X-Tenant-Slug` + `X-Tenant-Secret` (or `Authorization: Bearer <secret>`) verified in constant time, and return `404 Not Found` on cross-tenant ID lookups.

---

## 4. Dual-Write Durability & State Machine

### Lead Lifecycle

```text
INGESTED -> QUALIFYING -> SCORED -> DISPATCH_PENDING -> DISPATCHED
               |                           |
               v                           v
        FAILED_PERMANENT            DISPATCH_FAILED
      (malformed LLM > 2 retries)   (CRM retries exhausted / non-retryable 4xx)
                                           |
                                           v (POST /v1/leads/{id}/replay)
                                    DISPATCH_PENDING
```

### Preventing Split-Brain Drift

1. **Transactional Outbox (Two-Phase Atomic Handoff)**:
   - On webhook ingestion: `leads` (`INGESTED`) + `outbox_events` (`LEAD_QUALIFY`, `PENDING`) commit together.
   - On LLM success: `qualification_results` + `LEAD_QUALIFY` (`COMPLETED`) + `leads` (`SCORED` -> `DISPATCH_PENDING`) + `outbox_events` (`CRM_DISPATCH`, `PENDING`, deterministic `delivery_id = f"crm-{lead_id}"`) commit in a single transaction.
   - Broker publishes always happen **after** commit; DB locks are **never** held during LLM or CRM HTTP calls.
2. **Idempotent Worker Claiming**:
   - Both `qualify_lead_task` and `dispatch_crm_task` claim their outbox row via `SELECT ... FOR UPDATE SKIP LOCKED`, immediately transitioning it to `PROCESSING` and committing before making network calls.
   - Duplicate deliveries see `PROCESSING`, `COMPLETED`, or `FAILED_PERMANENT` and exit safely, ensuring **1 LLM qualification** and **1 logical CRM sync** even under duplicate tasks or reconciliation sweeps.
3. **Deterministic `X-Delivery-ID` & Exponential Backoff**:
   - Outbound CRM requests always carry the persistent `X-Delivery-ID` (`crm-{lead_id}`) and `X-Correlation-ID`.
   - Retryable CRM responses (`429`, `500`, `502`, `503`, `504`, timeouts, network errors) trigger exponential backoff with jitter (`min(max, base * 2^(attempt-1)) + uniform(0, jitter)`).
   - Against the mock CRM (`503` on attempts 1 & 2, `200` on attempt 3, `409` conflict on attempt 4+), every lead converges to `DISPATCHED` on attempt 3 with `duplicate_conflicts = 0`.
4. **Periodic Celery Beat Reconciliation Sweep**:
   - `reconcile_pending_events` runs every `RECONCILE_INTERVAL_SECONDS` (default `10s`).
   - Enumerates active tenant IDs and sweeps each tenant strictly inside its own RLS transaction context.
   - Resets stale `PROCESSING` rows older than `RECONCILE_SLA_SECONDS` (`15s`), re-enqueues stuck `PENDING` / due `FAILED` outbox rows, and recreates missing `CRM_DISPATCH` outbox rows for any lead stuck in `DISPATCH_PENDING` past SLA.
5. **Bounded Self-Correction & Dead-Letter Queue (DLQ)**:
   - Celery workers run with `acks_late=True`, `task_reject_on_worker_lost=True`, `worker_prefetch_multiplier=1`, `task_soft_time_limit=30`, `task_time_limit=45`, and JSON-only serialization.
   - LLM transient errors (`429`, `502/503/504`, timeouts) use exponential backoff with jitter.
   - Malformed LLM JSON or Pydantic validation failures (`score: 0..100`, `tier: HOT|WARM|COLD`, `intent_category`, `reasoning <= 250 chars`) trigger up to `2` bounded self-correction retries (`3` total attempts). After exhaustion, the lead and outbox event are marked `FAILED_PERMANENT` with diagnostics and pushed to the Redis DLQ (`imperion:dlq`).

### Event Loop Safety in Celery Workers

Celery tasks execute async SQLAlchemy coroutines via `asyncio.run(...)`. Sharing a global pooled `AsyncEngine` across invocations causes `asyncpg` `"Event loop is closed"` / `"Future attached to a different loop"` crashes. Worker tasks therefore use `create_worker_session_factory()` with `poolclass=NullPool` and dispose the engine in `finally`.

---

## 5. Audit & Refactoring Report: `app/services/legacy_processor.py`

Per requirements, `app/services/legacy_processor.py` was **audited and refactored in-place** (not deleted/rewritten from scratch) and integrated cleanly via `POST /v1/legacy/webhooks/{tenant_slug}/leads` as well as shared payload normalization (`normalize_lead_payload`).

| # | Original Lines | Category | Defect Found | Impact | Resolution |
| --- | --- | --- | --- | --- | --- |
| 1 | 36–39 | Security (Critical) | `select(Lead).where(Lead.external_lead_id == external_lead_id)` omitted `tenant_id` | Cross-tenant read and overwrite leak if Tenant B sent the same `external_lead_id` as Tenant A | Added mandatory `set_tenant_context(session, tenant_id)`, explicit `tenant_id` filter, and composite unique constraint `(tenant_id, external_lead_id)` |
| 2 | 5, 80–85 | Async Safety / Performance | Synchronous `requests.post(...)` inside `async def` | Blocked the entire asyncio event loop for up to 5s per call, starving concurrent requests | Replaced with non-blocking `httpx.AsyncClient` with explicit timeout and injectable client support for tests |
| 3 | 60–62 | Async ORM Lifecycle | Accessing lazy-loaded `lead.notes` after `await session.commit()` (with default `expire_on_commit=True`) | Crashed with SQLAlchemy `MissingGreenlet` / `DetachedInstanceError` under `AsyncSession` | Eager-loaded `Lead.notes` via `selectinload(Lead.notes)` inside the active transaction and serialized `note_entries` before committing |
| 4 | 36–58 | Concurrency | Check-then-insert (`SELECT` then `if lead is None: add`) | TOCTOU race condition creating duplicate lead rows or unhandled `IntegrityError` under concurrent requests | Replaced with atomic PostgreSQL `INSERT ... ON CONFLICT (tenant_id, external_lead_id) DO UPDATE ... RETURNING id` |
| 5 | 74–76 | Idempotency / Contract | Missing `X-Delivery-ID` header on outbound CRM request | Downstream CRM rejected calls with `400 Bad Request` and could not deduplicate retries | Generated and attached deterministic `X-Delivery-ID` (`crm-{lead_id}` or caller-provided key) and `X-Correlation-ID` |
| 6 | 88–99 | Reliability / Dual-Write | Broad `except Exception` swallowed failures while returning `"forwarded": True` | Silent split-brain drift: callers believed failed CRM syncs succeeded; no status or retry record | Returned truthful `forwarded: bool`, `crm_status_code`, and `error`; updated `leads.status` (`DISPATCHED` / `DISPATCH_FAILED`) and recorded `outbox_events` + `delivery_attempts` |
| 7 | 27–60 | Security / RLS & Locking | Did not apply PostgreSQL RLS context before querying tenant-owned tables | Queries fail or rely purely on app filters when RLS is enforced; premature state coupling | Called `set_tenant_context(session, tenant_id)` before tenant-scoped queries and committed outbox/lead state *before* outbound HTTP I/O |
| 8 | 22–25, 45–56, 67–70 | Input Validation | `str(raw_payload.get("external_lead_id", ""))` coerced `None` to `"None"`; outbound payload reused raw unstripped values | Invalid `None` fields passed validation; cleaned DB values drifted from CRM payload | Extracted `normalize_lead_payload()` rejecting non-string/empty required fields and invalid emails; built CRM payload strictly from persisted `lead.*` fields |
| 9 | 34 | Security (Defense-in-Depth) | Blindly posted to `tenant.crm_webhook_url` with no URL validation | Malformed or non-HTTP(S) schemes (e.g., `file://`, empty host) could trigger unexpected failures | Validated outbound URL scheme and host via `validate_webhook_url()` |

---

## 6. Observability & Health Checks

- **Structured JSON Logging (`app/logging_config.py`)**: Every FastAPI and Celery log line is emitted as JSON containing `timestamp`, `level`, `logger`, `correlation_id`, `tenant_id`, `lead_id`, and `event`.
- **Correlation ID Propagation**: `X-Correlation-ID` is extracted from inbound webhooks (or generated as UUID4), stored in `contextvars`, echoed in HTTP responses, saved on `leads` / `outbox_events`, passed in Celery task headers, and sent to downstream LLM/CRM requests.
- **Deep Readiness Check (`GET /health/ready`)**: Concurrently verifies PostgreSQL (`SELECT 1`), Redis (`PING`), and at least one responsive Celery worker (`inspect(timeout=2.0).ping()` via `asyncio.to_thread`). Returns `200 OK` when healthy or `503 Service Unavailable` with per-component diagnostics when degraded.
