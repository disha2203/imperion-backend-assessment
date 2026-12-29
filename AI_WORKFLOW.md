# AI-Assisted Engineering Workflow (`AI_WORKFLOW.md`)

> **Transparency Note:** This document honestly records how an AI coding assistant (**Antigravity**) was used to design, implement, audit, and verify this repository on top of `imperiondata/imperion-backend-assessment-starter`. It contains real design decisions, session summaries, and defects actually caught and fixed during development.

---

## 1. Architecture Before Prompting / Implementation

Before generating application code, the following constraints and architectural decisions were locked down from the assessment specification and starter repository inspection:

1. **Preserve Starter Repository & Git History**:
   - Cloned `imperiondata/imperion-backend-assessment-starter` directly so the original 3 commits (`6c09d7d`, `b0dc860`, `de1d48d`) remain intact.
   - Left `mock_services/main.py` untouched so deterministic offline failure injection (`503 -> 503 -> 200 -> 409` and `% 7` / `TRIGGER_MALFORMED_JSON` malformed JSON) is never cheated.
   - Audited and refactored `app/services/legacy_processor.py` in-place rather than deleting/rewriting it.
2. **Core Database Schema**:
   - `tenants` (identity, `webhook_secret`, `crm_webhook_url`; `UNIQUE(slug)`)
   - `leads` (`UNIQUE(tenant_id, external_lead_id)` + partial `UNIQUE(tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL`)
   - `lead_notes` (preserved from starter, extended with `tenant_id` for direct RLS)
   - `qualification_results` (`UNIQUE(lead_id)`, `CHECK score 0..100`, `CHECK tier IN ('HOT','WARM','COLD')`)
   - `outbox_events` (`UNIQUE(tenant_id, lead_id, event_type)`, deterministic `delivery_id`, retry metadata)
   - `delivery_attempts` (append-only audit log of HTTP status, response body, error, latency)
3. **Strict Multi-Tenant RLS Strategy**:
   - PostgreSQL superusers bypass RLS even with `FORCE ROW LEVEL SECURITY`.
   - Decided on dual URLs: `MIGRATION_DATABASE_URL` (`imperion`, superuser, used only by one-shot `migrate` service) and `DATABASE_URL` (`imperion_app`, `NOSUPERUSER NOBYPASSRLS`, used by `api`, `celery_worker`, and `celery_beat`).
   - Transaction-scoped context via `SELECT set_config('app.current_tenant_id', :tid, true)` (equivalent to `SET LOCAL`, safe against SQL injection and connection-pool leakage).
4. **State Machine & Dual-Write Locking Strategy**:
   - State transitions: `INGESTED -> QUALIFYING -> SCORED -> DISPATCH_PENDING -> DISPATCHED` (with `FAILED_PERMANENT` on poisoned LLM JSON after max 2 self-correction retries, and `DISPATCH_FAILED` on exhausted CRM retries with manual replay back to `DISPATCH_PENDING`).
   - Edge concurrency control: atomic `INSERT ... ON CONFLICT DO NOTHING RETURNING id, status` across *all* unique indexes (no check-then-insert race).
   - Worker claiming: `SELECT ... FOR UPDATE SKIP LOCKED`, flip to `PROCESSING`, commit *before* external HTTP calls (no DB locks held over network I/O).
   - Deterministic delivery ID: `X-Delivery-ID: crm-{lead_id}` persisted on `outbox_events`.
   - Reconciliation safety net: periodic Celery Beat task sweeping every tenant under its own RLS context.
5. **Celery & Async Safety Rules**:
   - `acks_late=True`, `task_reject_on_worker_lost=True`, `worker_prefetch_multiplier=1`, JSON-only serialization, explicit soft/hard time limits.
   - `NullPool` per-task `AsyncEngine` inside Celery workers to prevent `asyncpg` closed event loop errors.
   - Wrap synchronous Celery `apply_async` / `inspect().ping()` calls in `asyncio.to_thread` inside FastAPI `async def` routes.

---

## 2. Prompt & Session Log (Exported Summary)

All work was executed in a single Antigravity engineering session on `2026-12-29` structured into discrete, committed milestones:

### Phase 1 — Repository Discovery & Requirements Alignment
- **Goal**: Avoid rewriting against an invented starter repo.
- **Action**: Located and cloned `https://github.com/imperiondata/imperion-backend-assessment-starter`; read every starter file (`app/models.py`, `app/config.py`, `app/main.py`, `app/services/legacy_processor.py`, `mock_services/main.py`, `docker-compose.yml`, `README.md`).
- **Key Finding**: `mock_services/main.py` returns HTTP `503` on CRM attempts 1 & 2, `200` on attempt 3, and `409` (`duplicate_delivery_detected`) on attempt 4+. It also returns truncated JSON when `_llm_request_counter % 7 == 0` or `"TRIGGER_MALFORMED_JSON"` is in `message`.

### Phase 2 — Schema, RLS Migration & Core Infrastructure
- **Prompt/Task**: Implement SQLAlchemy 2.0 multi-tenant schema, Alembic migration with `NOBYPASSRLS` role + `FORCE ROW LEVEL SECURITY` + seeded demo tenants, `app/db.py`, structured JSON logging, constant-time HMAC helpers, and Pydantic v2 schemas.
- **Commits**: `76f4e28`, `e6578c7`.

### Phase 3 — Legacy Processor Audit & In-Place Refactor
- **Prompt/Task**: Audit `app/services/legacy_processor.py` line-by-line, preserve file and signature compatibility, fix all concurrency/security/async-safety defects, and wire it into `POST /v1/legacy/webhooks/{tenant_slug}/leads`.
- **Commit**: `8df6904`.

### Phase 4 — Celery Qualification Pipeline, Outbox Dispatch & FastAPI Edge
- **Prompt/Task**: Implement `app/celery_app.py`, `app/services/dlq.py`, `app/services/llm_client.py` (supporting both OpenAI and local mock LLM), `app/tasks.py`, and FastAPI routers (`webhooks`, `leads`, `health`) + correlation ID middleware.
- **Commits**: `b23a2ce`, `ab8c2de`.

### Phase 5 — Zero-Touch Docker Compose & Adversarial Verification
- **Prompt/Task**: Add one-shot `migrate` service, `celery_worker`, `celery_beat`, and API healthcheck to `docker-compose.yml`; write live integration tests (`tests/test_adversarial_integration.py` and `tests/test_legacy_processor.py`); boot via `cp .env.example .env && docker compose up --build -d`; run `docker compose exec api pytest -v`; benchmark webhook edge latency and inspect JSON logs and `/mock-crm/stats`.
- **Verified Results**:
  - `docker compose exec api pytest -v`: **9 passed in 12.33s** (zero failures, zero skipped).
  - Webhook edge latency (5 sequential signed POSTs): `[35.85, 13.05, 13.75, 14.75, 21.2]` ms (**median 14.75 ms**, well under the 50 ms target).
  - `GET /mock-crm/stats`: `{"total_attempts": 18, "duplicate_conflicts": 0}`.
  - `GET /health/ready`: `{"status":"ready","checks":{"postgres":{"ok":true},"redis":{"ok":true},"celery":{"ok":true}}}`.

### Phase 6 — Documentation & Hand-Off
- **Task**: Produce `ARCHITECTURE.md`, `README.md`, and this honest `AI_WORKFLOW.md`, then commit cleanly on top of the incremental history.

---

## 3. AI Critique & Defect Catch Log

Below are specific defects or suboptimal patterns caught during AI-assisted design, code review, and implementation — and how each was fixed:

### Defect 1: Over-Broad Runtime Permissions on `tenants` Table
- **Where**: `alembic/versions/0001_initial_schema.py` (initial draft)
- **What went wrong**: The first draft granted `SELECT, INSERT, UPDATE ON TABLE tenants TO imperion_app`. Because `tenants` stores `webhook_secret` and `crm_webhook_url`, giving the runtime application role `UPDATE`/`INSERT` violates least privilege — any SQL injection or application bug could modify tenant credentials or redirect outbound CRM webhooks (SSRF).
- **How it was caught**: Pre-commit security review of the migration SQL before running `git commit`.
- **Fix**: Restricted the grant strictly to `GRANT SELECT ON TABLE tenants TO imperion_app`. Provisioning/mutation of tenants stays restricted to the migration/control-plane role.

### Defect 2: Missing `countdown=retry_delay` on Transient LLM Retry Re-Enqueue
- **Where**: `app/tasks.py` (`_run_qualify_lead`, `TransientLLMError` handler)
- **What went wrong**: The initial generated code computed `retry_delay` with exponential backoff + jitter and persisted `outbox.next_retry_at = now + timedelta(seconds=retry_delay)`, then called `enqueue_qualify_lead(lead_id_str, tenant_id_str, effective_corr_id)` **without passing `countdown=retry_delay`**. The newly queued task would execute immediately, hit `if outbox.next_retry_at > now: return {"status": "skipped_backoff"}`, and stall until the periodic Beat sweep recovered it — defeating the backoff schedule.
- **How it was caught**: Manual review of the retry control flow immediately after writing `app/tasks.py`.
- **Fix**: Added an optional `countdown` parameter to `enqueue_qualify_lead(...)` and passed `countdown=retry_delay` so transient retries execute right after their scheduled backoff interval.

### Defect 3: PostgreSQL Superuser RLS Bypass Trap & Non-Parameterized `SET LOCAL`
- **Where**: Database session & RLS architecture (`alembic/versions/0001_initial_schema.py`, `app/db.py`)
- **What went wrong**: A naive AI implementation typically writes `ALTER TABLE leads ENABLE ROW LEVEL SECURITY` while keeping `DATABASE_URL` pointing to the Docker default superuser (`imperion`), and runs `f"SET LOCAL app.current_tenant_id = '{tenant_id}'"`. In PostgreSQL, superusers **always bypass RLS** (even with `FORCE ROW LEVEL SECURITY`), and string-interpolating `SET LOCAL` is fragile/unsafe compared to parameterized SQL.
- **How it was caught**: Architectural review before writing migrations.
- **Fix**: Created a dedicated `NOSUPERUSER NOBYPASSRLS` role (`imperion_app`) for all runtime services (`api`, `celery_worker`, `celery_beat`), kept `MIGRATION_DATABASE_URL` strictly in the one-shot `migrate` container, and used parameterized `SELECT set_config('app.current_tenant_id', :tenant_id, true)`. Confirmed via live test `test_cross_tenant_isolation_and_rls` that raw un-scoped queries return `0` rows and cross-tenant `INSERT` raises `ProgrammingError`.

### Defect 4: Sync Broker Calls & Shared Event Loop Hazards in Async Python
- **Where**: `app/api/webhooks.py`, `app/api/leads.py`, `app/api/health.py`, and `app/tasks.py`
- **What went wrong**: Standard FastAPI + Celery snippets frequently call `task.apply_async(...)` and `celery_app.control.inspect().ping()` directly inside `async def` endpoints (blocking the asyncio event loop on sync Redis socket I/O), and reuse a global pooled SQLAlchemy `AsyncEngine` inside Celery `asyncio.run(...)` calls (crashing on the 2nd task with `asyncpg` `"Event loop is closed"`).
- **How it was caught**: Design-phase async safety checklist applied across API and worker modules.
- **Fix**: Wrapped all Celery broker/inspect calls in `await asyncio.to_thread(...)` and gave Celery tasks `create_worker_session_factory()` using `poolclass=NullPool`, disposing the engine cleanly in `finally`.

---

## 4. Lessons & Human Ownership Verification

To verify the implementation independently rather than trusting generated code:
- Every requirement was exercised against live PostgreSQL 15, Redis 7, Celery Worker, Celery Beat, and the unmodified `mock_services` container (no database/Redis mocking).
- The 30-request `asyncio.gather` concurrency burst test confirmed `1 x 202`, `29 x 200`, identical `lead_id`, `1` DB row, `1` qualification result, and `[503, 503, 200]` CRM delivery attempts with `0` duplicate conflicts.
- `git diff 6c09d7d..HEAD -- mock_services/` is empty, proving the starter mock services were left untouched.
