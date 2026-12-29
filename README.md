# Imperion Lead Ingestion, AI Qualification & Dual-Write CRM Sync Engine

Multi-tenant FastAPI + PostgreSQL 15 (Async SQLAlchemy 2.0 + Alembic + Row-Level Security) + Redis + Celery + Docker Compose backend built on top of the Imperion Data Systems starter repository.

See [ARCHITECTURE.md](ARCHITECTURE.md) for system diagrams, PostgreSQL RLS design, the dual-write state machine, and the complete `app/services/legacy_processor.py` bug audit report. See [AI_WORKFLOW.md](AI_WORKFLOW.md) for architecture-first design notes, session logs, and AI critique entries.

---

## Quick Start (Zero-Touch Boot)

```bash
cp .env.example .env
docker compose up --build -d
docker compose exec api pytest -v
```

What `docker compose up --build -d` starts automatically:
- `postgres` — PostgreSQL 15 database
- `redis` — Redis 7 broker, result backend, and Dead-Letter Queue (`imperion:dlq`)
- `mock_services` — Deterministic offline mock LLM and mock CRM (`503 -> 503 -> 200`, `409` on 4th+ duplicate delivery)
- `migrate` — One-shot `alembic upgrade head` job (creates non-superuser `imperion_app` role, tables, `FORCE ROW LEVEL SECURITY` policies, and seeds two local demo tenants)
- `api` — FastAPI server on `http://localhost:8000`
- `celery_worker` — Async worker consuming `celery,qualification,dispatch,reconciliation`
- `celery_beat` — Periodic reconciliation sweep recovering stuck outbox events

---

## Seeded Local Demo Tenants

Created idempotently by `alembic/versions/0001_initial_schema.py`:

| Tenant Slug | Tenant ID | Webhook / API Secret | CRM Webhook URL |
| --- | --- | --- | --- |
| `acme-corp` | `11111111-1111-4111-8111-111111111111` | `acme-webhook-secret-local` | `http://mock_services:8001/mock-crm/leads` |
| `globex-inc` | `22222222-2222-4222-8222-222222222222` | `globex-webhook-secret-local` | `http://mock_services:8001/mock-crm/leads` |

---

## Common Commands

### Check stack & readiness
```bash
docker compose ps
curl -s http://localhost:8000/health | python3 -m json.tool
curl -s http://localhost:8000/health/ready | python3 -m json.tool
```

### Run Alembic migrations manually (optional — `migrate` runs automatically)
```bash
docker compose run --rm migrate alembic upgrade head
```

### Run integration test suite
```bash
docker compose exec api pytest -v
```

### Send a sample signed webhook
```bash
PAYLOAD='{"external_lead_id":"demo-001","name":"Ada Lovelace","company":"Analytical Engines","email":"ada@example.com","message":"Requesting enterprise pricing and onboarding next week."}'
SIG=$(python3 -c "import hmac,hashlib,sys; print(hmac.new(b'acme-webhook-secret-local', sys.argv[1].encode(), hashlib.sha256).hexdigest())" "$PAYLOAD")

curl -i -X POST http://localhost:8000/v1/webhooks/acme-corp/leads \
  -H "Content-Type: application/json" \
  -H "X-Imperion-Signature: $SIG" \
  -H "X-Idempotency-Key: idem-demo-001" \
  -H "X-Correlation-ID: corr-demo-001" \
  -d "$PAYLOAD"
```

### Query tenant-scoped leads & replay failed deliveries
Authentication requires `X-Tenant-Slug` plus `X-Tenant-Secret` (or `Authorization: Bearer <secret>`).

```bash
# List leads (filterable by status and tier, paginated via limit/offset)
curl -s "http://localhost:8000/v1/leads?status=DISPATCHED&tier=HOT&limit=20&offset=0" \
  -H "X-Tenant-Slug: acme-corp" \
  -H "X-Tenant-Secret: acme-webhook-secret-local" | python3 -m json.tool

# Fetch a single lead (returns 404 if missing or owned by another tenant)
curl -s "http://localhost:8000/v1/leads/<LEAD_ID>" \
  -H "X-Tenant-Slug: acme-corp" \
  -H "X-Tenant-Secret: acme-webhook-secret-local" | python3 -m json.tool

# Replay a DISPATCH_FAILED / stuck lead to the downstream CRM
curl -i -X POST "http://localhost:8000/v1/leads/<LEAD_ID>/replay" \
  -H "X-Tenant-Slug: acme-corp" \
  -H "X-Tenant-Secret: acme-webhook-secret-local"
```

### Inspect Mock CRM stats & Redis Dead-Letter Queue
```bash
curl -s http://localhost:8001/mock-crm/stats | python3 -m json.tool
docker compose exec redis redis-cli LRANGE imperion:dlq 0 -1
```

### View structured JSON logs
```bash
docker compose logs -f api celery_worker celery_beat
```

### Trigger malformed JSON self-correction & DLQ routing manually
Send a webhook whose `message` contains `TRIGGER_MALFORMED_JSON`. The mock LLM deterministically returns truncated JSON on every attempt; after 1 initial attempt + 2 self-correction retries (3 total), the lead transitions to `FAILED_PERMANENT` and its diagnostics appear in Redis `imperion:dlq`.

### Real LLM Mode (Optional)
Set `OPENAI_API_KEY` in `.env` and restart `celery_worker`. Leave it blank to run deterministically offline against `mock_services`.

---

## Project Structure

```text
app/
  api/
    deps.py            # Tenant auth & RLS-scoped AsyncSession dependencies
    health.py          # GET /health and deep GET /health/ready
    leads.py           # GET /v1/leads, GET /v1/leads/{id}, POST /v1/leads/{id}/replay
    webhooks.py        # POST /v1/webhooks/{slug}/leads & legacy forward route
  services/
    dlq.py             # Redis Dead-Letter Queue helper
    legacy_processor.py # Audited & refactored starter processor (preserved in-place)
    llm_client.py      # OpenAI + mock LLM client with backoff & self-correction
  celery_app.py        # Celery config, queues, timeouts, Beat schedule
  config.py            # Pydantic settings
  db.py                # Async engines (pooled API + NullPool worker) & RLS helper
  logging_config.py    # Structured JSON formatter & contextvars propagation
  main.py              # FastAPI app wiring & correlation middleware
  models.py            # SQLAlchemy 2.0 multi-tenant schema
  schemas.py           # Pydantic v2 contracts
  security.py          # Constant-time HMAC-SHA256 & URL validation
  tasks.py             # qualify_lead_task, dispatch_crm_task, reconcile_pending_events
alembic/
  versions/0001_initial_schema.py  # Schema, NOBYPASSRLS role, FORCE RLS, seed tenants
mock_services/         # Unmodified starter mock LLM & mock CRM
tests/                 # Live integration & adversarial test suite
```