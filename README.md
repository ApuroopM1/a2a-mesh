# A2A Mesh

**The missing state, resiliency, replay, and transaction layer for cross-agent communication.**

A2A Mesh is a stateless-control-plane proxy that sits inline on agent-to-agent traffic. Where observability tools *record* what cross-agent flows did, A2A Mesh *defines what they are allowed to do*, enforces policy before damage propagates, and persists an immutable audit trail of every decision.

This repository is the Phase 0 alpha: a minimal but working capture-and-enforcement spine.

> **Status:** Pre-alpha. Self-hosted, single-tenant, local development. Not production-ready.

---

## What it does today

- **Captures agent events** over HTTP and persists them to a database
- **Enforces inline policies** — rejects events that violate data-scope, cost, or authority rules *before* they are stored
- **Audits every decision** — both allowed and rejected — to a separate, queryable audit table
- **Retrieves events and decisions** by transaction ID, the foundation for deterministic replay

This maps to features F1 (capture), F4 (audit/governance), and F5 (policy enforcement) of the A2A Mesh product vision.

---

## Architecture

Agent  →  A2A Mesh Proxy  →  Downstream Agent

│

├─ Policy evaluation (gate before side effects)

├─ agent_events table      (captured events)

└─ policy_decisions table  (audit trail: allowed + rejected)

The proxy evaluates every incoming event against a registered set of policies. The first failing policy rejects the event with a `403`, and the rejection is audited. Allowed events are persisted and also audited. Audit logging never blocks the main request flow.

---

## API Endpoints

| Method | Endpoint | Purpose |
|--------|----------|---------|
| `GET`  | `/` | Health check |
| `POST` | `/events` | Capture an event (policy-gated) |
| `GET`  | `/events/{transaction_id}` | Retrieve all events for a transaction |
| `GET`  | `/decisions/{transaction_id}` | Retrieve all policy decisions for a transaction |

Interactive API docs are available at `/docs` when the server is running.

---

## Tech Stack

- **Python 3.11+ / FastAPI** — async API server
- **Supabase (PostgreSQL)** — event and audit persistence
- **Pydantic** — request validation
- **python-dotenv** — environment-based secrets

---

## Running Locally

**1. Install dependencies:**
```bash
pip install fastapi uvicorn supabase pydantic python-dotenv
```

**2. Create a `.env` file** in the project root:

SUPABASE_URL=your_supabase_project_url

SUPABASE_KEY=your_supabase_secret_key

**3. Create the database tables** (run in the Supabase SQL Editor — see `/docs` or project notes for the schema).

**4. Start the server:**
```bash
uvicorn main:app --reload --port 8000
```

**5. Open the interactive docs** at `http://127.0.0.1:8000/docs`

---

## Roadmap

- [x] Event capture and persistence (F1)
- [x] Inline policy enforcement (F5)
- [x] Decision audit trail (F4)
- [x] Event and decision retrieval
- [ ] Saga compensation handlers (F1 — distributed transactions)
- [ ] Deterministic replay engine (F2)
- [ ] Schema translation across agent frameworks (F3)
- [ ] Live Vertex AI / Gemini agent integration
- [ ] OpenTelemetry export

---

## License

Proprietary — all rights reserved (pre-alpha).
