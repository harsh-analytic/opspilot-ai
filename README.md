# OpsPilot — Autonomous Incident & PR Triage Agent (LangGraph)

[![Live Demo](https://img.shields.io/badge/Live_Demo-Vercel-000000?style=for-the-badge&logo=vercel&logoColor=white)](https://opspilot-ai-nu.vercel.app)
[![API Docs](https://img.shields.io/badge/API_Docs-Render_FastAPI-46E3B7?style=for-the-badge&logo=render&logoColor=black)](https://opspilot-api-v1ba.onrender.com/docs)
[![CI](https://github.com/harsh-analytic/opspilot-ai/actions/workflows/ci.yml/badge.svg)](https://github.com/harsh-analytic/opspilot-ai/actions/workflows/ci.yml)

> **Live App:** https://opspilot-ai-nu.vercel.app · **API Docs:** https://opspilot-api-v1ba.onrender.com/docs · **API Health:** https://opspilot-api-v1ba.onrender.com/health *(Render Free tier + permanent Neon PostgreSQL + Groq `openai/gpt-oss-120b`; first request after inactivity may take ~30–50 s to cold-start)*

OpsPilot is a stateful, multi-step **LangGraph** agent platform that ingests webhook events (GitHub PRs and service alerts), executes a checkpointed tool-calling workflow in a PostgreSQL-backed async queue (`SKIP LOCKED`), streams every node transition live via **Server-Sent Events (SSE)** to a React + TypeScript console, pauses at a true **Human-in-the-Loop (`interrupt`)** approval gate before risky write actions, and records per-node latency, token usage, estimated cost, and tool payloads in PostgreSQL.

## Production Verification (Live, 2026-12-27)

Verified end-to-end with headless Playwright against [`https://opspilot-ai-nu.vercel.app`](https://opspilot-ai-nu.vercel.app) → [`https://opspilot-api-v1ba.onrender.com`](https://opspilot-api-v1ba.onrender.com) (Neon PostgreSQL `AsyncPostgresSaver` + Groq `openai/gpt-oss-120b`):

| Step | Result | Measured Output |
| --- | --- | --- |
| `GET /health` | PASS | `200 OK` in `416 ms` (`database: "ok"`, `checkpointer: "postgres"`, `worker_running: true`, `llm_provider: "groq"`) |
| `Simulate Sev1 Incident` → HITL pause | PASS | Reached `Human-in-the-Loop Approval Required` via SSE in **`3,020 ms`** |
| `Approve & Resume` → Post-Mortem | PASS | Resumed persisted Neon thread to `completed` + post-mortem in **`1,903 ms`** (`10` traces, `2,267` tokens, `$0.000778`) |
| `Simulate Low-Sev Alert` → Auto-Approve | PASS | Completed via conditional `auto_approved` edge in **`3,936 ms`** (`9` traces, `2,080` tokens, `$0.000714`) |
| Browser console / page errors | PASS | **`0` console errors, `0` page errors** |
| Neon `opspilot-db` persistence | PASS | `checkpoint_blobs`, `checkpoints`, `job_queue`, `run_traces`, `workflow_runs` populated |

## Screenshots & Demo

> **Automated Playwright Demo:** [`docs/demo/opspilot-demo.webm`](docs/demo/opspilot-demo.webm) (1-click Sev1 simulation → live SSE graph updates → HITL pause → Approve & Resume → post-mortem → low-severity auto-approve).

### HITL Approval Gate (Paused LangGraph Thread via `interrupt()`)
![OpsPilot HITL Approval Card with paused LangGraph thread](docs/demo/hitl-approval.png)

### Live Run Queue, LangGraph Topology & Tool-Call JSON Inspector
![OpsPilot live run queue and expanded tool trace inspector](docs/demo/queue-and-graph.png)

### Resumed Completion & Generated Post-Mortem
![OpsPilot completed post-mortem and full execution traces](docs/demo/postmortem-traces.png)

## LangGraph Architecture

```mermaid
flowchart TD
    Webhook["Webhooks (HMAC-SHA256 + Idempotency)\nor 1-Click Demo Triggers"] --> Queue["PostgreSQL Job Queue\n(FOR UPDATE SKIP LOCKED)"]
    Queue --> Worker["Async Background Worker\n(Backoff Retries + Dead-Letter)"]
    Worker --> Start([START])
    Start --> Ingest["ingest"]
    Ingest --> Classify["classify_and_deduplicate\n(Groq JSON Schema)"]
    Classify --> Tools["gather_context\nsearch_logs · inspect_git_diff · lookup_runbook"]
    Tools --> Plan["propose_root_cause_and_plan\n(Groq JSON Schema)"]
    Plan --> Gate{"approval_gate\nsev3 & read_only?"}
    Gate -- "Yes (auto_approved)" --> Exec["execute_action"]
    Gate -- "No → interrupt()" --> HITL["Paused in PostgreSQL Checkpointer\n(Approve / Reject via API)"]
    HITL -- "Command(resume='approve')" --> Exec
    HITL -- "Command(resume='reject')" --> PM["generate_postmortem\n(Groq JSON Schema)"]
    Exec --> PM
    PM --> End([END])
    Worker -. "SSE /runs/{id}/stream" .-> UI["React 19 + TypeScript Console\nTimeline · Trace Inspector · Metrics Bar"]
```

## Key Engineering Highlights

- **Explicit LangGraph State Machine:** `StateGraph(OpsPilotState)` with typed state, 7 named nodes, conditional routing (`route_after_approval`), and durable checkpointing via **`AsyncPostgresSaver`** (`MemorySaver` in unit tests).
- **True Human-in-the-Loop Pause & Resume:** High-severity or write-risk events call LangGraph's `interrupt()`, releasing the worker while keeping the exact thread state persisted in PostgreSQL. Clicking **Approve & Resume** or **Reject** enqueues `Command(resume=...)` on the exact same `thread_id`.
- **Reliable Webhook & Queue Pipeline:**
  - `POST /webhooks/github` and `POST /webhooks/alerts` verify **HMAC-SHA256** signatures (`X-Hub-Signature-256`) and deduplicate via `X-Idempotency-Key` / `X-GitHub-Delivery`.
  - Background worker claims jobs using **`SELECT ... FOR UPDATE SKIP LOCKED`**, applies exponential backoff retries, transitions exhausted jobs to `dead_letter` / `failed`, and exposes a 1-click **Retry** endpoint.
- **Per-Node Observability & Cost Tracing:** Every node and tool call writes a `run_traces` row (`node_name`, `thread_id`, `latency_ms`, `prompt_tokens`, `completion_tokens`, estimated USD cost, `tool_args`, `tool_result`, `state_diff`, `retry_count`, `error_message`).
- **Real-Time SSE Streaming:** `GET /runs/{id}/stream` replays persisted traces and streams live node transitions as they execute (with nginx `proxy_buffering off` for Docker deployments).
- **10-Second Recruiter Demo UX:** Zero login required—one click triggers **Simulate Sev1 Incident**, **Simulate Risky PR Webhook**, or **Simulate Low-Sev Alert**.

## Quickstart (Local Docker Compose)

```bash
cp .env.example .env
# Optional: set LLM_PROVIDER=groq and GROQ_API_KEY=... (defaults to mock in Compose for zero-key demo)
docker compose up -d --build
```

- **Console UI:** http://localhost:3001
- **API Docs:** http://localhost:8002/docs
- **Health Check:** http://localhost:8002/health

*(Uses isolated project `opspilot-app` and ports `3001` / `8002` / `127.0.0.1:5437` so it runs cleanly alongside NEXUS.)*

## API Reference

| Method | Path | Description |
| --- | --- | --- |
| `GET` | `/health` | DB, checkpointer backend, worker status, and active LLM provider |
| `POST` | `/webhooks/github` | HMAC-SHA256 verified, idempotent GitHub PR webhook |
| `POST` | `/webhooks/alerts` | HMAC-SHA256 verified, idempotent service alert webhook |
| `POST` | `/simulate/sev1` | 1-click Sev1 outage trigger (pauses at HITL gate) |
| `POST` | `/simulate/risky-pr` | 1-click risky PR trigger (`DROP COLUMN` + auth bypass) |
| `POST` | `/simulate/low-sev` | 1-click Sev3 read-only alert (auto-approves via conditional edge) |
| `GET` | `/runs` | List recent workflow runs |
| `GET` | `/runs/{id}` | Full run detail, plan, post-mortem, and ordered per-node traces |
| `GET` | `/runs/{id}/stream` | Live Server-Sent Events (SSE) execution stream |
| `POST` | `/runs/{id}/decision` | Resume paused LangGraph thread (`approve` / `reject` + optional note) |
| `POST` | `/runs/{id}/retry` | Re-enqueue a failed / dead-letter run |
| `GET` | `/metrics/summary` | Aggregated latency, tokens, estimated cost, approval rate, pass rate |

## Tests & CI/CD

GitHub Actions (`.github/workflows/ci.yml`) runs both suites on every push and pull request:

```bash
# Backend pytest suite (LangGraph HITL approve/reject, auto-approve edge, HMAC, idempotency, retry/dead-letter, Groq schema)
uv run pytest -v
# Latest run: 8 passed

# Frontend type-check & production build
cd frontend && npm run build
```

## Free-Tier Deployment (Render + Vercel + Neon PostgreSQL)

1. **Database (Neon PostgreSQL):** Free-tier Neon Postgres (`aws-us-west-2`) stores `workflow_runs`, `job_queue`, `run_traces`, and LangGraph `AsyncPostgresSaver` checkpoints.
2. **Backend (Render):** Deployed from [`render.yaml`](render.yaml) (Docker web service `opspilot-api`, `plan: free`, health check `/health`) at [`https://opspilot-api-v1ba.onrender.com`](https://opspilot-api-v1ba.onrender.com) with `DATABASE_URL`, `GROQ_API_KEY`, and `CORS_ORIGINS`.
3. **Frontend (Vercel):** Deployed from `frontend` ([`frontend/vercel.json`](frontend/vercel.json)) at [`https://opspilot-ai-nu.vercel.app`](https://opspilot-ai-nu.vercel.app) with `VITE_API_URL=https://opspilot-api-v1ba.onrender.com`.
4. **Verify:** Run `uv run --with playwright python scripts/record_demo.py --url https://opspilot-ai-nu.vercel.app --skip-video` to verify end-to-end HITL pause/resume and `0` console errors.
