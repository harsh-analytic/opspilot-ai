import asyncio
import json
import os
from uuid import UUID

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

os.environ["DATABASE_URL"] = "sqlite+aiosqlite:///:memory:"
os.environ["LLM_PROVIDER"] = "mock"
os.environ["WORKER_ENABLED"] = "true"
os.environ["WORKER_POLL_INTERVAL_SECONDS"] = "0.05"
os.environ["WEBHOOK_SECRET"] = "test-webhook-secret"

from backend.app.core.config import settings
from backend.app.core.security import compute_hmac_signature, verify_hmac_signature
from backend.app.db.database import Base, async_session, engine, init_db
from backend.app.graph.checkpointer import checkpointer_manager
from backend.app.graph.workflow import build_opspilot_graph
from backend.app.main import app
from backend.app.models.entities import JobQueueItem, WorkflowRun
from backend.app.schemas.contracts import ClassificationOutput
from backend.app.services.llm_provider import GroqLlmProvider, LlmProviderError
from backend.app.services.worker import claim_next_job, process_job, worker


@pytest_asyncio.fixture
async def client(tmp_path):
    settings.llm_provider = "mock"
    settings.webhook_secret = "test-webhook-secret"
    settings.worker_poll_interval_seconds = 0.05
    settings.worker_max_attempts = 2

    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
    import backend.app.db.database as db_mod
    import backend.app.api.routes as routes_mod
    import backend.app.services.worker as worker_mod
    import backend.app.graph.workflow as wf_mod

    test_db = tmp_path / "opspilot_test.db"
    test_engine = create_async_engine(
        f"sqlite+aiosqlite:///{test_db}",
        connect_args={"check_same_thread": False},
    )
    test_session = async_sessionmaker(test_engine, class_=AsyncSession, expire_on_commit=False)

    orig_engine = db_mod.engine
    orig_session = db_mod.async_session
    db_mod.engine = test_engine
    db_mod.async_session = test_session
    routes_mod.async_session = test_session
    worker_mod.async_session = test_session
    wf_mod.async_session = test_session

    async with test_engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    saver = await checkpointer_manager.start()
    graph = build_opspilot_graph(checkpointer=saver)
    app.state.graph = graph
    worker.start(graph)
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
            yield ac
    finally:
        await worker.stop()
        await checkpointer_manager.stop()
        await test_engine.dispose()
        db_mod.engine = orig_engine
        db_mod.async_session = orig_session
        routes_mod.async_session = orig_session
        worker_mod.async_session = orig_session
        wf_mod.async_session = orig_session


async def _wait_for_status(client: AsyncClient, run_id: str, expected: set[str], timeout: float = 10.0) -> dict:
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        res = await client.get(f"/runs/{run_id}")
        assert res.status_code == 200
        data = res.json()
        if data["status"] in expected:
            return data
        await asyncio.sleep(0.08)
    raise AssertionError(f"Run {run_id} did not reach {expected} within {timeout}s")


@pytest.mark.asyncio
async def test_health_and_metrics_endpoints(client: AsyncClient):
    res = await client.get("/health")
    assert res.status_code == 200
    body = res.json()
    assert body["status"] == "ok"
    assert body["database"] == "ok"
    assert body["checkpointer"] == "memory"
    assert res.headers["X-Content-Type-Options"] == "nosniff"
    assert res.headers["X-Frame-Options"] == "DENY"

    m = await client.get("/metrics/summary")
    assert m.status_code == 200
    assert m.json()["total_runs"] == 0


@pytest.mark.asyncio
async def test_langgraph_sev1_hitl_pause_and_approve_resume(client: AsyncClient):
    trig = await client.post("/simulate/sev1")
    assert trig.status_code == 202
    run_id = trig.json()["run_id"]
    thread_id = trig.json()["thread_id"]

    paused = await _wait_for_status(client, run_id, {"awaiting_approval"})
    assert paused["severity"] == "sev1"
    assert paused["action_risk"] == "write"
    assert paused["thread_id"] == thread_id
    assert paused["plan"]["proposed_action"]
    assert any(t["node_name"] == "approval_gate" and t["status"] == "paused" for t in paused["traces"])
    assert not any(t["node_name"] == "execute_action" for t in paused["traces"])

    decision = await client.post(
        f"/runs/{run_id}/decision",
        json={"decision": "approve", "note": "Verified rollback target v2.13.4"},
    )
    assert decision.status_code == 202
    assert decision.json()["thread_id"] == thread_id

    completed = await _wait_for_status(client, run_id, {"completed"})
    assert completed["approval_decision"] == "approved"
    assert completed["approval_note"] == "Verified rollback target v2.13.4"
    assert completed["execution_result"]["executed"] is True
    assert completed["postmortem"]["summary"]
    assert any(t["node_name"] == "execute_action" for t in completed["traces"])
    assert any(t["node_name"] == "generate_postmortem" for t in completed["traces"])
    assert completed["total_prompt_tokens"] > 0

    metrics = (await client.get("/metrics/summary")).json()
    assert metrics["completed_runs"] == 1
    assert metrics["approval_rate"] == 1.0


@pytest.mark.asyncio
async def test_langgraph_risky_pr_hitl_reject_skips_execution(client: AsyncClient):
    trig = await client.post("/simulate/risky-pr")
    assert trig.status_code == 202
    run_id = trig.json()["run_id"]

    paused = await _wait_for_status(client, run_id, {"awaiting_approval"})
    assert paused["action_risk"] == "write"

    decision = await client.post(
        f"/runs/{run_id}/decision",
        json={"decision": "reject", "note": "Team will patch PR manually"},
    )
    assert decision.status_code == 202

    rejected = await _wait_for_status(client, run_id, {"rejected"})
    assert rejected["approval_decision"] == "rejected"
    assert rejected["execution_result"] is None
    assert not any(t["node_name"] == "execute_action" for t in rejected["traces"])
    assert rejected["postmortem"]["summary"]


@pytest.mark.asyncio
async def test_langgraph_low_sev_auto_approves_without_pause(client: AsyncClient):
    trig = await client.post("/simulate/low-sev")
    assert trig.status_code == 202
    run_id = trig.json()["run_id"]

    completed = await _wait_for_status(client, run_id, {"completed"})
    assert completed["severity"] == "sev3"
    assert completed["action_risk"] == "read_only"
    assert completed["approval_decision"] == "auto_approved"
    assert not any(t["status"] == "paused" for t in completed["traces"])
    assert completed["execution_result"]["executed"] is True


@pytest.mark.asyncio
async def test_webhook_hmac_verification_and_idempotency(client: AsyncClient):
    body_bytes = json.dumps(
        {
            "title": "PR #55: Minor doc update",
            "service": "checkout-worker",
            "repository": {"full_name": "harsh-analytic/checkout-worker"},
        }
    ).encode("utf-8")

    # Missing/invalid signature rejected
    bad = await client.post(
        "/webhooks/github",
        content=body_bytes,
        headers={"Content-Type": "application/json", "X-Hub-Signature-256": "sha256=deadbeef"},
    )
    assert bad.status_code == 401

    sig = compute_hmac_signature(body_bytes, "test-webhook-secret")
    assert verify_hmac_signature(body_bytes, sig, "test-webhook-secret") is True

    headers = {
        "Content-Type": "application/json",
        "X-Hub-Signature-256": sig,
        "X-Idempotency-Key": "gh-delivery-001",
    }
    first = await client.post("/webhooks/github", content=body_bytes, headers=headers)
    assert first.status_code == 202
    assert first.json()["deduplicated"] is False

    dup = await client.post("/webhooks/github", content=body_bytes, headers=headers)
    assert dup.status_code == 200
    assert dup.json()["deduplicated"] is True
    assert dup.json()["run_id"] == first.json()["run_id"]


@pytest.mark.asyncio
async def test_retry_dead_letter_and_manual_recovery(client: AsyncClient):
    await worker.stop()
    trig = await client.post("/simulate/low-sev")
    run_id = trig.json()["run_id"]

    class _BoomGraph:
        async def ainvoke(self, *args, **kwargs):
            raise RuntimeError("transient upstream outage")

        async def aget_state(self, *args, **kwargs):
            raise AssertionError("should not be reached")

    # Attempt 1 -> retry_scheduled
    job1 = await claim_next_job()
    assert job1 is not None
    outcome1 = await process_job(job1, _BoomGraph())
    assert outcome1 == "retry_scheduled"

    # Fast-forward next_run_at so attempt 2 runs immediately -> dead_letter
    import backend.app.db.database as db_mod
    async with db_mod.async_session() as session:
        j = await session.get(JobQueueItem, job1.id)
        from datetime import datetime, timezone

        j.next_run_at = datetime.now(timezone.utc)
        await session.commit()

    job2 = await claim_next_job()
    assert job2 is not None
    outcome2 = await process_job(job2, _BoomGraph())
    assert outcome2 == "dead_letter"

    failed_run = (await client.get(f"/runs/{run_id}")).json()
    assert failed_run["status"] == "failed"
    assert "transient upstream outage" in failed_run["last_error"]

    # Manual 1-click retry recovers cleanly using the real LangGraph workflow
    worker.start(app.state.graph)
    retry = await client.post(f"/runs/{run_id}/retry")
    assert retry.status_code == 202
    recovered = await _wait_for_status(client, run_id, {"completed"})
    assert recovered["status"] == "completed"


def test_groq_provider_sends_user_agent_and_validates_schema(monkeypatch):
    captured = {}

    class _FakeResp:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self):
            return json.dumps(
                {
                    "choices": [
                        {
                            "message": {
                                "content": json.dumps(
                                    {
                                        "severity": "sev1",
                                        "category": "outage",
                                        "action_risk": "write",
                                        "dedup_fingerprint": "svc:err",
                                        "rationale": "503 spike",
                                    }
                                )
                            }
                        }
                    ],
                    "usage": {"prompt_tokens": 120, "completion_tokens": 40},
                }
            ).encode("utf-8")

    def fake_urlopen(req, timeout=None):
        captured["headers"] = dict(req.header_items())
        return _FakeResp()

    monkeypatch.setattr("backend.app.services.llm_provider.urlopen", fake_urlopen)
    res = GroqLlmProvider(api_key="test-key", model="openai/gpt-oss-120b")._generate_sync(
        "classify", "sys", "usr", ClassificationOutput
    )
    assert res.data["severity"] == "sev1"
    assert res.prompt_tokens == 120
    assert captured["headers"].get("User-agent") == "opspilot-api/1.0"

    with pytest.raises(LlmProviderError):
        GroqLlmProvider(api_key="")._generate_sync("classify", "sys", "usr", ClassificationOutput)


def test_neon_database_url_normalization():
    from backend.app.core.config import Settings

    raw = "postgresql://user:pass@ep-demo.us-west-2.aws.neon.tech/neondb?sslmode=require&channel_binding=require"
    cfg = Settings(database_url=raw)
    assert cfg.database_url == "postgresql+asyncpg://user:pass@ep-demo.us-west-2.aws.neon.tech/neondb?ssl=require"
    assert cfg.psycopg_database_url == "postgresql://user:pass@ep-demo.us-west-2.aws.neon.tech/neondb?sslmode=require"

