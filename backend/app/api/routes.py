"""OpsPilot REST API & SSE endpoints."""

from __future__ import annotations

import asyncio
import json
from typing import Any
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, Header, HTTPException, Request, status
from fastapi.responses import StreamingResponse
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from backend.app.core.config import settings
from backend.app.core.security import verify_hmac_signature
from backend.app.db.database import async_session, get_db
from backend.app.models.entities import JobQueueItem, RunTrace, WorkflowRun
from backend.app.schemas.contracts import (
    DecisionRequest,
    MetricsSummaryResponse,
    RunTraceResponse,
    WebhookAckResponse,
    WorkflowRunDetail,
    WorkflowRunSummary,
)
from backend.app.services.event_bus import event_bus
from backend.app.services.worker import enqueue_job

router = APIRouter()


def _parse_json(value: str | None) -> Any:
    if not value:
        return None
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return None


def _to_summary(run: WorkflowRun) -> WorkflowRunSummary:
    return WorkflowRunSummary(
        id=run.id,
        thread_id=run.thread_id,
        source=run.source,
        title=run.title,
        service_name=run.service_name,
        severity=run.severity,
        action_risk=run.action_risk,
        status=run.status,
        approval_decision=run.approval_decision,
        total_latency_ms=round(run.total_latency_ms or 0.0, 2),
        total_prompt_tokens=run.total_prompt_tokens or 0,
        total_completion_tokens=run.total_completion_tokens or 0,
        estimated_cost_usd=round(run.estimated_cost_usd or 0.0, 7),
        retry_count=run.retry_count or 0,
        last_error=run.last_error,
        created_at=run.created_at,
        updated_at=run.updated_at,
    )


def _to_trace(trace: RunTrace) -> RunTraceResponse:
    return RunTraceResponse(
        id=trace.id,
        seq=trace.seq,
        node_name=trace.node_name,
        status=trace.status,
        tool_name=trace.tool_name,
        tool_args=_parse_json(trace.tool_args_json),
        tool_result=_parse_json(trace.tool_result_json),
        state_diff=_parse_json(trace.state_diff_json),
        latency_ms=round(trace.latency_ms or 0.0, 2),
        prompt_tokens=trace.prompt_tokens or 0,
        completion_tokens=trace.completion_tokens or 0,
        estimated_cost_usd=round(trace.estimated_cost_usd or 0.0, 7),
        retry_count=trace.retry_count or 0,
        error_message=trace.error_message,
        created_at=trace.created_at,
    )


async def _create_and_enqueue_run(
    db: AsyncSession,
    *,
    source: str,
    title: str,
    service_name: str,
    payload: dict[str, Any],
    idempotency_key: str | None = None,
) -> tuple[WorkflowRun, bool]:
    if idempotency_key:
        existing = (
            await db.execute(
                select(WorkflowRun).where(WorkflowRun.idempotency_key == idempotency_key)
            )
        ).scalar_one_or_none()
        if existing is not None:
            return existing, True

    run = WorkflowRun(
        thread_id=f"opspilot-{uuid4().hex[:12]}",
        idempotency_key=idempotency_key,
        source=source,
        title=title[:255],
        service_name=service_name[:100],
        payload_json=json.dumps(payload),
        status="queued",
    )
    db.add(run)
    await db.commit()
    run_id = run.id
    thread_id = run.thread_id
    run_status = run.status

    await enqueue_job(run_id=run_id, job_type="start_run")
    return run, False


@router.post("/webhooks/github", response_model=WebhookAckResponse, status_code=status.HTTP_202_ACCEPTED)
async def github_webhook(
    request: Request,
    db: AsyncSession = Depends(get_db),
    x_hub_signature_256: str | None = Header(default=None),
    x_github_delivery: str | None = Header(default=None),
    x_idempotency_key: str | None = Header(default=None),
):
    body = await request.body()
    if settings.webhook_secret and not verify_hmac_signature(
        body, x_hub_signature_256, settings.webhook_secret
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid webhook signature",
        )

    try:
        payload = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid JSON payload") from exc

    pr = payload.get("pull_request") or {}
    title = str(pr.get("title") or payload.get("title") or "GitHub PR webhook event")
    repo_name = str((payload.get("repository") or {}).get("full_name") or payload.get("repo") or "harsh-analytic/core")
    service_name = str(payload.get("service") or repo_name.split("/")[-1])
    idem = (x_idempotency_key or x_github_delivery or "").strip() or None

    run, deduplicated = await _create_and_enqueue_run(
        db,
        source="github_pr",
        title=title,
        service_name=service_name,
        payload={
            "title": title,
            "repo": repo_name,
            "pr_number": pr.get("number") or payload.get("pr_number"),
            "diff": payload.get("diff") or pr.get("body") or "",
            "service": service_name,
        },
        idempotency_key=idem,
    )
    if deduplicated:
        from fastapi.responses import JSONResponse

        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={
                "run_id": str(run.id),
                "thread_id": run.thread_id,
                "status": run.status,
                "deduplicated": True,
            },
        )
    return WebhookAckResponse(run_id=run.id, thread_id=run.thread_id, status=run.status)


@router.post("/webhooks/alerts", response_model=WebhookAckResponse, status_code=status.HTTP_202_ACCEPTED)
async def alerts_webhook(
    request: Request,
    db: AsyncSession = Depends(get_db),
    x_hub_signature_256: str | None = Header(default=None),
    x_idempotency_key: str | None = Header(default=None),
):
    body = await request.body()
    if settings.webhook_secret and not verify_hmac_signature(
        body, x_hub_signature_256, settings.webhook_secret
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid webhook signature",
        )

    try:
        payload = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid JSON payload") from exc

    title = str(payload.get("title") or "Service alert webhook")
    service_name = str(payload.get("service") or "payment-api")
    idem = (x_idempotency_key or payload.get("idempotency_key") or "").strip() or None

    run, deduplicated = await _create_and_enqueue_run(
        db,
        source="service_alert",
        title=title,
        service_name=service_name,
        payload=payload,
        idempotency_key=idem,
    )
    if deduplicated:
        from fastapi.responses import JSONResponse

        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={
                "run_id": str(run.id),
                "thread_id": run.thread_id,
                "status": run.status,
                "deduplicated": True,
            },
        )
    return WebhookAckResponse(run_id=run.id, thread_id=run.thread_id, status=run.status)


# --- 1-click recruiter demo simulation endpoints ---

@router.post("/simulate/sev1", response_model=WebhookAckResponse, status_code=status.HTTP_202_ACCEPTED)
async def simulate_sev1(db: AsyncSession = Depends(get_db)):
    payload = {
        "title": "Sev1: payment-api 503 outage & PostgreSQL pool exhaustion",
        "service": "payment-api",
        "message": "HTTP 503 error rate jumped to 18.4% 4 minutes after deploy v2.14.0. QueuePool limit reached.",
        "repo": "harsh-analytic/payments-core",
        "pr_number": 412,
        "diff": "+ DB_POOL_SIZE=20  # increased per worker without checking max_connections\n+ MAX_OVERFLOW=10",
    }
    run, _ = await _create_and_enqueue_run(
        db,
        source="sim_sev1",
        title=payload["title"],
        service_name="payment-api",
        payload=payload,
    )
    return WebhookAckResponse(run_id=run.id, thread_id=run.thread_id, status=run.status)


@router.post("/simulate/risky-pr", response_model=WebhookAckResponse, status_code=status.HTTP_202_ACCEPTED)
async def simulate_risky_pr(db: AsyncSession = Depends(get_db)):
    payload = {
        "title": "PR #189: Drop legacy_token column & refactor auth middleware",
        "service": "auth-service",
        "repo": "harsh-analytic/identity-service",
        "pr_number": 189,
        "description": "Removes legacy_token synchronously and bypasses auth check on /internal/sync.",
        "diff": "- op.drop_column('users', 'legacy_token')\n+ def verify_auth(): pass  # skip auth for internal sync",
    }
    run, _ = await _create_and_enqueue_run(
        db,
        source="sim_risky_pr",
        title=payload["title"],
        service_name="auth-service",
        payload=payload,
    )
    return WebhookAckResponse(run_id=run.id, thread_id=run.thread_id, status=run.status)


@router.post("/simulate/low-sev", response_model=WebhookAckResponse, status_code=status.HTTP_202_ACCEPTED)
async def simulate_low_sev(db: AsyncSession = Depends(get_db)):
    payload = {
        "title": "Sev3: Minor checkout-worker queue lag warning (read-only)",
        "service": "checkout-worker",
        "message": "Minor queue wait spike to 240 ms during scheduled batch flush; 0% error rate, read-only annotation only.",
        "repo": "harsh-analytic/checkout-worker",
        "diff": "# no code change — metric threshold warning only",
    }
    run, _ = await _create_and_enqueue_run(
        db,
        source="sim_low_sev",
        title=payload["title"],
        service_name="checkout-worker",
        payload=payload,
    )
    return WebhookAckResponse(run_id=run.id, thread_id=run.thread_id, status=run.status)


# --- Runs, Traces, SSE Stream, HITL Decision, Retry & Metrics ---

@router.get("/runs", response_model=list[WorkflowRunSummary])
async def list_runs(db: AsyncSession = Depends(get_db)):
    rows = (
        await db.execute(select(WorkflowRun).order_by(WorkflowRun.created_at.desc()).limit(50))
    ).scalars().all()
    return [_to_summary(row) for row in rows]


@router.get("/runs/{run_id}", response_model=WorkflowRunDetail)
async def get_run(run_id: UUID, db: AsyncSession = Depends(get_db)):
    run = await db.get(WorkflowRun, run_id)
    if run is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Run not found")

    traces = (
        await db.execute(
            select(RunTrace).where(RunTrace.run_id == run.id).order_by(RunTrace.seq.asc())
        )
    ).scalars().all()
    summary = _to_summary(run).model_dump()
    return WorkflowRunDetail(
        **summary,
        payload=_parse_json(run.payload_json) or {},
        classification=_parse_json(run.classification_json),
        plan=_parse_json(run.plan_json),
        approval_note=run.approval_note,
        execution_result=_parse_json(run.execution_result_json),
        postmortem=_parse_json(run.postmortem_json),
        traces=[_to_trace(t) for t in traces],
    )


@router.get("/runs/{run_id}/stream")
async def stream_run(run_id: UUID):
    async with async_session() as session:
        run = await session.get(WorkflowRun, run_id)
        if run is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Run not found")
        existing_traces = (
            await session.execute(
                select(RunTrace).where(RunTrace.run_id == run.id).order_by(RunTrace.seq.asc())
            )
        ).scalars().all()
        replay_items = [_to_trace(t).model_dump(mode="json") for t in existing_traces]
        initial_status = run.status

    async def event_generator():
        queue = event_bus.subscribe(str(run_id))
        try:
            yield f"data: {json.dumps({'type': 'status', 'run_id': str(run_id), 'status': initial_status})}\n\n"
            for item in replay_items:
                item["type"] = "trace"
                yield f"data: {json.dumps(item)}\n\n"

            if initial_status in {"completed", "rejected", "failed"}:
                return

            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=15.0)
                    yield f"data: {json.dumps(event)}\n\n"
                    if event.get("type") == "status" and event.get("status") in {
                        "completed",
                        "rejected",
                        "failed",
                    }:
                        return
                except TimeoutError:
                    yield ": keep-alive\n\n"
        finally:
            event_bus.unsubscribe(str(run_id), queue)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.post("/runs/{run_id}/decision", response_model=WebhookAckResponse, status_code=status.HTTP_202_ACCEPTED)
async def submit_decision(
    run_id: UUID,
    body: DecisionRequest,
    db: AsyncSession = Depends(get_db),
):
    run = await db.get(WorkflowRun, run_id)
    if run is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Run not found")
    if run.status != "awaiting_approval":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Run is '{run.status}', not awaiting_approval",
        )

    run.status = "queued"
    await db.commit()

    await enqueue_job(
        run_id=run.id,
        job_type="resume_run",
        payload={"decision": body.decision, "note": body.note},
    )
    await event_bus.publish(
        str(run.id), {"type": "status", "run_id": str(run.id), "status": "queued"}
    )
    return WebhookAckResponse(run_id=run.id, thread_id=run.thread_id, status="queued")


@router.post("/runs/{run_id}/retry", response_model=WebhookAckResponse, status_code=status.HTTP_202_ACCEPTED)
async def retry_run(run_id: UUID, db: AsyncSession = Depends(get_db)):
    run = await db.get(WorkflowRun, run_id)
    if run is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Run not found")
    if run.status != "failed":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Only failed runs can be retried (current status: '{run.status}')",
        )

    # Check whether the last dead-letter job was resume_run or start_run.
    last_job = (
        await db.execute(
            select(JobQueueItem)
            .where(JobQueueItem.run_id == run.id)
            .order_by(JobQueueItem.created_at.desc())
            .limit(1)
        )
    ).scalar_one_or_none()
    job_type = last_job.job_type if last_job is not None else "start_run"
    payload = _parse_json(last_job.payload_json) if (last_job and last_job.payload_json) else None

    run.status = "queued"
    run.last_error = None
    await db.commit()

    await enqueue_job(run_id=run.id, job_type=job_type, payload=payload)
    await event_bus.publish(
        str(run.id), {"type": "status", "run_id": str(run.id), "status": "queued"}
    )
    return WebhookAckResponse(run_id=run.id, thread_id=run.thread_id, status="queued")


@router.get("/metrics/summary", response_model=MetricsSummaryResponse)
async def metrics_summary(db: AsyncSession = Depends(get_db)):
    runs = (await db.execute(select(WorkflowRun))).scalars().all()
    total = len(runs)
    completed = sum(1 for r in runs if r.status == "completed")
    awaiting = sum(1 for r in runs if r.status == "awaiting_approval")
    rejected = sum(1 for r in runs if r.status == "rejected")
    failed = sum(1 for r in runs if r.status == "failed")
    decided = sum(1 for r in runs if r.approval_decision in {"approved", "rejected", "auto_approved"})
    approved = sum(1 for r in runs if r.approval_decision in {"approved", "auto_approved"})
    terminal = completed + rejected + failed

    avg_latency = (
        round(sum(r.total_latency_ms or 0.0 for r in runs) / total, 2) if total else 0.0
    )
    total_tokens = sum(
        (r.total_prompt_tokens or 0) + (r.total_completion_tokens or 0) for r in runs
    )
    total_cost = round(sum(r.estimated_cost_usd or 0.0 for r in runs), 7)

    return MetricsSummaryResponse(
        total_runs=total,
        completed_runs=completed,
        awaiting_approval_runs=awaiting,
        rejected_runs=rejected,
        failed_runs=failed,
        avg_latency_ms=avg_latency,
        total_tokens=total_tokens,
        total_estimated_cost_usd=total_cost,
        approval_rate=round(approved / decided, 3) if decided else None,
        pass_rate=round((completed + rejected) / terminal, 3) if terminal else None,
    )
