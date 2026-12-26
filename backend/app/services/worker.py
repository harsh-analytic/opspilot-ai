"""PostgreSQL-backed async job queue worker using FOR UPDATE SKIP LOCKED."""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

from langgraph.types import Command
from sqlalchemy import select

from backend.app.core.config import settings
from backend.app.db.database import async_session
from backend.app.models.entities import JobQueueItem, WorkflowRun
from backend.app.services.event_bus import event_bus

logger = logging.getLogger("opspilot.worker")


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


async def enqueue_job(
    *,
    run_id: UUID,
    job_type: str,
    payload: dict[str, Any] | None = None,
    max_attempts: int | None = None,
) -> JobQueueItem:
    async with async_session() as session:
        job = JobQueueItem(
            run_id=run_id,
            job_type=job_type,
            payload_json=json.dumps(payload) if payload is not None else None,
            status="pending",
            attempts=0,
            max_attempts=max_attempts or settings.worker_max_attempts,
            next_run_at=_utcnow(),
        )
        session.add(job)
        await session.commit()
        return job


async def claim_next_job() -> JobQueueItem | None:
    now = _utcnow()
    async with async_session() as session:
        stmt = (
            select(JobQueueItem)
            .where(
                JobQueueItem.status == "pending",
                JobQueueItem.next_run_at <= now,
            )
            .order_by(JobQueueItem.created_at.asc())
            .limit(1)
        )
        if settings.is_postgres:
            stmt = stmt.with_for_update(skip_locked=True)

        job = (await session.execute(stmt)).scalar_one_or_none()
        if job is None:
            return None

        job.status = "processing"
        job.attempts += 1
        job.updated_at = now
        await session.commit()
        await session.refresh(job)
        return job


async def process_job(job: JobQueueItem, graph: Any) -> str:
    async with async_session() as session:
        run = await session.get(WorkflowRun, job.run_id)
        if run is None:
            job_row = await session.get(JobQueueItem, job.id)
            if job_row:
                job_row.status = "dead_letter"
                job_row.last_error = "Associated workflow run not found"
                await session.commit()
            return "missing_run"

        run.status = "running"
        run.last_error = None
        run_id_str = str(run.id)
        thread_id = run.thread_id
        initial_state = {
            "run_id": run_id_str,
            "thread_id": thread_id,
            "source": run.source,
            "title": run.title,
            "service_name": run.service_name,
            "raw_payload": json.loads(run.payload_json),
        }
        await session.commit()

    await event_bus.publish(run_id_str, {"type": "status", "run_id": run_id_str, "status": "running"})

    config = {"configurable": {"thread_id": thread_id}}

    try:
        if job.job_type == "resume_run":
            decision_payload = json.loads(job.payload_json or "{}")
            await graph.ainvoke(Command(resume=decision_payload), config=config)
        else:
            await graph.ainvoke(initial_state, config=config)

        snapshot = await graph.aget_state(config)
        has_interrupt = bool(snapshot.next) and any(
            getattr(task, "interrupts", None) for task in (snapshot.tasks or ())
        )

        if has_interrupt:
            final_status = "awaiting_approval"
        else:
            values = snapshot.values or {}
            if values.get("approval_status") == "rejected":
                final_status = "rejected"
            else:
                final_status = "completed"

        async with async_session() as session:
            run = await session.get(WorkflowRun, job.run_id)
            job_row = await session.get(JobQueueItem, job.id)
            if run is not None:
                run.status = final_status
                run.updated_at = _utcnow()
            if job_row is not None:
                job_row.status = "done"
                job_row.updated_at = _utcnow()
            await session.commit()

        await event_bus.publish(
            run_id_str,
            {"type": "status", "run_id": run_id_str, "status": final_status},
        )
        return final_status

    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {str(exc)[:400]}"
        logger.warning("worker_job_failed job_id=%s attempt=%d/%d err=%s", job.id, job.attempts, job.max_attempts, err_msg)

        is_dead_letter = job.attempts >= job.max_attempts
        async with async_session() as session:
            run = await session.get(WorkflowRun, job.run_id)
            job_row = await session.get(JobQueueItem, job.id)
            if job_row is not None:
                job_row.last_error = err_msg
                job_row.updated_at = _utcnow()
                if is_dead_letter:
                    job_row.status = "dead_letter"
                else:
                    delay_seconds = 2 ** job.attempts
                    job_row.status = "pending"
                    job_row.next_run_at = _utcnow() + timedelta(seconds=delay_seconds)
            if run is not None:
                run.retry_count = (run.retry_count or 0) + 1
                run.last_error = err_msg
                run.status = "failed" if is_dead_letter else "queued"
                run.updated_at = _utcnow()
            await session.commit()

        await event_bus.publish(
            run_id_str,
            {
                "type": "status",
                "run_id": run_id_str,
                "status": "failed" if is_dead_letter else "queued",
                "error": err_msg,
            },
        )
        return "dead_letter" if is_dead_letter else "retry_scheduled"


class BackgroundWorker:
    def __init__(self) -> None:
        self._task: asyncio.Task | None = None
        self._stop_event: asyncio.Event | None = None
        self.running = False
        self.graph: Any = None

    def start(self, graph: Any) -> None:
        self.graph = graph
        self._stop_event = asyncio.Event()
        self._task = asyncio.create_task(self._loop(), name="opspilot-worker")
        self.running = True

    async def stop(self) -> None:
        if self._stop_event is not None:
            self._stop_event.set()
        self.running = False
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def _loop(self) -> None:
        logger.info("OpsPilot background worker started (poll=%.2fs)", settings.worker_poll_interval_seconds)
        stop_event = self._stop_event
        while stop_event is not None and not stop_event.is_set():
            try:
                job = await claim_next_job()
                if job is not None:
                    await process_job(job, self.graph)
                    continue
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("worker_loop_error")
            try:
                await asyncio.wait_for(
                    stop_event.wait(),
                    timeout=settings.worker_poll_interval_seconds,
                )
            except TimeoutError:
                continue


worker = BackgroundWorker()
