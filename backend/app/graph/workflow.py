"""Stateful LangGraph Incident & PR Triage workflow with HITL interrupt and per-node tracing."""

from __future__ import annotations

import json
import time
from typing import Any, Literal, TypedDict
from uuid import UUID

from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt
from sqlalchemy import func, select

from backend.app.db.database import async_session
from backend.app.graph.tools import inspect_git_diff, lookup_runbook, search_logs
from backend.app.models.entities import RunTrace, WorkflowRun
from backend.app.schemas.contracts import (
    ClassificationOutput,
    PostmortemOutput,
    RootCausePlanOutput,
)
from backend.app.services.event_bus import event_bus
from backend.app.services.llm_provider import StructuredLlmProvider, get_llm_provider


GRAPH_NODES = [
    "ingest",
    "classify_and_deduplicate",
    "gather_context",
    "propose_root_cause_and_plan",
    "approval_gate",
    "execute_action",
    "generate_postmortem",
]


class OpsPilotState(TypedDict, total=False):
    run_id: str
    thread_id: str
    source: str
    title: str
    service_name: str
    raw_payload: dict[str, Any]
    severity: str
    category: str
    action_risk: str
    dedup_fingerprint: str
    classification: dict[str, Any]
    tool_outputs: dict[str, Any]
    root_cause: str
    confidence: float
    proposed_action: str
    rollback_plan: str
    action_type: str
    plan: dict[str, Any]
    approval_status: str
    approval_note: str
    execution_output: dict[str, Any]
    postmortem: dict[str, Any]


async def _record_trace(
    *,
    run_id: str,
    thread_id: str,
    node_name: str,
    status: str,
    latency_ms: float,
    prompt_tokens: int = 0,
    completion_tokens: int = 0,
    estimated_cost_usd: float = 0.0,
    retry_count: int = 0,
    tool_name: str | None = None,
    tool_args: dict[str, Any] | None = None,
    tool_result: dict[str, Any] | None = None,
    state_diff: dict[str, Any] | None = None,
    error_message: str | None = None,
) -> dict[str, Any]:
    run_uuid = UUID(run_id)
    async with async_session() as session:
        current_seq = (
            await session.execute(
                select(func.coalesce(func.max(RunTrace.seq), 0)).where(RunTrace.run_id == run_uuid)
            )
        ).scalar_one()
        seq = int(current_seq) + 1
        trace = RunTrace(
            run_id=run_uuid,
            thread_id=thread_id,
            seq=seq,
            node_name=node_name,
            status=status,
            tool_name=tool_name,
            tool_args_json=json.dumps(tool_args) if tool_args is not None else None,
            tool_result_json=json.dumps(tool_result) if tool_result is not None else None,
            state_diff_json=json.dumps(state_diff) if state_diff is not None else None,
            latency_ms=round(latency_ms, 2),
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            estimated_cost_usd=estimated_cost_usd,
            retry_count=retry_count,
            error_message=error_message,
        )
        session.add(trace)

        run = await session.get(WorkflowRun, run_uuid)
        if run is not None:
            run.total_latency_ms = round((run.total_latency_ms or 0.0) + latency_ms, 2)
            run.total_prompt_tokens = (run.total_prompt_tokens or 0) + prompt_tokens
            run.total_completion_tokens = (run.total_completion_tokens or 0) + completion_tokens
            run.estimated_cost_usd = round(
                (run.estimated_cost_usd or 0.0) + estimated_cost_usd, 7
            )
            if state_diff:
                if "severity" in state_diff:
                    run.severity = str(state_diff["severity"])
                if "action_risk" in state_diff:
                    run.action_risk = str(state_diff["action_risk"])
                if "classification" in state_diff:
                    run.classification_json = json.dumps(state_diff["classification"])
                if "plan" in state_diff:
                    run.plan_json = json.dumps(state_diff["plan"])
                if "approval_status" in state_diff:
                    run.approval_decision = str(state_diff["approval_status"])
                if "approval_note" in state_diff:
                    run.approval_note = str(state_diff["approval_note"])
                if "execution_output" in state_diff:
                    run.execution_result_json = json.dumps(state_diff["execution_output"])
                if "postmortem" in state_diff:
                    run.postmortem_json = json.dumps(state_diff["postmortem"])
        await session.commit()
        await session.refresh(trace)

        payload = {
            "type": "trace",
            "id": str(trace.id),
            "run_id": run_id,
            "seq": seq,
            "node_name": node_name,
            "status": status,
            "tool_name": tool_name,
            "tool_args": tool_args,
            "tool_result": tool_result,
            "state_diff": state_diff,
            "latency_ms": trace.latency_ms,
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "estimated_cost_usd": estimated_cost_usd,
            "retry_count": retry_count,
            "error_message": error_message,
            "created_at": trace.created_at.isoformat(),
        }

    await event_bus.publish(run_id, payload)
    return payload


def build_opspilot_graph(
    *,
    checkpointer: Any,
    llm_provider: StructuredLlmProvider | None = None,
):
    """Build and compile the explicit LangGraph StateGraph with durable checkpointer."""

    def _provider() -> StructuredLlmProvider:
        return llm_provider if llm_provider is not None else get_llm_provider()

    async def ingest_node(state: OpsPilotState) -> dict[str, Any]:
        t0 = time.perf_counter()
        raw = state.get("raw_payload") or {}
        service = state.get("service_name") or str(raw.get("service") or "unknown-service")
        title = state.get("title") or str(raw.get("title") or "Untitled event")
        diff = {
            "service_name": service,
            "title": title,
            "source": state.get("source", "webhook"),
            "ingested_keys": sorted(raw.keys()),
        }
        await _record_trace(
            run_id=state["run_id"],
            thread_id=state["thread_id"],
            node_name="ingest",
            status="completed",
            latency_ms=(time.perf_counter() - t0) * 1000,
            state_diff=diff,
        )
        return {"service_name": service, "title": title}

    async def classify_and_deduplicate_node(state: OpsPilotState) -> dict[str, Any]:
        t0 = time.perf_counter()
        raw = state.get("raw_payload") or {}
        result = await _provider().generate_json(
            task="classify",
            system_prompt=(
                "You are OpsPilot, an SRE incident & PR triage agent. "
                "Classify the event strictly as JSON with keys: "
                '{"severity":"sev1|sev2|sev3","category":"...","action_risk":"write|read_only",'
                '"dedup_fingerprint":"service:short-slug","rationale":"..."}. '
                "Use action_risk='write' for outages, rollbacks, destructive migrations, or auth changes. "
                "Use severity='sev3' and action_risk='read_only' only for minor non-breaking warnings."
            ),
            user_prompt=(
                f"Source: {state.get('source')}\n"
                f"Title: {state.get('title')}\n"
                f"Service: {state.get('service_name')}\n"
                f"Payload: {json.dumps(raw)[:3000]}"
            ),
            schema=ClassificationOutput,
        )
        cls_data = result.data
        diff = {
            "severity": cls_data["severity"],
            "category": cls_data["category"],
            "action_risk": cls_data["action_risk"],
            "dedup_fingerprint": cls_data["dedup_fingerprint"],
            "classification": cls_data,
        }
        await _record_trace(
            run_id=state["run_id"],
            thread_id=state["thread_id"],
            node_name="classify_and_deduplicate",
            status="completed",
            latency_ms=(time.perf_counter() - t0) * 1000,
            prompt_tokens=result.prompt_tokens,
            completion_tokens=result.completion_tokens,
            estimated_cost_usd=result.estimated_cost_usd,
            retry_count=result.retries,
            state_diff=diff,
        )
        return diff

    async def gather_context_node(state: OpsPilotState) -> dict[str, Any]:
        raw = state.get("raw_payload") or {}
        service = state.get("service_name", "unknown-service")
        query_text = f"{state.get('title', '')} {raw.get('message', '')} {raw.get('description', '')}"
        repo = str(raw.get("repo") or "harsh-analytic/core-services")
        pr_number = raw.get("pr_number")
        diff_snippet = str(raw.get("diff") or "")

        tool_specs = [
            ("search_logs", {"service": service, "query": query_text[:200]}, lambda: search_logs(service, query_text)),
            (
                "inspect_git_diff",
                {"repo": repo, "pr_number": pr_number, "diff_snippet": diff_snippet[:500]},
                lambda: inspect_git_diff(repo, pr_number, diff_snippet),
            ),
            ("lookup_runbook", {"service": service, "keywords": query_text[:200]}, lambda: lookup_runbook(service, query_text)),
        ]

        tool_outputs: dict[str, Any] = {}
        for tool_name, tool_args, fn in tool_specs:
            t0 = time.perf_counter()
            output = fn()
            tool_outputs[tool_name] = output
            await _record_trace(
                run_id=state["run_id"],
                thread_id=state["thread_id"],
                node_name="gather_context",
                status="completed",
                latency_ms=(time.perf_counter() - t0) * 1000,
                tool_name=tool_name,
                tool_args=tool_args,
                tool_result=output,
                state_diff={"tool_completed": tool_name},
            )

        return {"tool_outputs": tool_outputs}

    async def propose_root_cause_and_plan_node(state: OpsPilotState) -> dict[str, Any]:
        t0 = time.perf_counter()
        result = await _provider().generate_json(
            task="plan",
            system_prompt=(
                "You are OpsPilot proposing a grounded root cause and remediation plan. "
                "Base your analysis strictly on the tool outputs provided. "
                "Return JSON only with keys: "
                '{"root_cause":"...","confidence":0.0,"proposed_action":"...",'
                '"rollback_plan":"...","action_type":"rollback_deployment|block_pr_merge|annotate_alert"}.'
            ),
            user_prompt=(
                f"Event: {state.get('title')} (service={state.get('service_name')}, "
                f"severity={state.get('severity')}, risk={state.get('action_risk')})\n"
                f"Tool Outputs: {json.dumps(state.get('tool_outputs') or {})[:4500]}"
            ),
            schema=RootCausePlanOutput,
        )
        plan = result.data
        diff = {
            "root_cause": plan["root_cause"],
            "confidence": plan["confidence"],
            "proposed_action": plan["proposed_action"],
            "rollback_plan": plan["rollback_plan"],
            "action_type": plan["action_type"],
            "plan": plan,
        }
        await _record_trace(
            run_id=state["run_id"],
            thread_id=state["thread_id"],
            node_name="propose_root_cause_and_plan",
            status="completed",
            latency_ms=(time.perf_counter() - t0) * 1000,
            prompt_tokens=result.prompt_tokens,
            completion_tokens=result.completion_tokens,
            estimated_cost_usd=result.estimated_cost_usd,
            retry_count=result.retries,
            state_diff=diff,
        )
        return diff

    async def approval_gate_node(state: OpsPilotState) -> dict[str, Any]:
        t0 = time.perf_counter()
        severity = state.get("severity", "sev2")
        action_risk = state.get("action_risk", "write")

        # Low-severity read-only events proceed automatically along the conditional path.
        if severity == "sev3" and action_risk == "read_only":
            diff = {
                "approval_status": "auto_approved",
                "approval_note": "Auto-approved low-severity read-only annotation.",
            }
            await _record_trace(
                run_id=state["run_id"],
                thread_id=state["thread_id"],
                node_name="approval_gate",
                status="completed",
                latency_ms=(time.perf_counter() - t0) * 1000,
                state_diff=diff,
            )
            return diff

        # Record pause state before calling LangGraph's real interrupt().
        # Note: interrupt() pauses graph execution & replays this node on resume,
        # so emit the "paused" trace only if it hasn't been recorded yet.
        interrupt_payload = {
            "run_id": state["run_id"],
            "thread_id": state["thread_id"],
            "severity": severity,
            "action_risk": action_risk,
            "root_cause": state.get("root_cause"),
            "proposed_action": state.get("proposed_action"),
            "rollback_plan": state.get("rollback_plan"),
        }
        async with async_session() as session:
            already_paused = (
                await session.execute(
                    select(RunTrace.id).where(
                        RunTrace.run_id == UUID(state["run_id"]),
                        RunTrace.node_name == "approval_gate",
                        RunTrace.status == "paused",
                    )
                )
            ).first()
        if already_paused is None:
            await _record_trace(
                run_id=state["run_id"],
                thread_id=state["thread_id"],
                node_name="approval_gate",
                status="paused",
                latency_ms=(time.perf_counter() - t0) * 1000,
                state_diff={"awaiting_human_decision": True, "interrupt": interrupt_payload},
            )

        # True LangGraph HITL interrupt persisted in checkpointer state!
        human_response = interrupt(interrupt_payload)
        decision = "approved" if (human_response or {}).get("decision") == "approve" else "rejected"
        note = str((human_response or {}).get("note") or "").strip()

        diff = {
            "approval_status": decision,
            "approval_note": note or (
                "Approved by reviewer." if decision == "approved" else "Rejected by reviewer."
            ),
        }
        await _record_trace(
            run_id=state["run_id"],
            thread_id=state["thread_id"],
            node_name="approval_gate",
            status="completed",
            latency_ms=(time.perf_counter() - t0) * 1000,
            state_diff=diff,
        )
        return diff

    def route_after_approval(
        state: OpsPilotState,
    ) -> Literal["execute_action", "generate_postmortem"]:
        if state.get("approval_status") in {"approved", "auto_approved"}:
            return "execute_action"
        return "generate_postmortem"

    async def execute_action_node(state: OpsPilotState) -> dict[str, Any]:
        t0 = time.perf_counter()
        action_type = state.get("action_type") or "annotate_alert"
        receipt = {
            "executed": True,
            "action_type": action_type,
            "action": state.get("proposed_action"),
            "approval_status": state.get("approval_status"),
            "simulated_target": state.get("service_name"),
            "result": f"Action '{action_type}' executed successfully (safe sandbox mode).",
        }
        await _record_trace(
            run_id=state["run_id"],
            thread_id=state["thread_id"],
            node_name="execute_action",
            status="completed",
            latency_ms=(time.perf_counter() - t0) * 1000,
            tool_name=action_type,
            tool_args={"service": state.get("service_name"), "action": state.get("proposed_action")},
            tool_result=receipt,
            state_diff={"execution_output": receipt},
        )
        return {"execution_output": receipt}

    async def generate_postmortem_node(state: OpsPilotState) -> dict[str, Any]:
        t0 = time.perf_counter()
        approval_status = state.get("approval_status", "approved")
        result = await _provider().generate_json(
            task="postmortem",
            system_prompt=(
                "You are OpsPilot generating a concise, blameless incident/PR post-mortem. "
                "Return JSON only with keys: "
                '{"summary":"...","root_cause":"...","impact":"...",'
                '"resolution":"...","preventive_actions":["...","..."]}.'
            ),
            user_prompt=(
                f"Title: {state.get('title')}\n"
                f"Service: {state.get('service_name')}\n"
                f"Severity: {state.get('severity')}\n"
                f"approval_status: {approval_status}\n"
                f"decision={approval_status}\n"
                f"Approval note: {state.get('approval_note')}\n"
                f"Root cause: {state.get('root_cause')}\n"
                f"Proposed action: {state.get('proposed_action')}\n"
                f"Execution output: {json.dumps(state.get('execution_output') or {})}"
            ),
            schema=PostmortemOutput,
        )
        postmortem = result.data
        await _record_trace(
            run_id=state["run_id"],
            thread_id=state["thread_id"],
            node_name="generate_postmortem",
            status="completed",
            latency_ms=(time.perf_counter() - t0) * 1000,
            prompt_tokens=result.prompt_tokens,
            completion_tokens=result.completion_tokens,
            estimated_cost_usd=result.estimated_cost_usd,
            retry_count=result.retries,
            state_diff={"postmortem": postmortem},
        )
        return {"postmortem": postmortem}

    builder = StateGraph(OpsPilotState)
    builder.add_node("ingest", ingest_node)
    builder.add_node("classify_and_deduplicate", classify_and_deduplicate_node)
    builder.add_node("gather_context", gather_context_node)
    builder.add_node("propose_root_cause_and_plan", propose_root_cause_and_plan_node)
    builder.add_node("approval_gate", approval_gate_node)
    builder.add_node("execute_action", execute_action_node)
    builder.add_node("generate_postmortem", generate_postmortem_node)

    builder.add_edge(START, "ingest")
    builder.add_edge("ingest", "classify_and_deduplicate")
    builder.add_edge("classify_and_deduplicate", "gather_context")
    builder.add_edge("gather_context", "propose_root_cause_and_plan")
    builder.add_edge("propose_root_cause_and_plan", "approval_gate")
    builder.add_conditional_edges(
        "approval_gate",
        route_after_approval,
        {
            "execute_action": "execute_action",
            "generate_postmortem": "generate_postmortem",
        },
    )
    builder.add_edge("execute_action", "generate_postmortem")
    builder.add_edge("generate_postmortem", END)

    return builder.compile(checkpointer=checkpointer)
