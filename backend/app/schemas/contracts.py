"""Pydantic schemas for OpsPilot API requests, responses, and structured LLM outputs."""

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field


# --- Structured LLM outputs (validated strictly inside LangGraph nodes) ---

class ClassificationOutput(BaseModel):
    severity: Literal["sev1", "sev2", "sev3"]
    category: str = Field(min_length=1, max_length=80)
    action_risk: Literal["write", "read_only"]
    dedup_fingerprint: str = Field(min_length=3, max_length=120)
    rationale: str = Field(min_length=1, max_length=500)


class RootCausePlanOutput(BaseModel):
    root_cause: str = Field(min_length=1, max_length=800)
    confidence: float = Field(ge=0.0, le=1.0)
    proposed_action: str = Field(min_length=1, max_length=600)
    rollback_plan: str = Field(min_length=1, max_length=600)
    action_type: str = Field(min_length=1, max_length=80)


class PostmortemOutput(BaseModel):
    summary: str = Field(min_length=1, max_length=800)
    root_cause: str = Field(min_length=1, max_length=800)
    impact: str = Field(min_length=1, max_length=500)
    resolution: str = Field(min_length=1, max_length=600)
    preventive_actions: list[str] = Field(min_length=1, max_length=6)


# --- API request & response schemas ---

class DecisionRequest(BaseModel):
    decision: Literal["approve", "reject"]
    note: str = Field(default="", max_length=1000)


class WebhookAckResponse(BaseModel):
    run_id: UUID
    thread_id: str
    status: str
    deduplicated: bool = False


class RunTraceResponse(BaseModel):
    id: UUID
    seq: int
    node_name: str
    status: str
    tool_name: str | None = None
    tool_args: dict[str, Any] | None = None
    tool_result: dict[str, Any] | None = None
    state_diff: dict[str, Any] | None = None
    latency_ms: float
    prompt_tokens: int
    completion_tokens: int
    estimated_cost_usd: float
    retry_count: int
    error_message: str | None = None
    created_at: datetime


class WorkflowRunSummary(BaseModel):
    id: UUID
    thread_id: str
    source: str
    title: str
    service_name: str
    severity: str
    action_risk: str
    status: str
    approval_decision: str | None = None
    total_latency_ms: float
    total_prompt_tokens: int
    total_completion_tokens: int
    estimated_cost_usd: float
    retry_count: int
    last_error: str | None = None
    created_at: datetime
    updated_at: datetime


class WorkflowRunDetail(WorkflowRunSummary):
    payload: dict[str, Any]
    classification: dict[str, Any] | None = None
    plan: dict[str, Any] | None = None
    approval_note: str | None = None
    execution_result: dict[str, Any] | None = None
    postmortem: dict[str, Any] | None = None
    traces: list[RunTraceResponse] = Field(default_factory=list)


class MetricsSummaryResponse(BaseModel):
    total_runs: int
    completed_runs: int
    awaiting_approval_runs: int
    rejected_runs: int
    failed_runs: int
    avg_latency_ms: float
    total_tokens: int
    total_estimated_cost_usd: float
    approval_rate: float | None = None
    pass_rate: float | None = None
