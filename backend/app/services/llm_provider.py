"""Structured-output LLM provider layer with Groq adapter and deterministic mock for tests/CI."""

import asyncio
import json
import logging
import socket
import time
from dataclasses import dataclass
from typing import Protocol, TypeVar
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from pydantic import BaseModel, ValidationError

from backend.app.core.config import settings

logger = logging.getLogger("opspilot.llm")
T = TypeVar("T", bound=BaseModel)

# Approximate pricing metadata for observability dashboards (labeled estimated in UI).
_PROMPT_COST_PER_TOKEN = 0.15 / 1_000_000
_COMPLETION_COST_PER_TOKEN = 0.60 / 1_000_000


class LlmProviderError(RuntimeError):
    """Raised when structured LLM generation fails after retries."""


@dataclass(frozen=True)
class LlmResult:
    data: dict
    prompt_tokens: int
    completion_tokens: int
    estimated_cost_usd: float
    model: str
    retries: int


class StructuredLlmProvider(Protocol):
    async def generate_json(
        self,
        *,
        task: str,
        system_prompt: str,
        user_prompt: str,
        schema: type[T],
    ) -> LlmResult: ...


def _estimate_cost(prompt_tokens: int, completion_tokens: int) -> float:
    return round(
        prompt_tokens * _PROMPT_COST_PER_TOKEN + completion_tokens * _COMPLETION_COST_PER_TOKEN,
        7,
    )


class GroqLlmProvider:
    """OpenAI-compatible Groq JSON-mode client using Python stdlib with retry + backoff."""

    def __init__(
        self,
        *,
        api_key: str | None = None,
        model: str | None = None,
        base_url: str | None = None,
        timeout_seconds: int | None = None,
        max_attempts: int = 3,
    ) -> None:
        self.api_key = (api_key if api_key is not None else settings.groq_api_key) or ""
        self.model = model or settings.groq_model
        self.base_url = (base_url or settings.groq_base_url).rstrip("/")
        self.timeout_seconds = timeout_seconds or settings.llm_timeout_seconds
        self.max_attempts = max_attempts

    async def generate_json(
        self,
        *,
        task: str,
        system_prompt: str,
        user_prompt: str,
        schema: type[T],
    ) -> LlmResult:
        return await asyncio.to_thread(
            self._generate_sync,
            task,
            system_prompt,
            user_prompt,
            schema,
        )

    def _generate_sync(
        self,
        task: str,
        system_prompt: str,
        user_prompt: str,
        schema: type[T],
    ) -> LlmResult:
        if not self.api_key.strip():
            raise LlmProviderError("GROQ_API_KEY is not configured")

        payload = json.dumps(
            {
                "model": self.model,
                "temperature": 0,
                "max_tokens": settings.llm_max_tokens,
                "response_format": {"type": "json_object"},
                "messages": [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_prompt},
                ],
            }
        ).encode("utf-8")

        last_error: Exception | None = None
        for attempt in range(1, self.max_attempts + 1):
            request = Request(
                f"{self.base_url}/chat/completions",
                data=payload,
                headers={
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                    "User-Agent": "opspilot-api/1.0",
                    "Authorization": f"Bearer {self.api_key}",
                },
                method="POST",
            )
            try:
                with urlopen(request, timeout=self.timeout_seconds) as response:  # noqa: S310
                    raw_body = response.read()
                parsed = json.loads(raw_body)
                content = parsed["choices"][0]["message"]["content"]
                usage = parsed.get("usage") or {}
                prompt_tokens = int(usage.get("prompt_tokens") or max(1, len(user_prompt) // 4))
                completion_tokens = int(
                    usage.get("completion_tokens") or max(1, len(str(content)) // 4)
                )
                obj = json.loads(content)
                validated = schema.model_validate(obj)
                return LlmResult(
                    data=validated.model_dump(),
                    prompt_tokens=prompt_tokens,
                    completion_tokens=completion_tokens,
                    estimated_cost_usd=_estimate_cost(prompt_tokens, completion_tokens),
                    model=self.model,
                    retries=attempt - 1,
                )
            except HTTPError as exc:
                err_code = "unknown"
                try:
                    err_body = json.loads(exc.read().decode("utf-8", errors="ignore"))
                    err_code = str((err_body.get("error") or {}).get("code") or "unknown")
                except Exception:
                    pass
                logger.warning(
                    "groq_http_error task=%s status=%s code=%s attempt=%d",
                    task,
                    exc.code,
                    err_code,
                    attempt,
                )
                last_error = exc
                if exc.code not in {429, 500, 502, 503, 504} or attempt >= self.max_attempts:
                    raise LlmProviderError(
                        f"Groq request failed ({exc.code}, {err_code})"
                    ) from exc
            except (
                URLError,
                TimeoutError,
                socket.timeout,
                OSError,
                json.JSONDecodeError,
                ValidationError,
                KeyError,
                IndexError,
                TypeError,
            ) as exc:
                logger.warning(
                    "groq_error task=%s type=%s attempt=%d",
                    task,
                    type(exc).__name__,
                    attempt,
                )
                last_error = exc
                if attempt >= self.max_attempts:
                    raise LlmProviderError(f"Groq structured output failed: {type(exc).__name__}") from exc

            time.sleep(0.5 * (2 ** (attempt - 1)))

        raise LlmProviderError(f"Groq request failed: {type(last_error).__name__}")


class MockLlmProvider:
    """Deterministic structured provider for automated tests, CI, and offline local demos."""

    async def generate_json(
        self,
        *,
        task: str,
        system_prompt: str,
        user_prompt: str,
        schema: type[T],
    ) -> LlmResult:
        await asyncio.sleep(0.08)
        lower = user_prompt.lower()

        if task == "classify":
            if "sev1" in lower or "503" in lower or "outage" in lower or "pool" in lower:
                data = {
                    "severity": "sev1",
                    "category": "service_outage",
                    "action_risk": "write",
                    "dedup_fingerprint": "payment-api:pg-pool-exhaustion",
                    "rationale": "Sustained HTTP 503 spike with connection pool saturation impacts live checkout traffic.",
                }
            elif "drop column" in lower or "pr" in lower or "migration" in lower or "auth" in lower:
                data = {
                    "severity": "sev2",
                    "category": "risky_pr",
                    "action_risk": "write",
                    "dedup_fingerprint": "auth-service:destructive-migration-pr",
                    "rationale": "PR introduces a destructive schema change and removes auth guard checks without expand-and-contract.",
                }
            else:
                data = {
                    "severity": "sev3",
                    "category": "latency_warning",
                    "action_risk": "read_only",
                    "dedup_fingerprint": "checkout-worker:minor-queue-lag",
                    "rationale": "Isolated minor latency warning with zero error-rate breach; safe for read-only annotation.",
                }
        elif task == "plan":
            if "payment-api" in lower or "pool" in lower or "503" in lower:
                data = {
                    "root_cause": "Release v2.14.0 doubled per-worker SQLAlchemy pool_size, exhausting PostgreSQL max_connections and causing 503 checkout timeouts.",
                    "confidence": 0.91,
                    "proposed_action": "Rollback payment-api deployment from v2.14.0 to v2.13.4 and cap DB pool_size=5 per worker.",
                    "rollback_plan": "Re-apply v2.14.0 tag with DB_POOL_SIZE=5 and monitor p95 latency + active connections for 15 minutes.",
                    "action_type": "rollback_deployment",
                }
            elif "drop column" in lower or "migration" in lower or "pr #" in lower:
                data = {
                    "root_cause": "PR executes DROP COLUMN users.legacy_token synchronously in the same release and skips bearer-token enforcement on /internal/sync.",
                    "confidence": 0.94,
                    "proposed_action": "Post blocking PR review comment, apply do-not-merge label, and request expand-and-contract migration split.",
                    "rollback_plan": "Remove do-not-merge label once auth middleware test and dual-write migration PR pass CI.",
                    "action_type": "block_pr_merge",
                }
            else:
                data = {
                    "root_cause": "Periodic background batch flush briefly increased checkout-worker queue wait time to 240 ms without dropping jobs.",
                    "confidence": 0.84,
                    "proposed_action": "Annotate alert with baseline context and attach observability dashboard link (read-only).",
                    "rollback_plan": "No state mutation performed; close annotation if queue lag remains below 500 ms.",
                    "action_type": "annotate_alert",
                }
        else:
            rejected = "decision=rejected" in lower or "approval_status: rejected" in lower
            if rejected:
                data = {
                    "summary": "High-risk remediation was paused at the HITL approval gate and rejected by the reviewer; no automated write action was executed.",
                    "root_cause": "Automated triage flagged elevated risk requiring human review before changing production state.",
                    "impact": "No automated mutation performed; incident/PR remains open for manual engineering handling.",
                    "resolution": "Reviewer rejected automated action; routed to manual triage queue with full tool telemetry preserved.",
                    "preventive_actions": [
                        "Review captured logs and git diff findings with the owning team.",
                        "Refine remediation plan or apply scoped manual patch.",
                        "Update runbook thresholds if false-positive risk was identified.",
                    ],
                }
            else:
                data = {
                    "summary": "OpsPilot triaged the event with LangGraph tool-calling, verified context against logs/diff/runbooks, executed the approved action, and closed the loop.",
                    "root_cause": "See verified root-cause assessment and supporting tool traces recorded in PostgreSQL.",
                    "impact": "Automated mitigation constrained blast radius and captured an auditable trace of every tool call and decision.",
                    "resolution": "Approved action executed cleanly and recorded in the workflow receipt.",
                    "preventive_actions": [
                        "Add pre-merge CI guardrails covering DB pool sizing and destructive migrations.",
                        "Verify runbook rollback commands during quarterly game-day drills.",
                        "Track alert noise and approval-gate accuracy via the Observability bar.",
                    ],
                }

        validated = schema.model_validate(data)
        prompt_tokens = max(40, len(user_prompt) // 4)
        completion_tokens = max(40, len(json.dumps(data)) // 4)
        return LlmResult(
            data=validated.model_dump(),
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            estimated_cost_usd=_estimate_cost(prompt_tokens, completion_tokens),
            model="mock-deterministic-v1",
            retries=0,
        )


def get_llm_provider() -> StructuredLlmProvider:
    if settings.active_llm_provider == "mock":
        return MockLlmProvider()
    if settings.active_llm_provider == "groq":
        return GroqLlmProvider()
    raise LlmProviderError(f"Unsupported LLM_PROVIDER: {settings.active_llm_provider}")
