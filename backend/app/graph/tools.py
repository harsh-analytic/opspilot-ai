"""Bounded, deterministic operational tools invoked by the LangGraph workflow."""

from typing import Any


def search_logs(service: str, query: str) -> dict[str, Any]:
    svc = service.lower()
    if "payment" in svc or "503" in query.lower() or "outage" in query.lower():
        return {
            "tool": "search_logs",
            "service": service,
            "window": "last_15m",
            "error_rate_pct": 18.4,
            "p95_latency_ms": 4120,
            "matches": [
                "2026-12-27T00:41:02Z ERROR payment-api db_pool QueuePool limit of size 20 overflow 10 reached",
                "2026-12-27T00:41:05Z ERROR payment-api HTTP 503 POST /v1/charges timeout=5000ms (upstream pg=exhausted)",
                "2026-12-27T00:41:09Z WARN  payment-api deploy_version=v2.14.0 started 4m ago (prev=v2.13.4)",
            ],
        }
    if "auth" in svc or "pr" in query.lower() or "migration" in query.lower():
        return {
            "tool": "search_logs",
            "service": service,
            "window": "last_15m",
            "error_rate_pct": 0.2,
            "p95_latency_ms": 112,
            "matches": [
                "2026-12-27T00:39:11Z INFO  auth-service active_sessions=4210 bearer_checks=100%",
                "2026-12-27T00:39:40Z INFO  postgres legacy_token column currently read by 3 active pods",
            ],
        }
    return {
        "tool": "search_logs",
        "service": service,
        "window": "last_15m",
        "error_rate_pct": 0.0,
        "p95_latency_ms": 240,
        "matches": [
            "2026-12-27T00:40:18Z WARN  checkout-worker queue_wait_ms=240 threshold=200 (batch flush window)",
            "2026-12-27T00:40:55Z INFO  checkout-worker dead_letter_count=0 throughput_rps=148",
        ],
    }


def inspect_git_diff(repo: str, pr_number: int | None, diff_snippet: str) -> dict[str, Any]:
    snippet = diff_snippet or ""
    lower = snippet.lower()
    findings: list[dict[str, str]] = []

    if "drop column" in lower or "drop table" in lower:
        findings.append(
            {
                "severity": "high",
                "rule": "destructive-migration",
                "detail": "Detected synchronous DROP COLUMN/TABLE without expand-and-contract rollout.",
            }
        )
    if "auth" in lower and ("pass" in lower or "skip" in lower or "disabled" in lower or "remove" in lower):
        findings.append(
            {
                "severity": "critical",
                "rule": "auth-bypass-risk",
                "detail": "Diff modifies or disables authentication check on a backend route.",
            }
        )
    if "pool_size" in lower or "max_overflow" in lower:
        findings.append(
            {
                "severity": "high",
                "rule": "db-connection-budget",
                "detail": "Connection pool limit raised; verify total workers * pool_size < PostgreSQL max_connections.",
            }
        )
    if "create index" in lower and "concurrently" not in lower:
        findings.append(
            {
                "severity": "medium",
                "rule": "blocking-index-build",
                "detail": "CREATE INDEX missing CONCURRENTLY may lock writes on large tables.",
            }
        )

    return {
        "tool": "inspect_git_diff",
        "repo": repo,
        "pr_number": pr_number,
        "risk_score": min(100, len(findings) * 40 + (10 if snippet else 0)),
        "findings": findings
        or [
            {
                "severity": "low",
                "rule": "no-blocking-pattern",
                "detail": "No destructive schema, auth bypass, or pool saturation pattern detected in diff.",
            }
        ],
    }


def lookup_runbook(service: str, keywords: str) -> dict[str, Any]:
    svc = service.lower()
    if "payment" in svc or "503" in keywords.lower():
        return {
            "tool": "lookup_runbook",
            "runbook_id": "RB-PAY-014",
            "title": "Payment API Connection Pool Exhaustion",
            "escalation_sla": "Page on-call SRE within 5 minutes",
            "recommended_command": "kubectl rollout undo deployment/payment-api --to-revision=v2.13.4",
            "requires_human_approval": True,
        }
    if "auth" in svc or "migration" in keywords.lower() or "pr" in keywords.lower():
        return {
            "tool": "lookup_runbook",
            "runbook_id": "RB-REL-008",
            "title": "Destructive Schema & Auth PR Guardrail",
            "escalation_sla": "Block merge immediately and notify Tech Lead",
            "recommended_command": "gh pr review --request-changes --label do-not-merge",
            "requires_human_approval": True,
        }
    return {
        "tool": "lookup_runbook",
        "runbook_id": "RB-OBS-021",
        "title": "Checkout Worker Minor Latency Spike",
        "escalation_sla": "Read-only annotation; escalate only if lag > 500 ms for 10 min",
        "recommended_command": "annotate-alert --severity=sev3 --action=observe",
        "requires_human_approval": False,
    }
