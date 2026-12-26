const RAW_BASE =
  import.meta.env.VITE_API_URL || import.meta.env.VITE_API_BASE_URL || '/api'
export const API_BASE = RAW_BASE.replace(/\/+$/, '')

export interface HealthResponse {
  status: 'ok' | 'degraded'
  service: string
  version: string
  database: 'ok' | 'unavailable'
  checkpointer: string
  worker_running: boolean
  llm_provider: string
  model: string
}

export interface RunTrace {
  id: string
  seq: number
  node_name: string
  status: 'completed' | 'paused' | 'failed'
  tool_name: string | null
  tool_args: Record<string, unknown> | null
  tool_result: Record<string, unknown> | null
  state_diff: Record<string, unknown> | null
  latency_ms: number
  prompt_tokens: number
  completion_tokens: number
  estimated_cost_usd: number
  retry_count: number
  error_message: string | null
  created_at: string
}

export interface WorkflowRunSummary {
  id: string
  thread_id: string
  source: string
  title: string
  service_name: string
  severity: string
  action_risk: string
  status: 'queued' | 'running' | 'awaiting_approval' | 'completed' | 'rejected' | 'failed'
  approval_decision: string | null
  total_latency_ms: number
  total_prompt_tokens: number
  total_completion_tokens: number
  estimated_cost_usd: number
  retry_count: number
  last_error: string | null
  created_at: string
  updated_at: string
}

export interface WorkflowRunDetail extends WorkflowRunSummary {
  payload: Record<string, unknown>
  classification: {
    severity?: string
    category?: string
    action_risk?: string
    dedup_fingerprint?: string
    rationale?: string
  } | null
  plan: {
    root_cause?: string
    confidence?: number
    proposed_action?: string
    rollback_plan?: string
    action_type?: string
  } | null
  approval_note: string | null
  execution_result: Record<string, unknown> | null
  postmortem: {
    summary?: string
    root_cause?: string
    impact?: string
    resolution?: string
    preventive_actions?: string[]
  } | null
  traces: RunTrace[]
}

export interface MetricsSummary {
  total_runs: number
  completed_runs: number
  awaiting_approval_runs: number
  rejected_runs: number
  failed_runs: number
  avg_latency_ms: number
  total_tokens: number
  total_estimated_cost_usd: number
  approval_rate: number | null
  pass_rate: number | null
}

async function req<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${API_BASE}${path}`, {
    ...init,
    headers: {
      'Content-Type': 'application/json',
      ...(init?.headers ?? {}),
    },
  })
  if (!res.ok) {
    let msg = `Request failed (${res.status})`
    try {
      const body = await res.json()
      if (typeof body?.detail === 'string') msg = body.detail
    } catch {
      // ignore
    }
    throw new Error(msg)
  }
  return res.json() as Promise<T>
}

export const api = {
  health: () => req<HealthResponse>('/health'),
  metrics: () => req<MetricsSummary>('/metrics/summary'),
  listRuns: () => req<WorkflowRunSummary[]>('/runs'),
  getRun: (runId: string) => req<WorkflowRunDetail>(`/runs/${runId}`),
  simulateSev1: () => req<{ run_id: string; thread_id: string; status: string }>('/simulate/sev1', { method: 'POST' }),
  simulateRiskyPr: () => req<{ run_id: string; thread_id: string; status: string }>('/simulate/risky-pr', { method: 'POST' }),
  simulateLowSev: () => req<{ run_id: string; thread_id: string; status: string }>('/simulate/low-sev', { method: 'POST' }),
  submitDecision: (runId: string, decision: 'approve' | 'reject', note: string) =>
    req<{ run_id: string; status: string }>(`/runs/${runId}/decision`, {
      method: 'POST',
      body: JSON.stringify({ decision, note }),
    }),
  retryRun: (runId: string) =>
    req<{ run_id: string; status: string }>(`/runs/${runId}/retry`, { method: 'POST' }),
}

export function openRunStream(runId: string): EventSource {
  return new EventSource(`${API_BASE}/runs/${runId}/stream`)
}
