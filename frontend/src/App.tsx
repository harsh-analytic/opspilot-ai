import { useCallback, useEffect, useState } from 'react'
import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  Clock,
  Cpu,
  GitPullRequest,
  Loader2,
  PauseCircle,
  Play,
  RefreshCw,
  ShieldAlert,
  ShieldCheck,
  Terminal,
  XCircle,
  Zap,
} from 'lucide-react'
import {
  api,
  openRunStream,
  type HealthResponse,
  type MetricsSummary,
  type RunTrace,
  type WorkflowRunDetail,
  type WorkflowRunSummary,
} from './lib/api'

const GRAPH_NODES = [
  { id: 'ingest', label: 'ingest' },
  { id: 'classify_and_deduplicate', label: 'classify' },
  { id: 'gather_context', label: 'gather_context' },
  { id: 'propose_root_cause_and_plan', label: 'propose_plan' },
  { id: 'approval_gate', label: 'approval_gate' },
  { id: 'execute_action', label: 'execute_action' },
  { id: 'generate_postmortem', label: 'postmortem' },
] as const

const STATUS_STYLE: Record<string, string> = {
  queued: 'bg-slate-700/60 text-slate-200 ring-slate-600/50',
  running: 'bg-cyan-500/15 text-cyan-300 ring-cyan-400/30',
  awaiting_approval: 'bg-amber-500/15 text-amber-300 ring-amber-400/40',
  completed: 'bg-emerald-500/15 text-emerald-300 ring-emerald-400/30',
  rejected: 'bg-rose-500/15 text-rose-300 ring-rose-400/30',
  failed: 'bg-red-500/20 text-red-300 ring-red-400/40',
}

const SEV_STYLE: Record<string, string> = {
  sev1: 'bg-rose-500/20 text-rose-300 border-rose-500/30',
  sev2: 'bg-amber-500/20 text-amber-300 border-amber-500/30',
  sev3: 'bg-sky-500/20 text-sky-300 border-sky-500/30',
  pending: 'bg-slate-800 text-slate-400 border-slate-700',
}

function fmtLatency(ms: number): string {
  if (ms >= 1000) return `${(ms / 1000).toFixed(2)}s`
  return `${ms.toFixed(0)}ms`
}

function fmtCost(usd: number): string {
  if (usd === 0) return '$0.0000'
  if (usd < 0.001) return `$${usd.toFixed(5)}`
  return `$${usd.toFixed(4)}`
}

function nodeStatus(nodeId: string, run: WorkflowRunDetail): 'idle' | 'active' | 'paused' | 'done' | 'skipped' | 'failed' {
  const matching = run.traces.filter((t) => t.node_name === nodeId)
  if (matching.length > 0) {
    if (matching.some((t) => t.status === 'failed')) return 'failed'
    if (nodeId === 'approval_gate' && run.status === 'awaiting_approval') return 'paused'
    return 'done'
  }
  if (nodeId === 'execute_action' && run.status === 'rejected') return 'skipped'
  if (run.status === 'running') {
    const firstMissing = GRAPH_NODES.find((n) => !run.traces.some((t) => t.node_name === n.id))
    if (firstMissing?.id === nodeId) return 'active'
  }
  return 'idle'
}

export default function App() {
  const [health, setHealth] = useState<HealthResponse | null>(null)
  const [metrics, setMetrics] = useState<MetricsSummary | null>(null)
  const [runs, setRuns] = useState<WorkflowRunSummary[]>([])
  const [selectedId, setSelectedId] = useState<string | null>(null)
  const [selectedRun, setSelectedRun] = useState<WorkflowRunDetail | null>(null)
  const [triggering, setTriggering] = useState<string | null>(null)
  const [decisionNote, setDecisionNote] = useState('')
  const [submittingDecision, setSubmittingDecision] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [expandedTraces, setExpandedTraces] = useState<Record<string, boolean>>({})

  const refreshListAndMetrics = useCallback(async () => {
    try {
      const [h, m, list] = await Promise.all([api.health(), api.metrics(), api.listRuns()])
      setHealth(h)
      setMetrics(m)
      setRuns(list)
      setError(null)
      setSelectedId((prev) => prev ?? (list[0]?.id ?? null))
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Unable to reach OpsPilot API')
    }
  }, [])

  const loadRunDetail = useCallback(async (id: string) => {
    try {
      const detail = await api.getRun(id)
      setSelectedRun(detail)
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Unable to load run detail')
    }
  }, [])

  useEffect(() => {
    void refreshListAndMetrics()
    const timer = window.setInterval(() => {
      void refreshListAndMetrics()
    }, 5000)
    return () => window.clearInterval(timer)
  }, [refreshListAndMetrics])

  useEffect(() => {
    if (!selectedId) {
      setSelectedRun(null)
      return
    }
    void loadRunDetail(selectedId)

    const es = openRunStream(selectedId)
    es.onmessage = (event) => {
      try {
        const data = JSON.parse(event.data) as { type: string; status?: string } & Partial<RunTrace>
        if (data.type === 'trace' && data.id) {
          setSelectedRun((prev) => {
            if (!prev || prev.id !== selectedId) return prev
            if (prev.traces.some((t) => t.id === data.id)) return prev
            const nextTraces = [...prev.traces, data as RunTrace].sort((a, b) => a.seq - b.seq)
            return { ...prev, traces: nextTraces }
          })
          void loadRunDetail(selectedId)
          void refreshListAndMetrics()
        } else if (data.type === 'status' && data.status) {
          setSelectedRun((prev) =>
            prev && prev.id === selectedId
              ? { ...prev, status: data.status as WorkflowRunDetail['status'] }
              : prev,
          )
          void loadRunDetail(selectedId)
          void refreshListAndMetrics()
        }
      } catch {
        // ignore malformed heartbeat
      }
    }
    es.onerror = () => {
      es.close()
    }
    return () => {
      es.close()
    }
  }, [selectedId, loadRunDetail, refreshListAndMetrics])

  const triggerSim = async (kind: 'sev1' | 'risky-pr' | 'low-sev') => {
    setTriggering(kind)
    setError(null)
    try {
      const res =
        kind === 'sev1'
          ? await api.simulateSev1()
          : kind === 'risky-pr'
            ? await api.simulateRiskyPr()
            : await api.simulateLowSev()
      setDecisionNote('')
      setExpandedTraces({})
      setSelectedId(res.run_id)
      await refreshListAndMetrics()
      await loadRunDetail(res.run_id)
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to trigger simulation')
    } finally {
      setTriggering(null)
    }
  }

  const handleDecision = async (decision: 'approve' | 'reject') => {
    if (!selectedRun) return
    setSubmittingDecision(true)
    setError(null)
    try {
      await api.submitDecision(selectedRun.id, decision, decisionNote.trim())
      setDecisionNote('')
      await loadRunDetail(selectedRun.id)
      await refreshListAndMetrics()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to submit decision')
    } finally {
      setSubmittingDecision(false)
    }
  }

  const handleRetry = async (runId: string) => {
    setError(null)
    try {
      await api.retryRun(runId)
      setSelectedId(runId)
      await refreshListAndMetrics()
      await loadRunDetail(runId)
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Retry failed')
    }
  }

  const toggleTrace = (id: string) => {
    setExpandedTraces((prev) => ({ ...prev, [id]: !prev[id] }))
  }

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100">
      {/* Top command bar */}
      <header className="sticky top-0 z-20 border-b border-slate-800/90 bg-slate-950/90 backdrop-blur">
        <div className="mx-auto flex max-w-[1440px] flex-wrap items-center justify-between gap-4 px-5 py-3.5">
          <div className="flex items-center gap-3">
            <div className="flex h-9 w-9 items-center justify-center rounded-xl border border-cyan-500/30 bg-cyan-500/10 text-cyan-300">
              <Zap className="h-5 w-5" />
            </div>
            <div>
              <div className="flex items-center gap-2">
                <h1 className="text-base font-semibold tracking-tight text-white">OpsPilot</h1>
                <span className="rounded-md bg-cyan-500/10 px-1.5 py-0.5 font-mono text-[10px] font-semibold text-cyan-300 ring-1 ring-inset ring-cyan-500/30">
                  LangGraph
                </span>
              </div>
              <p className="text-xs text-slate-400">
                Autonomous Incident &amp; PR Triage Console · HITL · SSE · Observability
              </p>
            </div>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <button
              type="button"
              disabled={triggering !== null}
              onClick={() => void triggerSim('sev1')}
              className="inline-flex items-center gap-1.5 rounded-lg bg-rose-600 px-3 py-1.5 text-xs font-medium text-white shadow-sm transition hover:bg-rose-500 disabled:opacity-50"
            >
              {triggering === 'sev1' ? <Loader2 className="h-3.5 w-3.5 animate-spin" /> : <AlertTriangle className="h-3.5 w-3.5" />}
              Simulate Sev1 Incident
            </button>
            <button
              type="button"
              disabled={triggering !== null}
              onClick={() => void triggerSim('risky-pr')}
              className="inline-flex items-center gap-1.5 rounded-lg bg-amber-600 px-3 py-1.5 text-xs font-medium text-white shadow-sm transition hover:bg-amber-500 disabled:opacity-50"
            >
              {triggering === 'risky-pr' ? <Loader2 className="h-3.5 w-3.5 animate-spin" /> : <GitPullRequest className="h-3.5 w-3.5" />}
              Simulate Risky PR Webhook
            </button>
            <button
              type="button"
              disabled={triggering !== null}
              onClick={() => void triggerSim('low-sev')}
              className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-xs font-medium text-slate-200 transition hover:bg-slate-800 disabled:opacity-50"
            >
              {triggering === 'low-sev' ? <Loader2 className="h-3.5 w-3.5 animate-spin" /> : <Activity className="h-3.5 w-3.5" />}
              Simulate Low-Sev Alert
            </button>
            <div className="ml-1 hidden items-center gap-2 rounded-lg border border-slate-800 bg-slate-900/70 px-2.5 py-1.5 text-[11px] text-slate-300 lg:flex">
              <span
                className={`h-2 w-2 rounded-full ${
                  health?.status === 'ok' ? 'bg-emerald-400' : 'bg-amber-400 animate-pulse'
                }`}
              />
              <span>
                {health
                  ? `${health.checkpointer} checkpointer · ${health.llm_provider}`
                  : 'connecting…'}
              </span>
            </div>
          </div>
        </div>
      </header>

      <main className="mx-auto max-w-[1440px] space-y-5 px-5 py-5">
        {error && (
          <div role="alert" className="rounded-xl border border-rose-500/30 bg-rose-500/10 px-4 py-2.5 text-xs text-rose-200">
            {error}
          </div>
        )}

        {/* Observability / Metrics Bar */}
        <section aria-label="Observability metrics" className="grid grid-cols-2 gap-3 sm:grid-cols-3 lg:grid-cols-6">
          {[
            { label: 'Total Runs', value: metrics ? String(metrics.total_runs) : '—' },
            { label: 'Avg Latency', value: metrics ? fmtLatency(metrics.avg_latency_ms) : '—' },
            { label: 'Total Tokens', value: metrics ? metrics.total_tokens.toLocaleString() : '—' },
            { label: 'Est. Cost (USD)', value: metrics ? fmtCost(metrics.total_estimated_cost_usd) : '—' },
            {
              label: 'Approval Rate',
              value: metrics?.approval_rate != null ? `${Math.round(metrics.approval_rate * 100)}%` : '—',
            },
            {
              label: 'Pass Rate',
              value: metrics?.pass_rate != null ? `${Math.round(metrics.pass_rate * 100)}%` : '—',
            },
          ].map((card) => (
            <div
              key={card.label}
              className="rounded-xl border border-slate-800/80 bg-slate-900/50 px-4 py-3"
            >
              <p className="text-[11px] font-medium uppercase tracking-wider text-slate-500">
                {card.label}
              </p>
              <p className="mt-1 font-mono text-lg font-semibold text-white">{card.value}</p>
            </div>
          ))}
        </section>

        {/* Main Split Console */}
        <div className="grid gap-5 lg:grid-cols-[340px_1fr]">
          {/* Left: Live Run Queue */}
          <aside className="rounded-2xl border border-slate-800/90 bg-slate-900/40 overflow-hidden flex flex-col max-h-[calc(100vh-220px)]">
            <div className="flex items-center justify-between border-b border-slate-800/80 px-4 py-3">
              <h2 className="text-xs font-semibold uppercase tracking-wider text-slate-300">
                Live Run Queue ({runs.length})
              </h2>
              <button
                type="button"
                onClick={() => void refreshListAndMetrics()}
                aria-label="Refresh runs"
                className="rounded-md p-1 text-slate-400 hover:bg-slate-800 hover:text-white"
              >
                <RefreshCw className="h-3.5 w-3.5" />
              </button>
            </div>

            {runs.length === 0 ? (
              <div className="px-5 py-12 text-center">
                <Terminal className="mx-auto mb-2.5 h-7 w-7 text-slate-600" />
                <p className="text-sm font-medium text-slate-300">No workflow runs yet</p>
                <p className="mt-1 text-xs text-slate-500">
                  Click <span className="text-rose-300">Simulate Sev1 Incident</span> above to launch a live LangGraph run.
                </p>
              </div>
            ) : (
              <ul className="divide-y divide-slate-800/70 overflow-y-auto">
                {runs.map((run) => {
                  const active = run.id === selectedId
                  return (
                    <li key={run.id}>
                      <button
                        type="button"
                        onClick={() => setSelectedId(run.id)}
                        className={`block w-full px-4 py-3.5 text-left transition ${
                          active
                            ? 'bg-cyan-500/10 ring-1 ring-inset ring-cyan-500/30'
                            : 'hover:bg-slate-900/80'
                        }`}
                      >
                        <div className="flex items-center justify-between gap-2">
                          <span
                            className={`rounded-full px-2 py-0.5 text-[10px] font-semibold uppercase tracking-wide ring-1 ring-inset ${
                              STATUS_STYLE[run.status] ?? STATUS_STYLE.queued
                            }`}
                          >
                            {run.status.replace('_', ' ')}
                          </span>
                          <span
                            className={`rounded border px-1.5 py-0.5 font-mono text-[10px] uppercase ${
                              SEV_STYLE[run.severity] ?? SEV_STYLE.pending
                            }`}
                          >
                            {run.severity}
                          </span>
                        </div>
                        <p className="mt-2 line-clamp-2 text-xs font-medium text-slate-100">
                          {run.title}
                        </p>
                        <div className="mt-1.5 flex items-center justify-between text-[11px] font-mono text-slate-500">
                          <span>{run.service_name}</span>
                          <span>{fmtLatency(run.total_latency_ms)}</span>
                        </div>
                      </button>
                      {run.status === 'failed' && (
                        <div className="px-4 pb-2.5">
                          <button
                            type="button"
                            onClick={() => void handleRetry(run.id)}
                            className="inline-flex items-center gap-1 rounded-md bg-rose-500/15 px-2 py-1 text-[11px] font-medium text-rose-300 ring-1 ring-inset ring-rose-500/30 hover:bg-rose-500/25"
                          >
                            <Play className="h-3 w-3" /> Retry Run
                          </button>
                        </div>
                      )}
                    </li>
                  )
                })}
              </ul>
            )}
          </aside>

          {/* Right: Run Inspector */}
          <section className="space-y-4 min-w-0">
            {!selectedRun ? (
              <div className="flex h-full min-h-[420px] flex-col items-center justify-center rounded-2xl border border-dashed border-slate-800 bg-slate-900/25 px-6 text-center">
                <Cpu className="mb-3 h-9 w-9 text-slate-600" />
                <h2 className="text-base font-medium text-slate-200">
                  Interactive LangGraph Console
                </h2>
                <p className="mt-1.5 max-w-md text-xs leading-relaxed text-slate-400">
                  Trigger a simulated Sev1 outage or risky PR webhook to watch live SSE node
                  transitions, inspect tool-call JSON payloads, pause at a real checkpointed HITL
                  approval gate, and generate a structured post-mortem.
                </p>
              </div>
            ) : (
              <>
                {/* Run header & LangGraph topology strip */}
                <div className="rounded-2xl border border-slate-800/90 bg-slate-900/50 p-5 space-y-4">
                  <div className="flex flex-wrap items-start justify-between gap-3">
                    <div className="min-w-0">
                      <div className="flex flex-wrap items-center gap-2">
                        <span
                          className={`rounded-full px-2.5 py-0.5 text-[11px] font-semibold uppercase tracking-wide ring-1 ring-inset ${
                            STATUS_STYLE[selectedRun.status] ?? STATUS_STYLE.queued
                          }`}
                        >
                          {selectedRun.status.replace('_', ' ')}
                        </span>
                        <span
                          className={`rounded border px-2 py-0.5 font-mono text-[10px] uppercase ${
                            SEV_STYLE[selectedRun.severity] ?? SEV_STYLE.pending
                          }`}
                        >
                          {selectedRun.severity}
                        </span>
                        <span className="font-mono text-[11px] text-slate-500">
                          thread: {selectedRun.thread_id}
                        </span>
                      </div>
                      <h2 className="mt-2 text-lg font-semibold text-white">{selectedRun.title}</h2>
                    </div>
                    <div className="flex items-center gap-4 text-xs font-mono text-slate-400">
                      <span className="inline-flex items-center gap-1">
                        <Clock className="h-3.5 w-3.5" />
                        {fmtLatency(selectedRun.total_latency_ms)}
                      </span>
                      <span>
                        {(selectedRun.total_prompt_tokens + selectedRun.total_completion_tokens).toLocaleString()} tok
                      </span>
                      <span>{fmtCost(selectedRun.estimated_cost_usd)}</span>
                    </div>
                  </div>

                  {/* Node-by-node LangGraph execution strip */}
                  <div className="overflow-x-auto pb-1">
                    <div className="flex min-w-max items-center gap-1.5">
                      {GRAPH_NODES.map((node, idx) => {
                        const st = nodeStatus(node.id, selectedRun)
                        const pill =
                          st === 'done'
                            ? 'border-emerald-500/40 bg-emerald-500/15 text-emerald-200'
                            : st === 'paused'
                              ? 'border-amber-400/60 bg-amber-500/20 text-amber-200 ring-1 ring-amber-400/30'
                              : st === 'active'
                                ? 'border-cyan-400/60 bg-cyan-500/20 text-cyan-200'
                                : st === 'skipped'
                                  ? 'border-slate-700 bg-slate-900/40 text-slate-500 line-through'
                                  : st === 'failed'
                                    ? 'border-rose-500/50 bg-rose-500/20 text-rose-200'
                                    : 'border-slate-800 bg-slate-950 text-slate-500'
                        return (
                          <div key={node.id} className="flex items-center gap-1.5">
                            <div
                              className={`inline-flex items-center gap-1.5 rounded-lg border px-2.5 py-1.5 font-mono text-[11px] font-medium transition ${pill}`}
                            >
                              {st === 'done' && <CheckCircle2 className="h-3 w-3 text-emerald-400" />}
                              {st === 'paused' && <PauseCircle className="h-3 w-3 text-amber-400" />}
                              {st === 'active' && <Loader2 className="h-3 w-3 animate-spin text-cyan-400" />}
                              {st === 'failed' && <XCircle className="h-3 w-3 text-rose-400" />}
                              {node.label}
                            </div>
                            {idx < GRAPH_NODES.length - 1 && (
                              <span className="text-slate-600">→</span>
                            )}
                          </div>
                        )
                      })}
                    </div>
                  </div>
                </div>

                {/* HITL Approval Card */}
                {selectedRun.status === 'awaiting_approval' && selectedRun.plan && (
                  <div className="rounded-2xl border border-amber-500/45 bg-amber-500/10 p-5 space-y-4">
                    <div className="flex items-start justify-between gap-3">
                      <div className="flex items-start gap-3">
                        <ShieldAlert className="mt-0.5 h-5 w-5 shrink-0 text-amber-400" />
                        <div>
                          <h3 className="text-sm font-semibold text-amber-200">
                            Human-in-the-Loop Approval Required
                          </h3>
                          <p className="mt-0.5 text-xs text-amber-100/80">
                            LangGraph thread <code className="font-mono">{selectedRun.thread_id}</code> is
                            paused via <code className="font-mono">interrupt()</code> in the persistent checkpointer.
                            Approve or reject to resume this exact execution state.
                          </p>
                        </div>
                      </div>
                      <span className="rounded-md bg-amber-950/70 px-2 py-1 font-mono text-xs text-amber-200 ring-1 ring-inset ring-amber-500/30">
                        {Math.round((selectedRun.plan.confidence ?? 0) * 100)}% confidence
                      </span>
                    </div>

                    <div className="grid gap-3 md:grid-cols-2">
                      <div className="rounded-xl border border-amber-500/25 bg-slate-950/60 p-3.5">
                        <p className="text-[11px] font-medium uppercase tracking-wider text-slate-400">
                          Root Cause Hypothesis
                        </p>
                        <p className="mt-1 text-xs leading-relaxed text-slate-100">
                          {selectedRun.plan.root_cause}
                        </p>
                      </div>
                      <div className="rounded-xl border border-amber-500/25 bg-slate-950/60 p-3.5">
                        <p className="text-[11px] font-medium uppercase tracking-wider text-amber-300">
                          Proposed Write Action ({selectedRun.action_risk})
                        </p>
                        <p className="mt-1 text-xs leading-relaxed text-slate-100">
                          {selectedRun.plan.proposed_action}
                        </p>
                        <p className="mt-2 text-[11px] text-slate-400">
                          <span className="font-semibold text-slate-300">Rollback:</span>{' '}
                          {selectedRun.plan.rollback_plan}
                        </p>
                      </div>
                    </div>

                    <div className="flex flex-col gap-3 sm:flex-row sm:items-center">
                      <input
                        type="text"
                        value={decisionNote}
                        onChange={(e) => setDecisionNote(e.target.value)}
                        placeholder="Optional reviewer note (saved to audit trace)…"
                        className="flex-1 rounded-xl border border-amber-500/30 bg-slate-950/80 px-3.5 py-2 text-xs text-slate-100 placeholder-slate-500 outline-none focus:border-amber-400"
                      />
                      <div className="flex items-center gap-2">
                        <button
                          type="button"
                          disabled={submittingDecision}
                          onClick={() => void handleDecision('approve')}
                          className="inline-flex items-center gap-1.5 rounded-xl bg-emerald-600 px-4 py-2 text-xs font-semibold text-white transition hover:bg-emerald-500 disabled:opacity-50"
                        >
                          <ShieldCheck className="h-4 w-4" />
                          Approve &amp; Resume
                        </button>
                        <button
                          type="button"
                          disabled={submittingDecision}
                          onClick={() => void handleDecision('reject')}
                          className="inline-flex items-center gap-1.5 rounded-xl bg-rose-600/90 px-4 py-2 text-xs font-semibold text-white transition hover:bg-rose-500 disabled:opacity-50"
                        >
                          <XCircle className="h-4 w-4" />
                          Reject
                        </button>
                      </div>
                    </div>
                  </div>
                )}

                {/* Post-mortem & Action Receipt */}
                {selectedRun.postmortem && (
                  <div className="rounded-2xl border border-slate-800/90 bg-slate-900/50 p-5 space-y-3">
                    <div className="flex items-center justify-between gap-2">
                      <h3 className="text-sm font-semibold text-white">
                        Generated Post-Mortem
                      </h3>
                      <span
                        className={`rounded-full px-2.5 py-0.5 text-[10px] font-semibold uppercase tracking-wide ring-1 ring-inset ${
                          selectedRun.status === 'rejected'
                            ? 'bg-rose-500/15 text-rose-300 ring-rose-500/30'
                            : 'bg-emerald-500/15 text-emerald-300 ring-emerald-500/30'
                        }`}
                      >
                        {selectedRun.approval_decision ?? selectedRun.status}
                      </span>
                    </div>
                    <p className="text-xs leading-relaxed text-slate-200">
                      {selectedRun.postmortem.summary}
                    </p>
                    <div className="grid gap-3 md:grid-cols-2 text-xs">
                      <div className="rounded-xl border border-slate-800 bg-slate-950/60 p-3">
                        <p className="font-medium text-slate-400">Impact</p>
                        <p className="mt-1 text-slate-200">{selectedRun.postmortem.impact}</p>
                      </div>
                      <div className="rounded-xl border border-slate-800 bg-slate-950/60 p-3">
                        <p className="font-medium text-slate-400">Resolution</p>
                        <p className="mt-1 text-slate-200">{selectedRun.postmortem.resolution}</p>
                      </div>
                    </div>
                    {selectedRun.postmortem.preventive_actions && (
                      <div>
                        <p className="mb-1.5 text-[11px] font-medium uppercase tracking-wider text-slate-500">
                          Preventive Follow-Ups
                        </p>
                        <ul className="space-y-1 text-xs text-slate-300 list-disc pl-4">
                          {selectedRun.postmortem.preventive_actions.map((item, idx) => (
                            <li key={idx}>{item}</li>
                          ))}
                        </ul>
                      </div>
                    )}
                  </div>
                )}

                {/* Tool-Call & State Trace Inspector */}
                <div className="rounded-2xl border border-slate-800/90 bg-slate-900/40 overflow-hidden">
                  <div className="border-b border-slate-800/80 px-5 py-3">
                    <h3 className="text-xs font-semibold uppercase tracking-wider text-slate-300">
                      Per-Node Trace &amp; Tool-Call Inspector ({selectedRun.traces.length})
                    </h3>
                  </div>
                  <ul className="divide-y divide-slate-800/70">
                    {selectedRun.traces.map((trace) => {
                      const isOpen = Boolean(expandedTraces[trace.id])
                      return (
                        <li key={trace.id} className="px-5 py-3">
                          <button
                            type="button"
                            onClick={() => toggleTrace(trace.id)}
                            className="flex w-full flex-wrap items-center justify-between gap-2 text-left"
                          >
                            <div className="flex items-center gap-2">
                              {isOpen ? (
                                <ChevronDown className="h-3.5 w-3.5 text-slate-500" />
                              ) : (
                                <ChevronRight className="h-3.5 w-3.5 text-slate-500" />
                              )}
                              <span className="font-mono text-[11px] text-slate-500">
                                #{trace.seq}
                              </span>
                              <span className="font-mono text-xs font-semibold text-cyan-200">
                                {trace.node_name}
                              </span>
                              {trace.tool_name && (
                                <span className="rounded bg-indigo-500/15 px-1.5 py-0.5 font-mono text-[10px] text-indigo-300 ring-1 ring-inset ring-indigo-400/25">
                                  tool: {trace.tool_name}
                                </span>
                              )}
                              <span
                                className={`rounded px-1.5 py-0.5 text-[10px] uppercase font-medium ${
                                  trace.status === 'paused'
                                    ? 'bg-amber-500/15 text-amber-300'
                                    : trace.status === 'failed'
                                      ? 'bg-rose-500/15 text-rose-300'
                                      : 'bg-emerald-500/10 text-emerald-300'
                                }`}
                              >
                                {trace.status}
                              </span>
                            </div>
                            <div className="flex items-center gap-3 font-mono text-[11px] text-slate-500">
                              <span>{fmtLatency(trace.latency_ms)}</span>
                              {(trace.prompt_tokens > 0 || trace.completion_tokens > 0) && (
                                <span>
                                  {trace.prompt_tokens}→{trace.completion_tokens} tok
                                </span>
                              )}
                              {trace.estimated_cost_usd > 0 && (
                                <span>{fmtCost(trace.estimated_cost_usd)}</span>
                              )}
                            </div>
                          </button>

                          {isOpen && (
                            <div className="mt-3 grid gap-2.5 pl-5 md:grid-cols-2">
                              {trace.tool_args && (
                                <div className="rounded-lg border border-slate-800 bg-slate-950 p-2.5">
                                  <p className="mb-1 text-[10px] uppercase tracking-wider text-slate-500">
                                    Tool Args
                                  </p>
                                  <pre className="overflow-x-auto font-mono text-[11px] text-slate-300">
                                    {JSON.stringify(trace.tool_args, null, 2)}
                                  </pre>
                                </div>
                              )}
                              {trace.tool_result && (
                                <div className="rounded-lg border border-slate-800 bg-slate-950 p-2.5">
                                  <p className="mb-1 text-[10px] uppercase tracking-wider text-slate-500">
                                    Tool Result
                                  </p>
                                  <pre className="overflow-x-auto font-mono text-[11px] text-emerald-200/90">
                                    {JSON.stringify(trace.tool_result, null, 2)}
                                  </pre>
                                </div>
                              )}
                              {trace.state_diff && (
                                <div className="rounded-lg border border-slate-800 bg-slate-950 p-2.5 md:col-span-2">
                                  <p className="mb-1 text-[10px] uppercase tracking-wider text-slate-500">
                                    State Diff
                                  </p>
                                  <pre className="overflow-x-auto font-mono text-[11px] text-cyan-100/90">
                                    {JSON.stringify(trace.state_diff, null, 2)}
                                  </pre>
                                </div>
                              )}
                            </div>
                          )}
                        </li>
                      )
                    })}
                  </ul>
                </div>
              </>
            )}
          </section>
        </div>
      </main>
    </div>
  )
}
