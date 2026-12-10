// Pure model of how the agents of one Request worked together, built only from the Gateway's `?detail=true` view:
// the plan DAG (from `depends_on`), the swimlane of attempts (from `transitions[].at`), the messages between the
// Manager and its Workers, and the root cause of a failure. No I/O, unit-tested in flow.test.ts.
import type { JobOutput, JobState, JobTransition, JobView, RequestView, Transition } from '../api/types'

const isJob = (t: Transition): t is JobTransition => t.scope !== 'request'
const ms = (iso: string): number => Date.parse(iso)

/** States a Job moves through while an attempt is waiting for or held by a Worker. */
const IN_FLIGHT = new Set<JobState>(['Ready', 'Dispatched'])
const FAILED = new Set<JobState>(['Failed', 'TimedOut'])

// ---- DAG

export interface FlowNode {
  id: string
  state: JobState
  capabilities: string[]
  dependsOn: string[]
  workerId: string | null
  attempt: number
  /** 0 for the first plan, n for the Jobs the n-th replan added. */
  generation: number
  /** Column in the layered drawing: the longest chain of dependencies above this Job. */
  layer: number
  /** Row inside its column. */
  row: number
  /** Present in the view (false: a Job a replan removed, known only from its transitions). */
  current: boolean
  job: JobView | null
}

export interface FlowEdge {
  from: string
  to: string
}

export interface Flow {
  nodes: FlowNode[]
  edges: FlowEdge[]
  /** Jobs a replan replaced: they have no plan entry any more, so they are drawn apart, faded. */
  replaced: FlowNode[]
  layers: number
  rows: number
}

/** When each Job was created (its first transition), and which plan generation that creation belongs to. */
export function generations(transitions: Transition[]): Map<string, number> {
  const created = new Map<string, string>()
  for (const t of transitions) if (isJob(t) && !created.has(t.job_id)) created.set(t.job_id, t.at)
  // Every Job of one plan (or one replan) is written by one Lua call, so they share one timestamp.
  const times = [...new Set(created.values())].sort((a, b) => ms(a) - ms(b))
  return new Map([...created].map(([id, at]) => [id, times.indexOf(at)]))
}

/** Longest-path layering; a dependency on a Job the view does not hold is ignored, and a cycle cannot loop. */
export function layersOf(jobs: Pick<JobView, 'job_id' | 'depends_on'>[]): Map<string, number> {
  const deps = new Map(jobs.map((j) => [j.job_id, j.depends_on.filter((d) => d !== j.job_id)]))
  const memo = new Map<string, number>()
  const visit = (id: string, path: Set<string>): number => {
    const known = memo.get(id)
    if (known !== undefined) return known
    if (path.has(id)) return 0
    path.add(id)
    const parents = (deps.get(id) ?? []).filter((d) => deps.has(d))
    const layer = parents.length ? 1 + Math.max(...parents.map((p) => visit(p, path))) : 0
    path.delete(id)
    memo.set(id, layer)
    return layer
  }
  for (const j of jobs) visit(j.job_id, new Set())
  return memo
}

function lastTransitionOf(transitions: Transition[], jobId: string): JobTransition | undefined {
  for (let i = transitions.length - 1; i >= 0; i -= 1) {
    const t = transitions[i]
    if (isJob(t) && t.job_id === jobId) return t
  }
  return undefined
}

export function buildFlow(view: Pick<RequestView, 'jobs' | 'transitions'>): Flow {
  const gen = generations(view.transitions)
  const layers = layersOf(view.jobs)
  const nodes: FlowNode[] = view.jobs.map((j) => ({
    id: j.job_id,
    state: j.state,
    capabilities: j.capabilities ?? [],
    dependsOn: (j.depends_on ?? []).filter((d) => view.jobs.some((o) => o.job_id === d)),
    workerId: j.worker_id ?? lastTransitionOf(view.transitions, j.job_id)?.worker_id ?? null,
    attempt: j.attempt ?? 0,
    generation: gen.get(j.job_id) ?? 0,
    layer: layers.get(j.job_id) ?? 0,
    row: 0,
    current: true,
    job: j,
  }))
  // Rows: inside a column, older plan generations first, then the plan's own order.
  const byLayer = new Map<number, FlowNode[]>()
  for (const n of nodes) byLayer.set(n.layer, [...(byLayer.get(n.layer) ?? []), n])
  for (const column of byLayer.values()) {
    column.sort((a, b) => a.generation - b.generation)
    column.forEach((n, i) => { n.row = i })
  }
  const present = new Set(nodes.map((n) => n.id))
  const replacedIds = [...gen.keys()].filter((id) => !present.has(id))
  const replaced: FlowNode[] = replacedIds.map((id, i) => {
    const last = lastTransitionOf(view.transitions, id)
    return {
      id, state: last?.to_state ?? 'Failed', capabilities: [], dependsOn: [], workerId: last?.worker_id ?? null,
      attempt: last?.attempt ?? 0, generation: gen.get(id) ?? 0, layer: i, row: 0, current: false, job: null,
    }
  })
  return {
    nodes,
    edges: nodes.flatMap((n) => n.dependsOn.map((d) => ({ from: d, to: n.id }))),
    replaced,
    layers: nodes.length ? Math.max(...nodes.map((n) => n.layer)) + 1 : 0,
    rows: nodes.length ? Math.max(...nodes.map((n) => n.row)) + 1 : 0,
  }
}

// ---- swimlane

export const MANAGER_LANE = 'Manager'
export const UNASSIGNED_LANE = 'no worker yet'

export interface Bar {
  jobId: string
  attempt: number
  lane: string
  start: number
  /** Null while the attempt is still waiting or running. */
  end: number | null
  /** When a Worker was known to hold it (Dispatched); null if the result came in before that was recorded. */
  dispatchedAt: number | null
  outcome: JobState
}

export interface Marker {
  at: number
  label: string
  tone: 'info' | 'success' | 'danger' | 'secondary'
}

export interface Timeline {
  lanes: string[]
  bars: Bar[]
  markers: Marker[]
  start: number
  end: number
}

/**
 * One bar per attempt: from the moment the attempt became Ready (or Dispatched) to the first transition that left
 * those states. The lane is the Worker that held the attempt, as the transitions name it. The transition log records a
 * change of state only (`put_job` in `_common.lua`), with the attempt the Job had after it.
 */
export function attemptBars(transitions: Transition[]): Bar[] {
  const bars: Bar[] = []
  const open = new Map<string, Bar>()
  const previous = new Map<string, number>()
  for (const t of transitions) {
    if (!isJob(t)) continue
    const at = ms(t.at)
    const before = previous.get(t.job_id)
    previous.set(t.job_id, at)
    const bar = open.get(t.job_id)
    if (bar && (t.attempt !== bar.attempt || !IN_FLIGHT.has(t.to_state))) {
      bar.end = at
      bar.outcome = t.attempt === bar.attempt ? t.to_state : 'Ready'
      if (t.worker_id && t.attempt === bar.attempt) bar.lane = t.worker_id
      open.delete(t.job_id)
    }
    const current = open.get(t.job_id)
    if (current) {
      if (t.to_state === 'Dispatched' && current.dispatchedAt === null) current.dispatchedAt = at
      if (t.worker_id) current.lane = t.worker_id
      continue
    }
    // The log holds state changes only: an attempt whose Ready was not written (it was Ready already) shows up first
    // as its outcome. Its bar then starts at the Job's previous transition.
    if (!IN_FLIGHT.has(t.to_state) && t.attempt >= 1 && before !== undefined && !bars.some((b) => b.jobId === t.job_id && b.attempt === t.attempt)) {
      bars.push({ jobId: t.job_id, attempt: t.attempt, lane: t.worker_id ?? UNASSIGNED_LANE, start: before, end: at, dispatchedAt: null, outcome: t.to_state })
      continue
    }
    if (IN_FLIGHT.has(t.to_state) && t.attempt >= 1) {
      const fresh: Bar = {
        jobId: t.job_id, attempt: t.attempt, lane: t.worker_id ?? UNASSIGNED_LANE, start: at, end: null,
        dispatchedAt: t.to_state === 'Dispatched' ? at : null, outcome: t.to_state,
      }
      bars.push(fresh)
      open.set(t.job_id, fresh)
    }
  }
  return bars
}

export function buildTimeline(view: Pick<RequestView, 'jobs' | 'transitions' | 'status'>, now: number = Date.now()): Timeline {
  const bars = attemptBars(view.transitions)
  // A bar that never left Ready (no worker named yet) takes the Worker the Job record names, if it is the same attempt.
  for (const b of bars) {
    if (b.lane !== UNASSIGNED_LANE) continue
    const job = view.jobs.find((j) => j.job_id === b.jobId)
    if (job?.worker_id && job.attempt === b.attempt) b.lane = job.worker_id
  }
  const markers: Marker[] = []
  const gen = generations(view.transitions)
  const created = new Map<number, number>()
  for (const t of view.transitions) {
    if (isJob(t) && !created.has(gen.get(t.job_id) ?? 0)) created.set(gen.get(t.job_id) ?? 0, ms(t.at))
    if (!isJob(t) && ['Completed', 'Failed', 'Cancelled'].includes(t.to_status)) {
      markers.push({ at: ms(t.at), label: t.to_status.toLowerCase(), tone: t.to_status === 'Completed' ? 'success' : t.to_status === 'Failed' ? 'danger' : 'secondary' })
    }
  }
  for (const [g, at] of created) markers.push({ at, label: g === 0 ? 'plan' : `replan ${g}`, tone: 'info' })
  markers.sort((a, b) => a.at - b.at)

  const workerLanes: string[] = []
  for (const b of [...bars].sort((a, c) => a.start - c.start)) if (!workerLanes.includes(b.lane)) workerLanes.push(b.lane)
  const times = [...view.transitions.map((t) => ms(t.at)), ...bars.map((b) => b.end ?? b.start)].filter((n) => !Number.isNaN(n))
  const start = times.length ? Math.min(...times) : now
  const running = bars.some((b) => b.end === null) || !['Completed', 'Failed', 'Cancelled'].includes(view.status)
  const end = Math.max(start + 1, ...(times.length ? times : [start]), running ? now : start)
  return { lanes: [MANAGER_LANE, ...workerLanes], bars, markers, start, end }
}

// ---- messages

export type Message =
  | { kind: 'dispatch'; jobId: string; attempt: number; at: number; to: string; job: JobView }
  | { kind: 'result'; jobId: string; attempt: number; at: number; from: string; job: JobView; result: JobOutput }
  | { kind: 'failure'; jobId: string; attempt: number; at: number; from: string; job: JobView; error: string }

/**
 * What the Manager said to each Worker and what came back, in time order. The Gateway keeps the instruction and the
 * result of the current attempt only, so an earlier attempt shows as a dispatch without its answer.
 */
export function buildMessages(view: Pick<RequestView, 'jobs' | 'transitions'>): Message[] {
  const bars = attemptBars(view.transitions)
  const jobs = new Map(view.jobs.map((j) => [j.job_id, j]))
  const out: Message[] = []
  for (const b of bars) {
    const job = jobs.get(b.jobId)
    if (!job) continue
    const worker = b.lane === UNASSIGNED_LANE ? job.worker_id ?? UNASSIGNED_LANE : b.lane
    out.push({ kind: 'dispatch', jobId: b.jobId, attempt: b.attempt, at: b.dispatchedAt ?? b.start, to: worker, job })
    if (b.end === null) continue
    if (job.result && job.result.attempt === b.attempt) {
      out.push({ kind: 'result', jobId: b.jobId, attempt: b.attempt, at: b.end, from: worker, job, result: job.result })
    } else if (FAILED.has(b.outcome)) {
      out.push({ kind: 'failure', jobId: b.jobId, attempt: b.attempt, at: b.end, from: worker, job, error: b.attempt === job.attempt ? job.reason ?? b.outcome : b.outcome })
    }
  }
  // A Job with a result but no recorded attempt run (an older Gateway, a trimmed log) still shows its answer.
  for (const job of view.jobs) {
    if (job.result && !out.some((m) => m.kind === 'result' && m.jobId === job.job_id)) {
      out.push({ kind: 'result', jobId: job.job_id, attempt: job.result.attempt, at: Number.POSITIVE_INFINITY, from: job.worker_id ?? UNASSIGNED_LANE, job, result: job.result })
    }
  }
  return out.sort((a, b) => a.at - b.at)
}

// ---- root cause

export interface RootCause {
  /** The first Job that failed for good, with what its Worker or the Manager said. */
  job: { id: string; state: JobState; attempt: number; workerId: string | null; error: string | null } | null
  budgetExceeded: boolean
  requestError: string | null
  deadLetters: string[]
  /** Jobs skipped because a Job they depend on failed. */
  skipped: string[]
}

/** Why a Failed (or Cancelled) Request ended, in one place; null for a Request that has not failed. */
export function rootCause(view: Pick<RequestView, 'status' | 'jobs' | 'transitions' | 'error' | 'budget'>): RootCause | null {
  if (view.status !== 'Failed' && view.status !== 'Cancelled') return null
  const failedAt = new Map<string, JobTransition>()
  for (const t of view.transitions) if (isJob(t) && FAILED.has(t.to_state) && !failedAt.has(t.job_id)) failedAt.set(t.job_id, t)
  const stillFailed = view.jobs.filter((j) => FAILED.has(j.state))
  const first = [...stillFailed].sort((a, b) => ms(failedAt.get(a.job_id)?.at ?? '9999') - ms(failedAt.get(b.job_id)?.at ?? '9999'))[0]
  const deadLetters = [...new Set(view.transitions.map((t) => t.dead_letter_id).filter((d): d is string => Boolean(d)))]
  return {
    job: first
      ? { id: first.job_id, state: first.state, attempt: first.attempt, workerId: first.worker_id, error: first.result?.error ?? first.reason ?? null }
      : null,
    budgetExceeded: Boolean(view.budget?.exceeded) || view.jobs.some((j) => j.reason === 'budget_exceeded'),
    requestError: view.error ?? null,
    deadLetters,
    skipped: view.jobs.filter((j) => j.state === 'Skipped').map((j) => j.job_id),
  }
}
