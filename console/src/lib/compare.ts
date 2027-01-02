// Job_Pairing and the figures of the Compare view (das-quality Req 7, story CM-8): two Requests of the same prompt, side
// by side. Job ids differ between runs, so Jobs pair by what they do: their Capabilities, then their order in the plan.
import type { JobView, RequestView, Transition } from '../api/types'

export interface JobPairing {
  /** Both sides' Jobs that do the same work; the final Jobs come last. */
  pairs: { a: JobView; b: JobView; final: boolean }[]
  onlyA: JobView[]
  onlyB: JobView[]
}

/** The Capabilities of a Job, sorted: two Jobs with the same key do the same kind of work. */
export const jobKey = (j: Pick<JobView, 'capabilities'>): string => [...(j.capabilities ?? [])].sort().join(', ') || 'no capability'

/** The Jobs nothing else depends on: the plan's final Job, as the reviewer finds it when the plan marks none. */
export function finalJobs(jobs: JobView[]): JobView[] {
  const needed = new Set(jobs.flatMap((j) => j.depends_on ?? []))
  return jobs.filter((j) => !needed.has(j.job_id))
}

/** Pair two current plans (Req 7.3): the single final Job of each pairs with the other whatever its Capabilities; the
 * rest pair by key, and inside a key by their order in the plan. */
export function pairJobs(a: JobView[], b: JobView[]): JobPairing {
  const finalA = finalJobs(a)
  const finalB = finalJobs(b)
  const finals = finalA.length === 1 && finalB.length === 1 ? { a: finalA[0], b: finalB[0], final: true } : null
  const rest = (jobs: JobView[], skip: JobView | undefined) => jobs.filter((j) => j !== skip)
  const restB = rest(b, finals?.b)
  const byKey = new Map<string, JobView[]>()
  for (const j of restB) byKey.set(jobKey(j), [...(byKey.get(jobKey(j)) ?? []), j])
  const pairs: JobPairing['pairs'] = []
  const onlyA: JobView[] = []
  for (const j of rest(a, finals?.a)) {
    const partner = byKey.get(jobKey(j))?.shift()
    if (partner) pairs.push({ a: j, b: partner, final: false })
    else onlyA.push(j)
  }
  const paired = new Set(pairs.map((p) => p.b))
  const onlyB = restB.filter((j) => !paired.has(j))
  if (finals) pairs.push(finals)
  return { pairs, onlyA, onlyB }
}

/** Jobs a replan replaced: they have transitions but are no longer in the plan (Req 7.3). */
export function replacedJobs(view: Pick<RequestView, 'jobs' | 'transitions'>): string[] {
  const present = new Set(view.jobs.map((j) => j.job_id))
  const seen: string[] = []
  for (const t of view.transitions) {
    if (t.scope !== 'request' && !present.has(t.job_id) && !seen.includes(t.job_id)) seen.push(t.job_id)
  }
  return seen
}

const attemptsOf = (transitions: Transition[], jobId: string): number =>
  Math.max(0, ...transitions.map((t) => (t.scope !== 'request' && t.job_id === jobId ? t.attempt : 0)))

export interface JobFigures {
  state: string
  attempts: number
  durationMs: number | null
  verdict: string | null
  reworks: number
  calls: number | null
  models: string
  tokens: number | null
  cost: string | null
}

/** What the view shows of one Job (Req 7.4). */
export function jobFigures(j: JobView, transitions: Transition[]): JobFigures {
  const totals = j.llm_totals
  const models = [...new Set((j.llm_calls ?? []).map((c) => c.model).filter((m): m is string => !!m))].sort()
  return {
    state: j.state,
    attempts: attemptsOf(transitions, j.job_id),
    durationMs: j.result?.duration_ms ?? null,
    verdict: j.reviews?.at(-1)?.verdict ?? null,
    reworks: (j.reviews ?? []).filter((r) => r.verdict === 'rework').length,
    calls: totals?.calls ?? null,
    models: models.join(', '),
    tokens: totals ? totals.input_tokens + totals.output_tokens : (j.result?.usage.total_tokens ?? null),
    cost: totals?.cost ?? null,
  }
}

export interface RequestFigures {
  status: string
  jobs: number
  replans: number
  tokens: number | null
  cost: string | null
  durationMs: number | null
}

/** The Request's total tokens: `token_usage.total` is a TokenUsage (`total_tokens`) on the Gateway. */
function totalTokens(total: { total_tokens?: unknown } | number | undefined): number | null {
  if (typeof total === 'number') return total
  return typeof total?.total_tokens === 'number' ? total.total_tokens : null
}

/** What the view shows of one Request (Req 7.4). */
export function requestFigures(v: RequestView): RequestFigures {
  const first = v.transitions[0]?.at
  const last = v.transitions.at(-1)?.at
  const total = v.token_usage.total as { total_tokens?: unknown } | number | undefined
  return {
    status: v.status,
    jobs: v.jobs.length,
    replans: v.replans,
    tokens: totalTokens(total),
    cost: v.estimated_cost ? `${v.estimated_cost.amount} ${v.estimated_cost.currency}` : null,
    durationMs: first && last ? Date.parse(last) - Date.parse(first) : null,
  }
}

/** The names of the figures that differ (Req 7.5: a difference is said in words, not shown by colour alone). */
export function differences<T extends object>(a: T, b: T, labels: Record<keyof T, string>): string[] {
  return (Object.keys(labels) as (keyof T)[]).filter((k) => a[k] !== b[k]).map((k) => labels[k])
}
