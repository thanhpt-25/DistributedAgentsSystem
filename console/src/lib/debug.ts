// What a Job was told, handed and spent (Console v2 Phase C, das-trace-debug Req 9): the review badge of a node, the
// label of a handoff edge and the log commands of a Request. Pure, unit-tested in debug.test.ts.
import type { JobView, ReviewView } from '../api/types'

export interface ReviewBadge {
  verdict: ReviewView['verdict']
  /** Reworks the reviewer asked for, over every attempt. */
  reworks: number
  /** Shown on the node and read by a screen reader: an icon and a word, so colour is never the only sign. */
  text: string
  tone: 'success' | 'warning' | 'danger' | 'secondary'
}

const ICON: Record<ReviewView['verdict'], string> = { pass: '✓', rework: '↻', fail: '✗', error: '!' }
const TONE: Record<ReviewView['verdict'], ReviewBadge['tone']> = { pass: 'success', rework: 'warning', fail: 'danger', error: 'secondary' }

/** The last verdict on a reviewed Job and its reworks (Req 9.1), `null` for a Job never reviewed. */
export function reviewBadge(job: Pick<JobView, 'reviews'> | null | undefined): ReviewBadge | null {
  const reviews = job?.reviews ?? []
  if (reviews.length === 0) return null
  const last = [...reviews].sort((a, b) => a.attempt - b.attempt).at(-1) as ReviewView
  const reworks = reviews.filter((r) => r.effect === 'rework').length
  return {
    verdict: last.verdict,
    reworks,
    text: `${ICON[last.verdict]} ${last.verdict}${reworks ? ` · ${reworks} rework${reworks > 1 ? 's' : ''}` : ''}`,
    tone: TONE[last.verdict],
  }
}

const bytes = (n: number): string => (n < 1024 ? `${n} B` : `${(n / 1024).toFixed(n < 10 * 1024 ? 1 : 0)} KB`)

/** The label of the edge `from → to` (Req 9.3): how `to` was handed `from`'s result, `null` without a report. */
export function handoffLabel(from: string, to: Pick<JobView, 'handoff'> | null | undefined): string | null {
  const dep = to?.handoff?.deps.find((d) => d.job_id === from)
  if (!dep) return null
  const reads = dep.reads ? ` · ${dep.reads} read${dep.reads > 1 ? 's' : ''}` : ''
  if (dep.shown === 'full') return `full${reads}`
  return `${dep.shown} ✂ ${bytes(Math.max(0, dep.bytes - dep.shown_bytes))}${reads}`
}

/** A request_id is hex from the Gateway; anything else is quoted so a pasted command stays one argument. */
const arg = (s: string): string => (/^[A-Za-z0-9_-]+$/.test(s) ? s : `'${s.replace(/'/g, `'\\''`)}'`)

/** Commands that show the log lines of one Request (Req 9.6), in place of a Logs tab: every line of every agent
 * carries its `request_id`. */
export function logCommands(requestId: string): { label: string; command: string }[] {
  const id = arg(requestId)
  return [
    { label: 'Docker Compose', command: `docker compose -f deploy/docker-compose.yml logs --no-color --no-log-prefix | grep -F ${id}` },
    { label: 'Kubernetes (Helm)', command: `kubectl logs -l app.kubernetes.io/name=das --all-containers --prefix --tail=-1 --max-log-requests=50 | grep -F ${id}` },
  ]
}

/** Time of a call, or of the calls of an attempt. */
export const callTime = (ms: number | null): string => (ms === null ? '–' : ms < 1000 ? `${ms} ms` : `${(ms / 1000).toFixed(1)} s`)
