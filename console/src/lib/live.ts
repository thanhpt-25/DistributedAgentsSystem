// Pure helpers of the Live feed (GET /v1/admin/events): decode a frame, describe it in one line, filter it.
import type { SseFrame, StreamState } from '../api/events'
import type { LiveEvent } from '../api/types'

/** Frames kept in memory; older ones fall off (plan section 7.5). */
export const LIVE_MAX = 2000

const str = (v: unknown): string => (typeof v === 'string' ? v : v === null || v === undefined ? '' : String(v))

/** A Live feed frame as a LiveEvent, or null for anything else (a keepalive, a malformed frame). */
export function toLiveEvent(frame: SseFrame): LiveEvent | null {
  const d = frame.data
  if (typeof d !== 'object' || d === null) return null
  const e = d as Partial<LiveEvent>
  if (typeof e.type !== 'string' || typeof e.request_id !== 'string' || typeof e.data !== 'object' || e.data === null) return null
  return {
    event_id: str(e.event_id) || frame.id,
    request_id: e.request_id,
    tenant: str(e.tenant) || 'default',
    type: e.type,
    capabilities: Array.isArray(e.capabilities) ? e.capabilities.map(String) : null,
    data: e.data as Record<string, unknown>,
  }
}

/** The state an event reports: a Job's new state, or a finished Request's status. */
export function stateOf(e: LiveEvent): string {
  if (e.type === 'job.transition') return str(e.data.to)
  return str(e.data.status)
}

/** One line for a row of the feed. Events carry no prompt, instruction or result, so nothing here can leak one. */
export function describe(e: LiveEvent): string {
  const d = e.data
  switch (e.type) {
    case 'job.transition': {
      const worker = d.worker_id ? ` · ${str(d.worker_id)}` : ''
      return `${str(d.job_id)}  ${str(d.from) || '∅'} → ${str(d.to)} · attempt ${str(d.attempt)}${worker}`
    }
    case 'request.planned': {
      const jobs = Array.isArray(d.jobs) ? d.jobs.length : null
      return jobs === null ? 'planned' : `planned ${jobs} job${jobs === 1 ? '' : 's'}`
    }
    case 'request.replanned':
      return 'replanned'
    case 'request.created':
    case 'request.reopened':
      return str(d.status)
    default: {
      const err = d.error ? ` · ${str(d.error)}` : ''
      return `${str(d.status)}${err}`
    }
  }
}

export interface LiveFilter {
  /** '' any, 'job' job.transition only, 'request' request.* only, or one exact type. */
  type: string
  capability: string
  state: string
  q: string
}

export const NO_FILTER: LiveFilter = { type: '', capability: '', state: '', q: '' }

export function matchesLive(e: LiveEvent, f: LiveFilter): boolean {
  if (f.type === 'job' && e.type !== 'job.transition') return false
  if (f.type === 'request' && !e.type.startsWith('request.')) return false
  if (f.type && f.type !== 'job' && f.type !== 'request' && e.type !== f.type) return false
  if (f.capability && !(e.capabilities ?? []).includes(f.capability)) return false
  if (f.state && stateOf(e) !== f.state) return false
  const needle = f.q.trim().toLowerCase()
  if (needle && ![e.request_id, e.tenant, describe(e)].some((s) => s.toLowerCase().includes(needle))) return false
  return true
}

/** `prev` followed by `batch`, keeping the newest `max`. */
export const appendCapped = <T,>(prev: readonly T[], batch: readonly T[], max = LIVE_MAX): T[] =>
  batch.length === 0 ? (prev as T[]) : [...prev, ...batch].slice(-max)

/** Distinct values seen in the buffer, for the filter dropdowns. */
export function seen(events: readonly LiveEvent[]): { types: string[]; capabilities: string[]; states: string[] } {
  const types = new Set<string>()
  const caps = new Set<string>()
  const states = new Set<string>()
  for (const e of events) {
    types.add(e.type)
    for (const c of e.capabilities ?? []) caps.add(c)
    const s = stateOf(e)
    if (s) states.add(s)
  }
  const sorted = (s: Set<string>) => [...s].sort()
  return { types: sorted(types), capabilities: sorted(caps), states: sorted(states) }
}

type Tone = 'success' | 'info' | 'warning' | 'danger' | 'secondary'
const STATE_TONE: Record<string, Tone> = { live: 'success', connecting: 'info', reconnecting: 'warning', ended: 'secondary' }

/** Badge colour of a stream's connection state; an `error <status>` is red. */
export const streamTone = (s: StreamState): Tone => STATE_TONE[s] ?? 'danger'

/** Wall-clock time of an event: its own `at` when it has one, else the stream ID's milliseconds. */
export function eventTime(e: LiveEvent): string {
  const at = typeof e.data.at === 'string' ? Date.parse(e.data.at) : NaN
  const ms = Number.isFinite(at) ? at : Number(e.event_id.split('-')[0])
  return Number.isFinite(ms) ? new Date(ms).toLocaleTimeString(undefined, { hour12: false }) : '–'
}
