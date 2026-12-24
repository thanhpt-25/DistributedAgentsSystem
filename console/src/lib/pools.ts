// Pure helpers of the Worker pools page: what a pool is meant to be, and what its phase means in words.
import type { PoolSettings, WorkerPool } from '../api/types'
import type { Tone } from '../ui/parts'

const MAX_CONCURRENCY = 100

/** The size asked for: the Operator's, else the one of the Helm values. */
export function desiredSize(p: WorkerPool): string {
  const value = (key: 'replicas' | 'min_replicas' | 'max_replicas') => p.desired[key] ?? p.default[key] ?? '?'
  return p.mode === 'keda' ? `${value('min_replicas')} to ${value('max_replicas')}` : String(value('replicas'))
}

export const isChanged = (p: WorkerPool): boolean => Object.values(p.desired).some((v) => v !== null && v !== undefined)

const jobs = (n: number) => `${n} Job${n === 1 ? '' : 's'}`

export function phaseOf(p: WorkerPool): { label: string; tone: Tone } {
  const o = p.observed
  if (!o) return { label: 'waiting for the controller', tone: 'secondary' }
  switch (o.phase) {
    case 'stable':
      return { label: 'stable', tone: 'success' }
    case 'growing':
      return { label: `starting, ${o.ready ?? 0} of ${o.replicas ?? '?'} ready`, tone: 'info' }
    case 'draining': {
      const leaving = p.members.filter((m) => m.status === 'Draining')
      const held = leaving.reduce((n, m) => n + m.in_flight, 0)
      return { label: `draining ${leaving.length}, ${jobs(held)} left`, tone: 'warning' }
    }
    case 'restarting':
      return { label: o.restart ? `restarting, ${o.restart.done ?? 0} of ${o.restart.total ?? '?'} done` : 'restarting', tone: 'warning' }
    case 'failed':
      return { label: 'restart stopped', tone: 'danger' }
  }
}

export type PoolForm = Record<'replicas' | 'min_replicas' | 'max_replicas' | 'concurrency_limit', string>

const text = (v: number | null | undefined) => (v === null || v === undefined ? '' : String(v))

export const toForm = (p: WorkerPool): PoolForm => ({
  replicas: text(p.desired.replicas), min_replicas: text(p.desired.min_replicas), max_replicas: text(p.desired.max_replicas),
  concurrency_limit: text(p.desired.concurrency_limit),
})

/** The changed fields of the form as a PUT body (an empty field returns to the Helm values), or what is wrong with it. */
export function readForm(p: WorkerPool, form: PoolForm, maxReplicas: number): { settings: PoolSettings } | { error: string } {
  const before = toForm(p)
  const settings: PoolSettings = {}
  const sizes = p.mode === 'keda' ? (['min_replicas', 'max_replicas'] as const) : (['replicas'] as const)
  for (const key of [...sizes, 'concurrency_limit'] as const) {
    const value = form[key].trim()
    const max = key === 'concurrency_limit' ? MAX_CONCURRENCY : maxReplicas
    if (value !== '' && !(/^\d+$/.test(value) && Number(value) >= 1 && Number(value) <= max)) return { error: `Enter a whole number from 1 to ${max}.` }
    if (value !== before[key]) settings[key] = value === '' ? null : Number(value)
  }
  if (p.mode === 'keda') {
    const bound = (key: 'min_replicas' | 'max_replicas') => Number(form[key].trim() || p.default[key])
    if (bound('min_replicas') > bound('max_replicas')) return { error: 'The minimum is above the maximum.' }
  }
  return { settings }
}

/** How many Workers would leave with this form. The controller picks the least busy ones. */
export function leaving(p: WorkerPool, form: PoolForm): number {
  if (p.mode === 'keda') return 0
  const target = Number(form.replicas.trim() || p.default.replicas)
  return Math.max(0, (p.observed?.replicas ?? 0) - target)
}
