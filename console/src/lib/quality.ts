// Pure helpers of the Quality page (das-quality Req 6): comparing two eval runs task by task, the trend of one task set,
// and daily metric series shaped for a chart and for the table that stands in for it.
import type { EvalRun, EvalRunSummary, EvalTask, MetricRange } from '../api/types'

export interface TaskPair {
  id: string
  kind: string
  a: EvalTask | null
  b: EvalTask | null
  /** b minus a, when both were graded. */
  delta: number | null
}

/** One row per task id in either run, sorted by id; a task in one run only has `null` on the other side (Req 6.3). */
export function pairTasks(a: EvalRun, b: EvalRun): TaskPair[] {
  const left = new Map(a.report.tasks.map((t) => [t.id, t]))
  const right = new Map(b.report.tasks.map((t) => [t.id, t]))
  const ids = [...new Set([...left.keys(), ...right.keys()])].sort()
  return ids.map((id) => {
    const x = left.get(id) ?? null
    const y = right.get(id) ?? null
    const delta = x?.score != null && y?.score != null ? y.score - x.score : null
    return { id, kind: (x ?? y)?.kind ?? '', a: x, b: y, delta }
  })
}

/** Every kind either run scored, with both means (from `mean_score_by_kind`). */
export function kindScores(a: EvalRunSummary, b: EvalRunSummary): { kind: string; a: number | null; b: number | null }[] {
  const ka = a.mean_score_by_kind ?? {}
  const kb = b.mean_score_by_kind ?? {}
  return [...new Set([...Object.keys(ka), ...Object.keys(kb)])].sort().map((kind) => ({ kind, a: ka[kind] ?? null, b: kb[kind] ?? null }))
}

export const score = (v: number | null | undefined): string => (v == null ? '–' : v.toFixed(3))

/** A signed difference with a word, so it is never read from colour alone (Req 7.5 and 8.4 carry the same rule). */
export function deltaText(d: number | null, digits = 3): string {
  if (d == null) return '–'
  if (Math.abs(d) < 0.5 * 10 ** -digits) return '0 (same)'
  return `${d > 0 ? '+' : '−'}${Math.abs(d).toFixed(digits)} (${d > 0 ? 'higher' : 'lower'})`
}

export const ms = (v: number | null | undefined): string => (v == null ? '–' : `${(v / 1000).toFixed(1)} s`)

export interface Chart {
  labels: string[]
  series: { label: string; values: (number | null)[] }[]
}

/** The mean score of one task set's runs over time, one line per mode (Req 6.2). Oldest first. */
export function trend(runs: EvalRunSummary[], taskSet: string): Chart {
  const mine = runs.filter((r) => r.labels.task_set === taskSet).sort((x, y) => x.recorded_at.localeCompare(y.recorded_at))
  const modes = [...new Set(mine.map((r) => r.labels.mode))].sort()
  return {
    labels: mine.map((r) => `${r.recorded_at.slice(0, 10)} ${r.labels.note ?? r.id}`),
    series: modes.map((mode) => ({ label: mode, values: mine.map((r) => (r.labels.mode === mode ? r.mean_score : null)) })),
  }
}

/** A daily metric as a chart: one label per day (UTC date), one series per label set, named by `name(labels)`. */
export function dailyChart(metric: MetricRange | undefined, name: (labels: Record<string, string>) => string): Chart {
  if (!metric) return { labels: [], series: [] }
  const days = [...new Set(metric.series.flatMap((s) => s.values.map(([t]) => t.slice(0, 10))))].sort()
  const series = metric.series
    .map((s) => {
      const byDay = new Map(s.values.map(([t, v]) => [t.slice(0, 10), v]))
      return { label: name(s.labels), values: days.map((d) => byDay.get(d) ?? null) }
    })
    .sort((x, y) => x.label.localeCompare(y.label))
  return { labels: days, series }
}

export const taskSets = (runs: EvalRunSummary[]): string[] => [...new Set(runs.map((r) => r.labels.task_set))].sort()
