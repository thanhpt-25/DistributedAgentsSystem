// Fixtures of the Quality page: two eval runs of one task set and the daily metric answers.
import type { EvalRun, EvalRunSummary, MetricRange } from '../api/types'

const totals = (mean: number, p95: number) => ({
  tasks: 2, graded: 2, answer_failures: 0, judge_failures: 0, mean_score: mean,
  mean_score_by_kind: { analysis: mean, simple: 1 }, total_tokens: 4000, mean_llm_calls: 5, p50_latency_ms: 20_000, p95_latency_ms: p95,
})

export const RUN_A: EvalRunSummary = {
  id: 'er_000000000000000a', labels: { task_set: 'eval-hard', mode: 'single', note: 'single-hard.json' },
  recorded_at: '2026-12-20T10:00:00.000Z', bytes: 38000, ...totals(0.5, 60_000),
}
export const RUN_B: EvalRunSummary = {
  id: 'er_000000000000000b', labels: { task_set: 'eval-hard', mode: 'das', note: 'das-hard.json', commit: 'abc1234' },
  recorded_at: '2026-12-21T10:00:00.000Z', bytes: 39000, ...totals(0.75, 90_000),
}

const task = (id: string, s: number | null, reason: string) => ({
  id, kind: 'analysis', status: 'Completed', score: s, tokens: { total: 2000 }, llm_calls: 5, latency_ms: 21_000, error: null,
  checks: [{ id: 'facts', weight: 2, score: s, reason }],
})

export const FULL_A: EvalRun = { ...RUN_A, report: { tasks: [task('t-cap', 0.5, 'misses <b>one</b> source'), task('t-old', 1, 'fine')], totals: {} } }
export const FULL_B: EvalRun = { ...RUN_B, report: { tasks: [task('t-cap', 1, 'cites both'), task('t-new', 0.5, 'partly')], totals: {} } }

export const range = (name: string, labels: Record<string, string>[]): MetricRange => ({
  name, range: '7d',
  series: labels.map((l, i) => ({ labels: l, values: [['2026-12-30T00:00:00.000Z', i + 1], ['2026-12-31T00:00:00.000Z', null]] })),
})
