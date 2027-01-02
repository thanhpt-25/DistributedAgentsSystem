import { describe, expect, it } from 'vitest'
import type { JobView, RequestView, Transition } from '../api/types'
import { differences, finalJobs, jobFigures, jobKey, pairJobs, replacedJobs, requestFigures } from './compare'

const job = (id: string, capabilities: string[], depends_on: string[] = [], extra: Partial<JobView> = {}): JobView => ({
  job_id: id, state: 'Succeeded', instruction: `do ${id}`, capabilities, depends_on, attempt: 1, worker_id: null, reason: null, result: null, ...extra,
})
const ids = (p: ReturnType<typeof pairJobs>) => ({
  pairs: p.pairs.map((x) => [x.a.job_id, x.b.job_id, x.final]), onlyA: p.onlyA.map((j) => j.job_id), onlyB: p.onlyB.map((j) => j.job_id),
})
const t = (job_id: string, attempt: number, at: string): Transition => ({ job_id, from_state: 'Ready', to_state: 'Dispatched', attempt, worker_id: null, at }) as Transition

describe('pairJobs', () => {
  it('pairs the same plan by capability and order, and the final Jobs with each other', () => {
    const a = [job('a1', ['research']), job('a2', ['research']), job('a3', ['code', 'analysis'], ['a1', 'a2'])]
    const b = [job('b1', ['research']), job('b2', ['research']), job('b3', ['analysis', 'code'], ['b1', 'b2'])]
    expect(ids(pairJobs(a, b))).toEqual({ pairs: [['a1', 'b1', false], ['a2', 'b2', false], ['a3', 'b3', true]], onlyA: [], onlyB: [] })
  })

  it('pairs final Jobs of different capabilities, and lists a Job without a partner apart', () => {
    const a = [job('a1', ['research']), job('a2', ['review']), job('a3', ['synth'], ['a1', 'a2'])]
    const b = [job('b1', ['research']), job('b2', ['code']), job('b3', ['analysis'], ['b1', 'b2'])]
    expect(ids(pairJobs(a, b))).toEqual({ pairs: [['a1', 'b1', false], ['a3', 'b3', true]], onlyA: ['a2'], onlyB: ['b2'] })
  })

  it('pairs by key when a plan has more than one final Job', () => {
    const a = [job('a1', ['research']), job('a2', ['review'])]
    const b = [job('b1', ['review'])]
    expect(ids(pairJobs(a, b))).toEqual({ pairs: [['a2', 'b1', false]], onlyA: ['a1'], onlyB: [] })
    expect(ids(pairJobs([], []))).toEqual({ pairs: [], onlyA: [], onlyB: [] })
  })

  it('names keys and final Jobs', () => {
    expect(jobKey({ capabilities: ['b', 'a'] })).toBe('a, b')
    expect(jobKey({ capabilities: [] })).toBe('no capability')
    expect(finalJobs([job('x', []), job('y', [], ['x'])]).map((j) => j.job_id)).toEqual(['y'])
  })
})

describe('figures', () => {
  const transitions = [t('j1', 1, '2026-12-01T10:00:00Z'), t('j1', 2, '2026-12-01T10:00:05Z'), t('old', 1, '2026-12-01T10:00:06Z'), t('old', 1, '2026-12-01T10:00:07Z')]
  const view = {
    request_id: 'r', status: 'Completed', replans: 1, jobs: [job('j1', ['research'])], transitions,
    token_usage: { total: { input_tokens: 100, output_tokens: 20, total_tokens: 120 } }, estimated_cost: { amount: '0.02', currency: 'USD', complete: true },
  } as unknown as RequestView

  it('lists Jobs a replan replaced once each, in order', () => {
    expect(replacedJobs(view)).toEqual(['old'])
  })

  it('sums a Request and a Job', () => {
    expect(requestFigures(view)).toEqual({ status: 'Completed', jobs: 1, replans: 1, tokens: 120, cost: '0.02 USD', durationMs: 7000 })
    expect(requestFigures({ ...view, transitions: [], token_usage: {}, estimated_cost: null })).toMatchObject({ tokens: null, cost: null, durationMs: null })
    expect(requestFigures({ ...view, token_usage: { total: 7 } }).tokens).toBe(7)
    const j = job('j1', ['research'], [], {
      result: { attempt: 2, status: 'Succeeded', content: 'x', error: null, usage: { input_tokens: 1, output_tokens: 2, total_tokens: 3 }, duration_ms: 900 },
      reviews: [
        { attempt: 1, verdict: 'rework', effect: 'rework', feedback: '', at: null },
        { attempt: 2, verdict: 'pass', effect: 'succeeded', feedback: '', at: null },
      ],
      llm_calls: [
        { kind: 'completion', model: 'm-b', fallback: false, duration_ms: 1, input_tokens: 1, output_tokens: 1, retries: 0, outcome: 'ok', tool_calls: 0, cost: null },
        { kind: 'review', model: 'm-a', fallback: false, duration_ms: 1, input_tokens: 1, output_tokens: 1, retries: 0, outcome: 'ok', tool_calls: 0, cost: null },
        { kind: 'completion', model: null, fallback: null, duration_ms: null, input_tokens: 0, output_tokens: 0, retries: null, outcome: null, tool_calls: null, cost: null },
      ],
      llm_totals: { calls: 3, input_tokens: 40, output_tokens: 10, duration_ms: 5, cost: '0.001' },
    })
    expect(jobFigures(j, transitions)).toEqual({
      state: 'Succeeded', attempts: 2, durationMs: 900, verdict: 'pass', reworks: 1, calls: 3, models: 'm-a, m-b', tokens: 50, cost: '0.001',
    })
    expect(jobFigures({ ...j, llm_totals: undefined, llm_calls: undefined, reviews: undefined }, [])).toMatchObject({ tokens: 3, calls: null, verdict: null, reworks: 0, models: '' })
    expect(jobFigures(job('n', []), []).tokens).toBeNull()
  })

  it('names the figures that differ', () => {
    expect(differences({ x: 1, y: 'a' }, { x: 2, y: 'a' }, { x: 'tokens', y: 'state' })).toEqual(['tokens'])
  })
})
