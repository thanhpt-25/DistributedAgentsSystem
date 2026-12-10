import { describe, expect, it } from 'vitest'
import type { JobState, JobView, RequestView, Transition } from '../api/types'
import { MANAGER_LANE, UNASSIGNED_LANE, attemptBars, buildFlow, buildMessages, buildTimeline, generations, layersOf, rootCause } from './flow'

const T = (s: number) => new Date(Date.UTC(2026, 11, 10, 10, 0, s)).toISOString()
const at = (s: number) => Date.parse(T(s))

const job = (id: string, over: Partial<JobView> = {}): JobView => ({
  job_id: id, state: 'Succeeded', instruction: `do ${id}`, capabilities: ['research'], depends_on: [], attempt: 1,
  worker_id: 'w1', reason: null, result: null, ...over,
})

const tr = (job_id: string, from_state: JobState | null, to_state: JobState, attempt: number, s: number, worker_id?: string): Transition =>
  ({ job_id, from_state, to_state, attempt, at: T(s), ...(worker_id ? { worker_id } : {}) }) as Transition

/**
 * a and b run in parallel, c reads both. b fails on attempt 1, is retried, fails again; a replan replaces b with b2
 * (and c, Skipped, with c2).
 */
const transitions: Transition[] = [
  tr('a', null, 'Waiting', 0, 0), tr('b', null, 'Waiting', 0, 0), tr('c', null, 'Waiting', 0, 0),
  tr('a', 'Waiting', 'Ready', 1, 1), tr('b', 'Waiting', 'Ready', 1, 1),
  tr('a', 'Ready', 'Dispatched', 1, 2, 'w1'), tr('b', 'Ready', 'Dispatched', 1, 2, 'w2'),
  tr('b', 'Dispatched', 'Failed', 1, 5, 'w2'),
  tr('a', 'Dispatched', 'Succeeded', 1, 6, 'w1'),
  tr('b', 'Failed', 'Ready', 2, 7), tr('b', 'Ready', 'Dispatched', 2, 8, 'w3'), tr('b', 'Dispatched', 'Failed', 2, 10, 'w3'),
  tr('c', 'Waiting', 'Skipped', 0, 10),
  tr('b2', null, 'Waiting', 0, 12), tr('c2', null, 'Waiting', 0, 12),
  tr('b2', 'Waiting', 'Ready', 1, 12), tr('b2', 'Ready', 'Succeeded', 1, 15, 'w2'),
  tr('c2', 'Waiting', 'Ready', 1, 15), tr('c2', 'Ready', 'Dispatched', 1, 16, 'w1'),
]

const result = (attempt: number, content: string) => ({
  attempt, status: 'Succeeded' as const, content, error: null, usage: { input_tokens: 10, output_tokens: 4, total_tokens: 14 }, duration_ms: 3000,
})

const view = (over: Partial<RequestView> = {}): RequestView => ({
  request_id: 'r', status: 'Running', priority: 'normal', replans: 1,
  jobs: [
    job('a', { result: result(1, 'A says') }),
    job('b2', { worker_id: 'w2', result: result(1, 'B2 says') }),
    job('c2', { state: 'Dispatched', depends_on: ['a', 'b2'], capabilities: ['writing'] }),
  ],
  transitions, token_usage: {}, estimated_cost: null, replay_history: [], budget: null, webhook: null, ...over,
})

describe('plan generations', () => {
  it('groups Jobs by the moment they were created', () => {
    const g = generations(transitions)
    expect([g.get('a'), g.get('b'), g.get('c')]).toEqual([0, 0, 0])
    expect([g.get('b2'), g.get('c2')]).toEqual([1, 1])
  })
})

describe('layersOf', () => {
  it('puts a Job one column after its deepest dependency', () => {
    const l = layersOf([{ job_id: 'a', depends_on: [] }, { job_id: 'b', depends_on: ['a'] }, { job_id: 'c', depends_on: ['a', 'b'] }])
    expect([l.get('a'), l.get('b'), l.get('c')]).toEqual([0, 1, 2])
  })

  it('ignores unknown dependencies, self-references and cycles', () => {
    const l = layersOf([{ job_id: 'a', depends_on: ['zz', 'a'] }, { job_id: 'b', depends_on: ['c'] }, { job_id: 'c', depends_on: ['b'] }])
    expect(l.get('a')).toBe(0)
    expect(Number.isFinite(l.get('b'))).toBe(true)
  })
})

describe('buildFlow', () => {
  it('draws the current plan from depends_on and keeps replaced Jobs apart', () => {
    const f = buildFlow(view())
    expect(f.nodes.map((n) => [n.id, n.layer, n.generation])).toEqual([['a', 0, 0], ['b2', 0, 1], ['c2', 1, 1]])
    expect(f.edges).toEqual([{ from: 'a', to: 'c2' }, { from: 'b2', to: 'c2' }])
    expect(f.layers).toBe(2)
    expect(f.rows).toBe(2)
    expect(f.replaced.map((n) => [n.id, n.state, n.current])).toEqual([['b', 'Failed', false], ['c', 'Skipped', false]])
    expect(f.replaced[0].workerId).toBe('w3')
  })

  it('is empty before planning', () => {
    const f = buildFlow({ jobs: [], transitions: [] })
    expect(f).toMatchObject({ nodes: [], edges: [], replaced: [], layers: 0, rows: 0 })
  })
})

describe('attemptBars', () => {
  it('makes one bar per attempt, on the Worker that held it', () => {
    const bars = attemptBars(transitions)
    const b = bars.filter((x) => x.jobId === 'b')
    expect(b.map((x) => [x.attempt, x.lane, x.outcome, x.start, x.end, x.dispatchedAt])).toEqual([
      [1, 'w2', 'Failed', at(1), at(5), at(2)],
      [2, 'w3', 'Failed', at(7), at(10), at(8)],
    ])
  })

  it('takes the Worker from the result when no Dispatched was recorded', () => {
    const b2 = attemptBars(transitions).find((x) => x.jobId === 'b2')
    expect(b2).toMatchObject({ lane: 'w2', outcome: 'Succeeded', dispatchedAt: null, end: at(15) })
  })

  it('leaves a running attempt open', () => {
    expect(attemptBars(transitions).find((x) => x.jobId === 'c2')).toMatchObject({ end: null, lane: 'w1' })
  })

  it('starts an attempt whose Ready was not logged at the Job\'s previous transition', () => {
    const bars = attemptBars([tr('x', null, 'Ready', 0, 0), tr('x', 'Ready', 'Succeeded', 1, 5, 'w4')])
    expect(bars).toEqual([{ jobId: 'x', attempt: 1, lane: 'w4', start: at(0), end: at(5), dispatchedAt: null, outcome: 'Succeeded' }])
  })

  it('closes an attempt when a newer one starts without a terminal state', () => {
    const bars = attemptBars([tr('x', null, 'Ready', 1, 0), tr('x', 'Ready', 'Ready', 2, 4)])
    expect(bars.map((b) => [b.attempt, b.end, b.outcome, b.lane])).toEqual([[1, at(4), 'Ready', UNASSIGNED_LANE], [2, null, 'Ready', UNASSIGNED_LANE]])
  })
})

describe('buildTimeline', () => {
  it('has a Manager lane with plan and replan markers, then one lane per Worker in order of first work', () => {
    const tl = buildTimeline(view(), at(20))
    expect(tl.lanes).toEqual([MANAGER_LANE, 'w1', 'w2', 'w3'])
    expect(tl.markers.map((m) => m.label)).toEqual(['plan', 'replan 1'])
    expect(tl.start).toBe(at(0))
    expect(tl.end).toBe(at(20)) // still running: up to now
  })

  it('ends at the last transition of a finished request and marks how it ended', () => {
    const done = view({ status: 'Completed', transitions: [...transitions.slice(0, -1), tr('c2', 'Ready', 'Succeeded', 1, 18, 'w1'), { scope: 'request', from_status: 'Running', to_status: 'Completed', at: T(19) }] })
    const tl = buildTimeline(done, at(99))
    expect(tl.end).toBe(at(19))
    expect(tl.markers.at(-1)).toMatchObject({ label: 'completed', tone: 'success' })
  })

  it('names the worker of a Job still waiting from its record', () => {
    const tl = buildTimeline({ status: 'Running', jobs: [job('x', { worker_id: 'w9', attempt: 1 })], transitions: [tr('x', null, 'Ready', 1, 0)] }, at(3))
    expect(tl.lanes).toEqual([MANAGER_LANE, 'w9'])
  })
})

describe('buildMessages', () => {
  it('pairs each dispatch with its answer, in time order, and shows a failed attempt', () => {
    const v = view({ jobs: [...view().jobs, job('b', { state: 'Failed', attempt: 2, worker_id: 'w3', reason: 'tool_rounds_exceeded' })] })
    const m = buildMessages(v).map((x) => `${x.kind}:${x.jobId}#${x.attempt}`)
    expect(m).toEqual([
      'dispatch:a#1', 'dispatch:b#1', 'failure:b#1', 'result:a#1', 'dispatch:b#2', 'failure:b#2',
      'dispatch:b2#1', 'result:b2#1', 'dispatch:c2#1',
    ])
    const last = buildMessages(v).find((x) => x.kind === 'failure' && x.attempt === 2)
    expect(last).toMatchObject({ error: 'tool_rounds_exceeded', from: 'w3' })
  })

  it('still shows a result the transitions do not cover', () => {
    const m = buildMessages({ jobs: [job('z', { result: result(1, 'late') })], transitions: [] })
    expect(m.map((x) => x.kind)).toEqual(['result'])
  })
})

describe('rootCause', () => {
  it('is null unless the request failed or was cancelled', () => {
    expect(rootCause(view())).toBeNull()
  })

  it('names the first Job that failed, the skipped ones and the dead letters', () => {
    const failed = view({
      status: 'Failed',
      error: 'jobs_failed',
      jobs: [
        job('a'),
        job('b', { state: 'Failed', attempt: 2, worker_id: 'w3', result: { ...result(2, ''), status: 'Failed', error: 'model refused' } }),
        job('c', { state: 'Skipped', depends_on: ['b'] }),
      ],
      transitions: [...transitions.slice(0, 12), { ...tr('b', 'Dispatched', 'Failed', 2, 10, 'w3'), dead_letter_id: 'd1' } as Transition],
    })
    expect(rootCause(failed)).toEqual({
      job: { id: 'b', state: 'Failed', attempt: 2, workerId: 'w3', error: 'model refused' },
      budgetExceeded: false,
      requestError: 'jobs_failed',
      deadLetters: ['d1'],
      skipped: ['c'],
    })
  })

  it('says when the budget stopped the request', () => {
    const v = view({ status: 'Failed', jobs: [job('a', { state: 'Failed', reason: 'budget_exceeded' })], transitions: [] })
    expect(rootCause(v)).toMatchObject({ budgetExceeded: true, job: { id: 'a', error: 'budget_exceeded' } })
  })
})
