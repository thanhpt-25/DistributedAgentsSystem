import { describe, expect, it } from 'vitest'
import type { LiveEvent } from '../api/types'
import { appendCapped, describe as describeEvent, eventTime, matchesLive, NO_FILTER, seen, stateOf, streamTone, toLiveEvent } from './live'

const ev = (over: Partial<LiveEvent> = {}): LiveEvent => ({
  event_id: '1700000000000-0', request_id: 'req-1', tenant: 'acme', type: 'job.transition', capabilities: ['research'],
  data: { job_id: 'j1', from: 'Dispatched', to: 'Succeeded', attempt: 1, worker_id: 'w-2', at: '2026-12-10T10:02:11.204Z' }, ...over,
})

describe('toLiveEvent', () => {
  it('reads a frame of the Live feed', () => {
    const e = toLiveEvent({ event: 'job.transition', id: '5-1', data: { ...ev(), event_id: undefined } })
    expect(e).toMatchObject({ event_id: '5-1', request_id: 'req-1', capabilities: ['research'] })
  })
  it('defaults the tenant and drops what is not an event', () => {
    expect(toLiveEvent({ event: 'x', id: '1-0', data: { type: 'request.created', request_id: 'r', data: {} } })?.tenant).toBe('default')
    expect(toLiveEvent({ event: 'x', id: '1-0', data: 'text' })).toBeNull()
    expect(toLiveEvent({ event: 'x', id: '1-0', data: { type: 'x' } })).toBeNull()
    expect(toLiveEvent({ event: 'x', id: '1-0', data: { type: 'x', request_id: 'r', data: {}, capabilities: 'nope' } })?.capabilities).toBeNull()
  })
})

describe('describe and stateOf', () => {
  it('says what changed in one line', () => {
    expect(describeEvent(ev())).toBe('j1  Dispatched → Succeeded · attempt 1 · w-2')
    expect(describeEvent(ev({ data: { job_id: 'j1', from: null, to: 'Waiting', attempt: 0 } }))).toBe('j1  ∅ → Waiting · attempt 0')
    expect(describeEvent(ev({ type: 'request.planned', data: { jobs: [{}, {}] } }))).toBe('planned 2 jobs')
    expect(describeEvent(ev({ type: 'request.planned', data: { jobs: [{}] } }))).toBe('planned 1 job')
    expect(describeEvent(ev({ type: 'request.planned', data: {} }))).toBe('planned')
    expect(describeEvent(ev({ type: 'request.replanned', data: {} }))).toBe('replanned')
    expect(describeEvent(ev({ type: 'request.created', data: { status: 'Pending' } }))).toBe('Pending')
    expect(describeEvent(ev({ type: 'request.failed', data: { status: 'Failed', error: 'budget_exceeded' } }))).toBe('Failed · budget_exceeded')
  })
  it('reads the state from a transition or a status', () => {
    expect(stateOf(ev())).toBe('Succeeded')
    expect(stateOf(ev({ type: 'request.completed', data: { status: 'Completed' } }))).toBe('Completed')
  })
})

describe('matchesLive', () => {
  it('filters by kind, exact type, capability, state and text', () => {
    const e = ev()
    expect(matchesLive(e, NO_FILTER)).toBe(true)
    expect(matchesLive(e, { ...NO_FILTER, type: 'job' })).toBe(true)
    expect(matchesLive(e, { ...NO_FILTER, type: 'request' })).toBe(false)
    expect(matchesLive(ev({ type: 'request.failed', data: {} }), { ...NO_FILTER, type: 'job' })).toBe(false)
    expect(matchesLive(e, { ...NO_FILTER, type: 'request.failed' })).toBe(false)
    expect(matchesLive(e, { ...NO_FILTER, capability: 'research' })).toBe(true)
    expect(matchesLive(e, { ...NO_FILTER, capability: 'writing' })).toBe(false)
    expect(matchesLive(e, { ...NO_FILTER, state: 'Failed' })).toBe(false)
    expect(matchesLive(e, { ...NO_FILTER, q: 'W-2' })).toBe(true)
    expect(matchesLive(e, { ...NO_FILTER, q: 'nothing' })).toBe(false)
  })
})

describe('buffer helpers', () => {
  it('keeps the newest entries', () => {
    expect(appendCapped([1, 2], [3, 4], 3)).toEqual([2, 3, 4])
    const prev = [1]
    expect(appendCapped(prev, [])).toBe(prev)
  })
  it('lists what was seen, sorted', () => {
    expect(seen([ev(), ev({ type: 'request.created', capabilities: null, data: { status: 'Pending' } })])).toEqual({
      types: ['job.transition', 'request.created'], capabilities: ['research'], states: ['Pending', 'Succeeded'],
    })
  })
  it('colours the connection and tells the time', () => {
    expect(streamTone('live')).toBe('success')
    expect(streamTone('error 403')).toBe('danger')
    expect(eventTime(ev())).not.toBe('–')
    expect(eventTime(ev({ data: {} }))).not.toBe('–')
    expect(eventTime(ev({ event_id: 'x', data: {} }))).toBe('–')
  })
})
