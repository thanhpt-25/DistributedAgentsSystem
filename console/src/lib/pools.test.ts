import { describe, expect, it } from 'vitest'
import { pool } from '../test/pools'
import { desiredSize, isChanged, leaving, phaseOf, readForm, toForm } from './pools'

const KEDA = pool({ mode: 'keda', default: { min_replicas: 1, max_replicas: 8 }, desired: { min_replicas: 2, max_replicas: null } })

describe('pools', () => {
  it('shows the size asked for, or the one of the Helm values', () => {
    expect(desiredSize(pool())).toBe('2')
    expect(isChanged(pool())).toBe(false)
    expect(desiredSize(pool({ desired: { replicas: 5 } }))).toBe('5')
    expect(isChanged(pool({ desired: { replicas: 5 } }))).toBe(true)
    expect(desiredSize(KEDA)).toBe('2 to 8')
  })

  it('says what each phase means', () => {
    const at = (phase: 'stable' | 'growing' | 'draining' | 'restarting' | 'failed', over = {}) => phaseOf(pool({}, { phase, ...over })).label
    expect(at('stable')).toBe('stable')
    expect(at('growing', { ready: 1, replicas: 4 })).toBe('starting, 1 of 4 ready')
    expect(at('draining')).toBe('draining 0, 0 Jobs left')
    expect(at('restarting', { restart: { requested_at: null, done: 1, total: 3, current: 'w' } })).toBe('restarting, 1 of 3 done')
    expect(at('failed')).toBe('restart stopped')
    expect(phaseOf({ ...pool(), observed: null }).label).toBe('waiting for the controller')
  })

  it('sends only what changed, and null to return to the Helm values', () => {
    const p = pool({ desired: { replicas: 5, concurrency_limit: 3 } })
    expect(readForm(p, toForm(p), 20)).toEqual({ settings: {} })
    expect(readForm(p, { ...toForm(p), replicas: '', concurrency_limit: '4' }, 20)).toEqual({ settings: { replicas: null, concurrency_limit: 4 } })
    expect(readForm(KEDA, { ...toForm(KEDA), max_replicas: '6' }, 20)).toEqual({ settings: { max_replicas: 6 } })
  })

  it.each(['0', '21', '-1', '1.5', 'x'])('refuses %s workers', (replicas) => {
    expect(readForm(pool(), { ...toForm(pool()), replicas }, 20)).toHaveProperty('error')
  })

  it('refuses a minimum above the maximum, the Helm one included', () => {
    expect(readForm(KEDA, { ...toForm(KEDA), min_replicas: '9' }, 20)).toEqual({ error: 'The minimum is above the maximum.' })
  })

  it('counts who would leave', () => {
    expect(leaving(pool(), { ...toForm(pool()), replicas: '1' })).toBe(1)
    expect(leaving(pool(), { ...toForm(pool()), replicas: '3' })).toBe(0)
    expect(leaving(KEDA, toForm(KEDA))).toBe(0)
  })
})
