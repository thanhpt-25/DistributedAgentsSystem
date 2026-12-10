import { describe, expect, it } from 'vitest'
import { isStale, loadPct } from './agents'
import { byCapability, fixed, millis, percent } from './fleet'

describe('fleet helpers', () => {
  it('keys a metric by capability', () => {
    const m = byCapability({ name: 'x', series: [{ labels: { capability: 'a' }, value: 2 }, { labels: {}, value: null }] })
    expect(m.get('a')).toBe(2)
    expect(m.get('')).toBeNull()
    expect(byCapability(undefined).size).toBe(0)
  })
  it('formats numbers, ratios and durations', () => {
    expect(fixed(1.234, 1, ' s')).toBe('1.2 s')
    expect(fixed(null, 1)).toBe('–')
    expect(percent(0.125)).toBe('12.5%')
    expect(percent(undefined)).toBe('–')
    expect(millis(850)).toBe('850 ms')
    expect(millis(12_400)).toBe('12.4 s')
    expect(millis(null)).toBe('–')
  })
  it('marks a late heartbeat and computes load', () => {
    const now = Date.parse('2026-12-10T10:00:20Z')
    expect(isStale({ status: 'Available', last_heartbeat: '2026-12-10T10:00:10Z' }, now)).toBe(false)
    expect(isStale({ status: 'Available', last_heartbeat: '2026-12-10T10:00:00Z' }, now)).toBe(true)
    expect(isStale({ status: 'Unavailable', last_heartbeat: '2026-12-10T10:00:19Z' }, now)).toBe(true)
    expect(loadPct({ in_flight: 3, concurrency_limit: 4 })).toBe(75)
    expect(loadPct({ in_flight: 9, concurrency_limit: 4 })).toBe(100)
    expect(loadPct({ in_flight: 1, concurrency_limit: null })).toBeNull()
  })
})
