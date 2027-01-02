import { describe, expect, it } from 'vitest'
import type { ReviewView } from '../api/types'
import { callTime, handoffLabel, logCommands, reviewBadge } from './debug'

const review = (attempt: number, verdict: ReviewView['verdict'], effect: ReviewView['effect']): ReviewView => ({
  attempt, verdict, effect, feedback: '', at: null,
})

describe('review badge', () => {
  it('is absent for a Job never reviewed', () => {
    expect(reviewBadge({ reviews: [] })).toBeNull()
    expect(reviewBadge({})).toBeNull()
    expect(reviewBadge(null)).toBeNull()
  })

  it('names the last verdict with an icon and counts the reworks', () => {
    const badge = reviewBadge({ reviews: [review(2, 'pass', 'succeeded'), review(1, 'rework', 'rework')] })
    expect(badge).toEqual({ verdict: 'pass', reworks: 1, text: '✓ pass · 1 rework', tone: 'success' })
    expect(reviewBadge({ reviews: [review(1, 'fail', 'failed')] })?.text).toBe('✗ fail')
    expect(reviewBadge({ reviews: [review(1, 'error', 'succeeded')] })?.tone).toBe('secondary')
  })
})

describe('handoff label', () => {
  const to = {
    handoff: {
      request_reads: 0,
      deps: [
        { job_id: 'a', bytes: 500, shown: 'full' as const, shown_bytes: 500, reads: 0 },
        { job_id: 'b', bytes: 20_000, shown: 'summary' as const, shown_bytes: 480, reads: 2 },
        { job_id: 'c', bytes: 3_000, shown: 'head' as const, shown_bytes: 1_024, reads: 1 },
      ],
    },
  }

  it('says how the result was handed, the bytes cut and the pages read', () => {
    expect(handoffLabel('a', to)).toBe('full')
    expect(handoffLabel('b', to)).toBe('summary ✂ 19 KB · 2 reads')
    expect(handoffLabel('c', to)).toBe('head ✂ 1.9 KB · 1 read')
  })

  it('is absent without a report', () => {
    expect(handoffLabel('x', to)).toBeNull()
    expect(handoffLabel('a', { handoff: null })).toBeNull()
    expect(handoffLabel('a', undefined)).toBeNull()
  })
})

describe('log commands', () => {
  it('filter by the request id on Compose and Kubernetes', () => {
    const [compose, k8s] = logCommands('0123abcd')
    expect(compose.command).toContain('docker compose')
    expect(compose.command).toMatch(/grep -F 0123abcd$/)
    expect(k8s.command).toContain('kubectl logs -l app.kubernetes.io/name=das')
    expect(k8s.command).toMatch(/grep -F 0123abcd$/)
  })

  it('quote an id that is not plain', () => {
    expect(logCommands("a b'c")[0].command).toMatch(/grep -F 'a b'\\''c'$/)
  })
})

it('shows a call time', () => {
  expect([callTime(null), callTime(900), callTime(2_140)]).toEqual(['–', '900 ms', '2.1 s'])
})
