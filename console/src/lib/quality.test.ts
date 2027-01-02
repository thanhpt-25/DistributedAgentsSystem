import { describe, expect, it } from 'vitest'
import { FULL_A, FULL_B, RUN_A, RUN_B, range } from '../test/quality'
import { dailyChart, deltaText, kindScores, ms, pairTasks, score, taskSets, trend } from './quality'

describe('quality helpers', () => {
  it('pairs tasks by id and keeps one-sided tasks', () => {
    const pairs = pairTasks(FULL_A, FULL_B)
    expect(pairs.map((p) => [p.id, p.a?.score ?? null, p.b?.score ?? null, p.delta])).toEqual([
      ['t-cap', 0.5, 1, 0.5], ['t-new', null, 0.5, null], ['t-old', 1, null, null],
    ])
  })

  it('lists the mean score by kind of both runs', () => {
    expect(kindScores(RUN_A, { ...RUN_B, mean_score_by_kind: { analysis: 0.75, time: 0.2 } })).toEqual([
      { kind: 'analysis', a: 0.5, b: 0.75 }, { kind: 'simple', a: 1, b: null }, { kind: 'time', a: null, b: 0.2 },
    ])
    expect(kindScores({ ...RUN_A, mean_score_by_kind: null }, { ...RUN_B, mean_score_by_kind: null })).toEqual([])
  })

  it('writes differences with a word, not only a sign', () => {
    expect(deltaText(0.25)).toBe('+0.250 (higher)')
    expect(deltaText(-0.1)).toBe('−0.100 (lower)')
    expect(deltaText(0.0001)).toBe('0 (same)')
    expect(deltaText(null)).toBe('–')
    expect([score(null), score(0.5), ms(null), ms(1500)]).toEqual(['–', '0.500', '–', '1.5 s'])
  })

  it('draws the trend of one task set, one line per mode, oldest first', () => {
    const chart = trend([RUN_B, RUN_A, { ...RUN_A, id: 'x', labels: { task_set: 'other', mode: 'das' } }], 'eval-hard')
    expect(chart.labels).toEqual(['2026-12-20 single-hard.json', '2026-12-21 das-hard.json'])
    expect(chart.series).toEqual([{ label: 'das', values: [null, 0.75] }, { label: 'single', values: [0.5, null] }])
    expect(taskSets([RUN_B, RUN_A, { ...RUN_A, labels: { task_set: 'a-set', mode: 'das' } }])).toEqual(['a-set', 'eval-hard'])
  })

  it('shapes a daily metric into days and named series', () => {
    const chart = dailyChart(range('llm_retries', [{ model: 'm-2' }, { model: 'm-1' }]), (l) => l.model)
    expect(chart.labels).toEqual(['2026-12-30', '2026-12-31'])
    expect(chart.series).toEqual([{ label: 'm-1', values: [2, null] }, { label: 'm-2', values: [1, null] }])
    expect(dailyChart(undefined, () => '')).toEqual({ labels: [], series: [] })
  })
})
