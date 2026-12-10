// Pure helpers of the fleet pages (Capabilities, Agent detail).
import type { MetricSeries } from '../api/types'

/** `series` keyed by its `capability` label. */
export function byCapability(m: MetricSeries | undefined): Map<string, number | null> {
  return new Map((m?.series ?? []).map((s) => [s.labels.capability ?? '', s.value]))
}

/** A number with `digits` decimals and a unit, or '–' when unknown. */
export const fixed = (v: number | null | undefined, digits: number, unit = ''): string =>
  v === null || v === undefined ? '–' : `${v.toFixed(digits)}${unit}`

/** A ratio as a percentage, or '–'. */
export const percent = (v: number | null | undefined): string => (v === null || v === undefined ? '–' : `${(v * 100).toFixed(1)}%`)

/** Milliseconds as "850 ms" or "12.4 s", or '–'. */
export const millis = (v: number | null | undefined): string =>
  v === null || v === undefined ? '–' : v >= 1000 ? `${(v / 1000).toFixed(1)} s` : `${Math.round(v)} ms`
