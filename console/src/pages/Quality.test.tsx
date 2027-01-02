import { screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { describe, expect, it } from 'vitest'
import { OPERATOR, json, renderPage, stubGateway } from '../test/gateway'
import { FULL_A, FULL_B, RUN_A, RUN_B, range } from '../test/quality'
import Quality from './Quality'

const RUNS = {
  ...OPERATOR,
  'GET /v1/admin/eval-runs': { runs: [RUN_B, RUN_A] },
  [`GET /v1/admin/eval-runs/${RUN_A.id}`]: FULL_A,
  [`GET /v1/admin/eval-runs/${RUN_B.id}`]: FULL_B,
}

describe('Quality', () => {
  it('lists the eval runs and compares two of them task by task', async () => {
    stubGateway(RUNS)
    renderPage(<Quality />, { path: '/quality' })
    expect(await screen.findByText('das-hard.json')).toBeInTheDocument()
    expect(screen.getByText('Mean score of eval-hard, by run')).toBeInTheDocument()
    const compare = screen.getByRole('button', { name: 'Compare the two selected' })
    expect(compare).toBeDisabled()
    await userEvent.click(screen.getByLabelText('Select single-hard.json to compare'))
    await userEvent.click(screen.getByLabelText('Select das-hard.json to compare'))
    await userEvent.click(compare)
    expect(await screen.findByText('Comparing single-hard.json (single) with das-hard.json (das)')).toBeInTheDocument()
    expect(screen.getAllByText(/0\.500 → 0\.750 · \+0\.250 \(higher\)/)).toHaveLength(2) // the mean and the analysis kind
    const row = within(screen.getByRole('button', { name: 't-cap' }).closest('tr') as HTMLElement)
    expect(row.getByText('+0.500 (higher)')).toBeInTheDocument()
    expect(within(screen.getByRole('button', { name: 't-new' }).closest('tr') as HTMLElement).getByText('not run')).toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: 't-cap' }))
    // The Judge's reason is plain text: its markup is shown, never rendered.
    expect(screen.getByText('misses <b>one</b> source')).toBeInTheDocument()
    expect(document.querySelector('b')).toBeNull()
  })

  it('filters by mode', async () => {
    stubGateway(RUNS)
    renderPage(<Quality />, { path: '/quality?mode=das' })
    expect(await screen.findByText('das-hard.json')).toBeInTheDocument()
    expect(screen.queryByText('single-hard.json')).toBeNull()
  })

  it('deletes a run after confirming', async () => {
    const calls = stubGateway({ ...RUNS, [`DELETE /v1/admin/eval-runs/${RUN_A.id}`]: () => new Response(null, { status: 204 }) })
    renderPage(<Quality />, { path: '/quality' })
    await userEvent.click(await screen.findByRole('button', { name: 'Delete single-hard.json' }))
    await userEvent.click(within(await screen.findByRole('dialog')).getByRole('button', { name: 'Delete' }))
    expect(calls.some((c) => c.method === 'DELETE' && c.path === `/v1/admin/eval-runs/${RUN_A.id}`)).toBe(true)
  })

  it('charts the reviewer stats per day with a table of the same numbers', async () => {
    const calls = stubGateway({
      ...RUNS,
      'GET /v1/admin/metrics': (c: { query: URLSearchParams }) => {
        const name = c.query.get('name') ?? ''
        const labels = name.startsWith('llm_') ? [{ model: 'm-1' }] : name === 'review_verdicts' ? [{ capability: 'research', verdict: 'pass' }] : [{ capability: 'research' }]
        return range(name, labels)
      },
    })
    renderPage(<Quality />, { path: '/quality?tab=reviewer' })
    expect(await screen.findByText('Rework ratio by capability')).toBeInTheDocument()
    expect(await screen.findByText('Retries by model')).toBeInTheDocument()
    const section = screen.getByText('Rework ratio by capability').closest('.card') as HTMLElement
    expect(within(section).getByText('100.0%')).toBeInTheDocument() // the table writes a ratio as a percentage
    expect(within(section).getByText('2026-12-30')).toBeInTheDocument()
    expect(calls.filter((c) => c.path === '/v1/admin/metrics').every((c) => c.query.get('range') === '7d')).toBe(true)
    await userEvent.selectOptions(screen.getByLabelText('Range'), '30d')
    expect(calls.some((c) => c.query.get('range') === '30d')).toBe(true)
  })

  it('explains reviewer stats without Prometheus', async () => {
    stubGateway({ ...RUNS, 'GET /v1/admin/metrics': () => json({ error: 'metrics_unavailable' }, 503) })
    renderPage(<Quality />, { path: '/quality?tab=reviewer' })
    expect(await screen.findByText(/Reviewer stats need Prometheus/)).toBeInTheDocument()
  })
})
