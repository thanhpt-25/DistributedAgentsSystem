import { screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { describe, expect, it } from 'vitest'
import { OPERATOR, json, renderPage, stubGateway } from '../test/gateway'
import Capabilities from './Capabilities'

const catalog = {
  capabilities: [
    { capability: 'code', description: null, workers: { Available: 0, Draining: 1, Unavailable: 1 }, in_flight: 0, concurrency: 0, queue_depth: 4 },
    { capability: 'research', description: 'Find sources', workers: { Available: 2, Draining: 0, Unavailable: 0 }, in_flight: 7, concurrency: 8, queue_depth: null },
  ],
}

const metric = (name: string, value: number) => ({ name, series: [{ labels: { capability: 'research' }, value }] })

describe('Capabilities', () => {
  it('lists each capability with workers, load, queue and Prometheus rates', async () => {
    stubGateway({
      ...OPERATOR,
      'GET /v1/admin/capabilities': catalog,
      'GET /v1/admin/metrics': (c: { query: URLSearchParams }) => {
        const name = c.query.get('name') ?? ''
        return metric(name, { capability_jobs_per_minute: 12, capability_p95_seconds: 3.25, capability_error_ratio: 0.05 }[name] ?? 0)
      },
    })
    renderPage(<Capabilities />, { path: '/capabilities' })
    const row = within((await screen.findByText('Find sources')).closest('tr') as HTMLElement)
    expect(row.getByText('7/8')).toBeInTheDocument()
    expect(await row.findByText('12.0')).toBeInTheDocument()
    expect(row.getByText('3.3 s')).toBeInTheDocument()
    expect(row.getByText('5.0%')).toBeInTheDocument()
    expect(screen.getByText(/No available worker for code/)).toBeInTheDocument()
    expect(screen.getByText('no card')).toBeInTheDocument()
    expect(screen.getByText('no worker')).toBeInTheDocument()
  })

  it('explains the missing rates when the Gateway has no Prometheus', async () => {
    stubGateway({ ...OPERATOR, 'GET /v1/admin/capabilities': catalog, 'GET /v1/admin/metrics': () => json({ error: 'metrics_unavailable' }, 503) })
    renderPage(<Capabilities />, { path: '/capabilities' })
    expect(await screen.findByText(/Rates and latencies need Prometheus/)).toBeInTheDocument()
  })

  it('pauses a capability with a note, after naming the Jobs in flight', async () => {
    const calls = stubGateway({ ...OPERATOR, 'GET /v1/admin/capabilities': catalog, 'POST /v1/admin/capabilities/research/pause': { capability: 'research', paused: null } })
    renderPage(<Capabilities />, { path: '/capabilities' })
    await userEvent.click(await screen.findByRole('button', { name: 'Pause research' }))
    const dialog = await screen.findByRole('dialog')
    expect(dialog).toHaveTextContent('hold 7 Jobs now')
    await userEvent.type(within(dialog).getByLabelText('Note (optional)'), 'bad output')
    await userEvent.click(within(dialog).getByRole('button', { name: 'Pause' }))
    expect(await screen.findByText('research paused')).toBeInTheDocument()
    expect(calls.find((c) => c.method === 'POST')?.body).toEqual({ note: 'bad output' })
  })

  it('shows who paused a capability and why, and resumes it', async () => {
    const paused = { at: '2026-12-10T10:00:00.000Z', fingerprint: 'fp-ops', note: 'bad output' }
    const calls = stubGateway({
      ...OPERATOR,
      'GET /v1/admin/capabilities': { capabilities: [{ ...catalog.capabilities[1], paused }] },
      'POST /v1/admin/capabilities/research/resume': { capability: 'research', paused: null },
    })
    renderPage(<Capabilities />, { path: '/capabilities' })
    expect(await screen.findByText('fp-ops')).toBeInTheDocument()
    expect(screen.getByText(/bad output/)).toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: 'Resume research' }))
    await userEvent.click(within(await screen.findByRole('dialog')).getByRole('button', { name: 'Resume' }))
    expect(await screen.findByText('research resumed')).toBeInTheDocument()
    expect(calls.some((c) => c.path === '/v1/admin/capabilities/research/resume')).toBe(true)
  })
})
