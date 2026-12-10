import { screen, within } from '@testing-library/react'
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
})
