import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { Route, Routes } from 'react-router-dom'
import { describe, expect, it } from 'vitest'
import { OPERATOR, READ_ONLY, agent, json, renderPage, stubGateway } from '../test/gateway'
import AgentDetail from './AgentDetail'

const detail = {
  ...agent({ agent_id: 'w-2', host: 'node-3', capabilities: ['research', 'writing'], in_flight: 3, concurrency_limit: 4 }),
  capability_descriptions: { writing: 'Write and edit long text' },
}

const jobs = {
  agent_id: 'w-2',
  indexed: 2,
  stats: { '1h': { jobs: 2, failed: 1, error_rate: 0.5, p95_ms: 12_400 }, '24h': { jobs: 2, failed: 1, error_rate: 0.5, p95_ms: 12_400 } },
  jobs: [
    { request_id: 'req-7f3c', tenant: 'default', job_id: 'J3', attempt: 2, status: 'Failed', duration_ms: 850, total_tokens: 3100, capabilities: ['writing'], error: 'boom', at: '2026-12-10T10:00:00.000Z' },
    { request_id: 'req-9a1d', tenant: 'default', job_id: 'J1', attempt: 1, status: 'Succeeded', duration_ms: 12_400, total_tokens: null, capabilities: null, error: null, at: null },
  ],
}

const renderDetail = () =>
  renderPage(<Routes><Route path="/agents/:id" element={<AgentDetail />} /></Routes>, { path: '/agents/w-2' })

describe('AgentDetail', () => {
  it('shows identity, load, capability cards and, for an Operator, recent Jobs with statistics', async () => {
    const calls = stubGateway({ ...OPERATOR, 'GET /v1/agents/w-2': detail, 'GET /v1/admin/agents/w-2/jobs': jobs })
    renderDetail()
    expect(await screen.findByText('node-3')).toBeInTheDocument()
    expect(screen.getByText('3/4')).toBeInTheDocument()
    expect(screen.getByText('Write and edit long text')).toBeInTheDocument()
    expect(screen.getByText('no card')).toBeInTheDocument()
    const row = within((await screen.findByText('J3 #2')).closest('tr') as HTMLElement)
    expect(row.getByText('850 ms')).toBeInTheDocument()
    expect(row.getByText('3,100')).toBeInTheDocument()
    expect(screen.getAllByText('50.0%')).toHaveLength(2)
    expect(calls.some((c) => c.path === '/v1/admin/agents/w-2/jobs')).toBe(true)
  })

  it('lets an Operator drain from the page', async () => {
    stubGateway({ ...OPERATOR, 'GET /v1/agents/w-2': detail, 'GET /v1/admin/agents/w-2/jobs': jobs })
    renderDetail()
    const button = await screen.findByRole('button', { name: 'Drain' })
    await userEvent.click(button)
    expect(await screen.findByRole('dialog')).toHaveTextContent('It holds 3 Jobs now')
  })

  it('tells a key that is not an Operator that the history is for Operators', async () => {
    const calls = stubGateway({ ...READ_ONLY, 'GET /v1/agents/w-2': detail })
    renderDetail()
    await screen.findByText('node-3')
    await waitFor(() => expect(calls.some((c) => c.path === '/v1/admin/dlq')).toBe(true))
    expect(screen.getByText(/shown to Operator keys/)).toBeInTheDocument()
    expect(calls.some((c) => c.path.endsWith('/jobs'))).toBe(false)
  })

  it('reports an unknown agent', async () => {
    stubGateway({ ...OPERATOR, 'GET /v1/agents/w-2': () => json({ error: 'not_found' }, 404) })
    renderDetail()
    expect(await screen.findByText(/not_found/)).toBeInTheDocument()
  })
})
