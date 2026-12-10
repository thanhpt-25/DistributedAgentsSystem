import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { describe, expect, it } from 'vitest'
import { OPERATOR, TENANT_ADMIN, renderPage, sse, stubGateway } from '../test/gateway'
import LiveFeed from './LiveFeed'

const frame = (id: string, type: string, data: Record<string, unknown>, extra: Record<string, unknown> = {}) => ({
  event: type, id, data: { event_id: id, request_id: `req-${id}`, tenant: 'acme', type, capabilities: null, data, ...extra },
})

const FRAMES = [
  frame('1-0', 'request.created', { status: 'Pending' }),
  frame('2-0', 'job.transition', { job_id: 'j1', from: 'Ready', to: 'Dispatched', attempt: 1, worker_id: null }, { capabilities: ['research'] }),
  frame('3-0', 'request.failed', { status: 'Failed', error: 'budget_exceeded' }, { tenant: 'beta' }),
]

const renderFeed = (path = '/live') => renderPage(<LiveFeed />, { path })

describe('LiveFeed', () => {
  it('shows every event newest first, with the tenant for an Operator watching all tenants', async () => {
    const calls = stubGateway({ ...OPERATOR, 'GET /v1/admin/events': () => sse(FRAMES) })
    renderFeed()
    expect(await screen.findByText('Failed · budget_exceeded')).toBeInTheDocument()
    const rows = screen.getAllByRole('row').slice(1)
    expect(within(rows[0]).getByText('beta')).toBeInTheDocument()
    expect(within(rows[2]).getByText('Pending', { selector: 'span.mono' })).toBeInTheDocument()
    const call = calls.find((c) => c.path === '/v1/admin/events')
    expect(call?.query.get('backlog')).toBe('200')
    expect(call?.query.has('tenant')).toBe(false)
    expect(call?.headers.get('X-API-Key')).toBe('test-key')
  })

  it('filters what is buffered, from the URL', async () => {
    stubGateway({ ...OPERATOR, 'GET /v1/admin/events': () => sse(FRAMES) })
    renderFeed('/live?type=job')
    expect(await screen.findByText(/j1 Ready → Dispatched/)).toBeInTheDocument()
    expect(screen.queryByText('Failed · budget_exceeded')).not.toBeInTheDocument()
    await userEvent.selectOptions(screen.getByLabelText('Event'), '')
    expect(await screen.findByText('Failed · budget_exceeded')).toBeInTheDocument()
    await userEvent.type(screen.getByLabelText('Search'), 'beta')
    await waitFor(() => expect(screen.queryByText(/Ready → Dispatched/)).not.toBeInTheDocument())
  })

  it('hides the tenant column for a tenant admin and can pause', async () => {
    stubGateway({ ...TENANT_ADMIN, 'GET /v1/admin/events': () => sse(FRAMES.slice(0, 1)) })
    renderFeed()
    expect(await screen.findByText('Pending', { selector: 'span.mono' })).toBeInTheDocument()
    expect(screen.queryByRole('columnheader', { name: 'Tenant' })).not.toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: 'Pause' }))
    expect(screen.getByRole('button', { name: /Resume/ })).toBeInTheDocument()
  })

  it('reports a refused stream', async () => {
    stubGateway({ ...TENANT_ADMIN, 'GET /v1/admin/events': () => new Response('{}', { status: 403 }) })
    renderFeed()
    expect(await screen.findByText('error 403')).toBeInTheDocument()
  })
})
