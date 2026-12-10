import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { describe, expect, it } from 'vitest'
import { json, LocationProbe, OPERATOR, TENANT_ADMIN, renderPage, stubGateway } from '../test/gateway'
import Audit from './Audit'

const row = (id: string, over: Record<string, unknown> = {}) => ({
  id, at: '2026-12-10T12:00:00Z', action: 'POST /v1/admin/dlq/{dead_letter_id}/replay', target: 'dl-1', http_status: 202,
  error_code: null, key_fingerprint: 'fp-admin', tenant: 'acme', operator: false, ...over,
})

const renderAudit = (path = '/audit') => renderPage(<><Audit /><LocationProbe /></>, { path })

describe('Audit log', () => {
  it('lists entries with the tenant for an Operator watching all tenants, and loads more', async () => {
    const calls = stubGateway({
      ...OPERATOR,
      'GET /v1/admin/audit': (c: { query: URLSearchParams }) => c.query.get('cursor')
        ? json({ items: [row('1-0', { action: 'GET /v1/admin/dlq', http_status: 403, error_code: 'forbidden', key_fingerprint: null, operator: null, tenant: null })], next_cursor: null })
        : json({ items: [row('2-0', { operator: true, key_fingerprint: 'fp-root', tenant: 'beta' })], next_cursor: '2-0' }),
    })
    renderAudit()
    expect(await screen.findByText('fp-root (operator)')).toBeInTheDocument()
    expect(screen.getByRole('columnheader', { name: 'Tenant' })).toBeInTheDocument()
    expect(screen.getByText('beta')).toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: /more/i }))
    const refused = (await screen.findByText('unknown key')).closest('tr') as HTMLElement
    expect(within(refused).getByText('403')).toBeInTheDocument()
    expect(within(refused).getByText('forbidden')).toBeInTheDocument()
    expect(calls.filter((c) => c.path === '/v1/admin/audit').map((c) => c.query.get('cursor'))).toEqual([null, '2-0'])
  })

  it('sends the filters from the URL and keeps edits in the URL', async () => {
    const calls = stubGateway({ ...OPERATOR, 'GET /v1/admin/audit': { items: [], next_cursor: null } })
    renderAudit('/audit?status=4xx&target=dl-9')
    expect(await screen.findByText('No admin call matches these filters.')).toBeInTheDocument()
    const first = calls.find((c) => c.path === '/v1/admin/audit')
    expect(first?.query.get('status')).toBe('4xx')
    expect(first?.query.get('target')).toBe('dl-9')
    expect(first?.query.get('limit')).toBe('50')
    await userEvent.selectOptions(screen.getByLabelText('Status'), '5xx')
    await waitFor(() => expect(screen.getByTestId('location')).toHaveTextContent('/audit?status=5xx&target=dl-9'))
  })

  it('hides the tenant column for a tenant admin', async () => {
    stubGateway({ ...TENANT_ADMIN, 'GET /v1/admin/audit': { items: [row('1-0')], next_cursor: null } })
    renderAudit()
    expect(await screen.findByText('fp-admin')).toBeInTheDocument()
    expect(screen.queryByRole('columnheader', { name: 'Tenant' })).not.toBeInTheDocument()
    expect(screen.getByText(/your tenant/)).toBeInTheDocument()
  })

  it('reports an error from the Gateway', async () => {
    stubGateway({ ...OPERATOR, 'GET /v1/admin/audit': () => json({ error: 'service_unavailable' }, 503) })
    renderAudit()
    expect(await screen.findByRole('alert')).toBeInTheDocument()
  })
})
