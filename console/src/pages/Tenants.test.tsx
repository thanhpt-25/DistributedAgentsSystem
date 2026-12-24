import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { describe, expect, it } from 'vitest'
import { json, OPERATOR, renderPage, stubGateway, TENANT_ADMIN } from '../test/gateway'
import Tenants from './Tenants'

const key = (fingerprint: string, over: Record<string, unknown> = {}) => ({
  fingerprint, tenant: 'acme', scopes: ['submit', 'read'], operator: false, source: 'store', state: 'active',
  created_at: '2026-12-10T10:00:00Z', created_by: 'fp-root', expires_at: null, revoked_at: null, revoked_by: null, ...over,
})

const tenants = {
  'GET /v1/admin/tenants': { items: [{ id: 'default', source: 'default' }, { id: 'acme', source: 'store' }, { id: 'beta', source: 'config' }] },
  'GET /v1/admin/tenants/default/settings': { tenant: 'default', source: 'default', version: null, document: {} },
  'GET /v1/admin/tenants/acme/settings': { tenant: 'acme', source: 'store', version: 2, document: { max_active_requests: 5 } },
  'GET /v1/admin/keys': { tenant: null, items: [key('fp-store'), key('fp-config', { source: 'config' }), key('fp-old', { state: 'revoked' })] },
}

describe('Tenants & keys', () => {
  it('lists tenants and keys, with actions only on active keys the store holds', async () => {
    stubGateway({ ...OPERATOR, ...tenants })
    renderPage(<Tenants />, { path: '/tenants' })
    expect(await screen.findByText('fp-store')).toBeInTheDocument()
    const store = screen.getByText('fp-store').closest('tr') as HTMLElement
    expect(within(store).getByRole('button', { name: 'Revoke' })).toBeInTheDocument()
    expect(within(screen.getByText('fp-config').closest('tr') as HTMLElement).queryByRole('button')).not.toBeInTheDocument()
    expect(within(screen.getByText('fp-old').closest('tr') as HTMLElement).queryByRole('button')).not.toBeInTheDocument()
    expect(screen.getAllByRole('row').some((r) => within(r).queryByText('beta'))).toBe(true)
  })

  it('lets an Operator create a tenant and save the settings of a store tenant with If-Match', async () => {
    const calls = stubGateway({
      ...OPERATOR, ...tenants,
      'POST /v1/admin/tenants': () => json({ id: 'gamma', version: 1 }, 201),
      'PUT /v1/admin/tenants/acme/settings': { tenant: 'acme', version: 3 },
    })
    renderPage(<Tenants />, { path: '/tenants' })
    await userEvent.type(await screen.findByLabelText('New tenant id'), 'gamma')
    await userEvent.click(screen.getByRole('button', { name: 'Create tenant' }))
    await waitFor(() => expect(calls.find((c) => c.method === 'POST')?.body).toEqual({ id: 'gamma' }))
    const acme = (await screen.findAllByText('acme')).map((e) => e.closest('tr')).find((r) => r && within(r).queryByText('console'))
    await userEvent.click(within(acme as HTMLElement).getByRole('button', { name: 'Settings' }))
    const editor = await screen.findByLabelText('Settings of acme')
    await userEvent.clear(editor)
    await userEvent.type(editor, '{{"max_active_requests": 9}')
    await userEvent.click(screen.getByRole('button', { name: 'Save settings' }))
    await waitFor(() => expect(calls.some((c) => c.method === 'PUT')).toBe(true))
    const put = calls.find((c) => c.method === 'PUT')
    expect(put?.headers.get('If-Match')).toBe('"2"')
    expect(put?.body).toEqual({ document: { max_active_requests: 9 } })
  })

  it('shows a new key once and forgets it when the modal closes', async () => {
    const calls = stubGateway({
      ...OPERATOR, ...tenants,
      'POST /v1/admin/keys': () => json({ ...key('fp-new', { tenant: 'default' }), key: 'das_secret_value' }, 201),
    })
    renderPage(<Tenants />, { path: '/tenants' })
    await screen.findByText('fp-store')
    await userEvent.type(screen.getByLabelText('Expires in days (empty: never)'), '30')
    await userEvent.click(screen.getByRole('button', { name: 'Issue key' }))
    const dialog = await screen.findByRole('dialog')
    expect(within(dialog).getByLabelText('New key')).toHaveValue('das_secret_value')
    expect(calls.find((c) => c.method === 'POST')?.body).toEqual({ tenant: 'default', scopes: ['submit', 'read'], expires_in_days: 30 })
    await userEvent.click(within(dialog).getByRole('button', { name: 'I have stored it' }))
    await waitFor(() => expect(screen.queryByDisplayValue('das_secret_value')).not.toBeInTheDocument())
  })

  it('revokes and rotates a key after confirming', async () => {
    const calls = stubGateway({
      ...OPERATOR, ...tenants,
      'POST /v1/admin/keys/fp-store/revoke': key('fp-store', { state: 'revoked' }),
      'POST /v1/admin/keys/fp-store/rotate': () => json({ ...key('fp-next'), key: 'das_rotated' }, 201),
    })
    renderPage(<Tenants />, { path: '/tenants' })
    const row = (await screen.findByText('fp-store')).closest('tr') as HTMLElement
    await userEvent.click(within(row).getByRole('button', { name: 'Rotate' }))
    await userEvent.click(within(await screen.findByRole('dialog')).getByRole('button', { name: 'Rotate' }))
    expect(await screen.findByDisplayValue('das_rotated')).toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: 'I have stored it' }))
    await userEvent.click(within(row).getByRole('button', { name: 'Revoke' }))
    await userEvent.click(within(await screen.findByRole('dialog')).getByRole('button', { name: 'Revoke' }))
    await waitFor(() => expect(calls.some((c) => c.path === '/v1/admin/keys/fp-store/revoke')).toBe(true))
  })

  it('gives a tenant admin no tenant form or settings editor, and explains a refused Scope', async () => {
    stubGateway({
      ...TENANT_ADMIN,
      'GET /v1/admin/tenants': { items: [{ id: 'acme', source: 'store' }] },
      'GET /v1/admin/tenants/acme/settings': tenants['GET /v1/admin/tenants/acme/settings'],
      'GET /v1/admin/keys': { tenant: 'acme', items: [key('fp-store')] },
      'POST /v1/admin/keys': () => json({ error: 'forbidden', parameter: 'scopes' }, 403),
    })
    renderPage(<Tenants />, { path: '/tenants' })
    expect(await screen.findByLabelText('Settings of acme')).toHaveAttribute('readonly')
    expect(screen.queryByLabelText('New tenant id')).not.toBeInTheDocument()
    expect(screen.queryByLabelText('Tenant')).not.toBeInTheDocument()
    await userEvent.click(screen.getByLabelText('admin'))
    await userEvent.click(screen.getByRole('button', { name: 'Issue key' }))
    expect(await screen.findByText('A key may grant only Scopes it holds itself.')).toBeInTheDocument()
  })
})
