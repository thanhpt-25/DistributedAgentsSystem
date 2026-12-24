import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { describe, expect, it } from 'vitest'
import { SCHEMA, report } from '../test/config-fixtures'
import { json, OPERATOR, renderPage, stubGateway } from '../test/gateway'
import Config from './Config'

const history = {
  scope: 'global', active: 3,
  items: [
    { version: 3, parent: 2, at: '2026-12-11T10:00:00Z', action: 'put', fingerprint: 'fp-root', note: 'more workers', from_version: null },
    { version: 2, parent: 1, at: '2026-12-10T10:00:00Z', action: 'put', fingerprint: 'fp-root', note: null, from_version: null },
  ],
}

const routes = (over: Record<string, unknown> = {}) => ({
  ...OPERATOR,
  'GET /v1/admin/config/schema': SCHEMA,
  'GET /v1/admin/config/agents': { items: [report(), report({ agent_id: 'g1', role: 'gateway', config_versions: { global: 3 }, fields: [] })] },
  'GET /v1/admin/config/global/history': history,
  'GET /v1/admin/config/global': { scope: 'global', version: 3, active: 3, document: { limits: { max_concurrency: 6 } } },
  ...over,
})

describe('Configuration', () => {
  it('shows each field with its mode, the inherited value, and the agents on an older version', async () => {
    stubGateway(routes())
    renderPage(<Config />, { path: '/config' })
    const concurrency = await screen.findByLabelText('limits.max_concurrency')
    expect(concurrency).toHaveValue('6')
    const row = concurrency.closest('tr') as HTMLElement
    expect(within(row).getByText('hot')).toBeInTheDocument()
    expect(within(row).getByText(/\(file\)/)).toBeInTheDocument()
    const kind = screen.getByLabelText('transport.kind').closest('tr') as HTMLElement
    expect(within(kind).getByText('restart')).toBeInTheDocument()
    const w1 = (await screen.findByText('w1')).closest('tr') as HTMLElement
    expect(within(w1).getByText('older version')).toBeInTheDocument()
    expect(within(screen.getByText('g1').closest('tr') as HTMLElement).getByText('up to date')).toBeInTheDocument()
  })

  it('makes a field an agent environment sets read-only', async () => {
    stubGateway(routes())
    renderPage(<Config />, { path: '/config' })
    expect(await screen.findByLabelText('llm.temperature')).toBeDisabled()
    expect(screen.getByText(/set by the environment of w1/)).toBeInTheDocument()
  })

  it('shows the diff before saving and sends it with If-Match', async () => {
    const calls = stubGateway(routes({ 'PUT /v1/admin/config/global': { scope: 'global', version: 4 } }))
    renderPage(<Config />, { path: '/config' })
    const field = await screen.findByLabelText('limits.max_concurrency')
    await userEvent.clear(field)
    await userEvent.type(field, '8')
    await userEvent.selectOptions(screen.getByLabelText('transport.kind'), 'http')
    await userEvent.click(screen.getByRole('button', { name: 'Review 2 changes' }))
    const dialog = await screen.findByRole('dialog')
    expect(within(dialog).getByText('6')).toBeInTheDocument()
    expect(within(dialog).getByText('8')).toBeInTheDocument()
    expect(within(dialog).getByText(/Applied only when the agents restart: transport.kind/)).toBeInTheDocument()
    await userEvent.type(within(dialog).getByLabelText('Note (optional)'), 'bigger pool')
    await userEvent.click(within(dialog).getByRole('button', { name: 'Save as a new version' }))
    await waitFor(() => expect(calls.some((c) => c.method === 'PUT')).toBe(true))
    const put = calls.find((c) => c.method === 'PUT')
    expect(put?.headers.get('If-Match')).toBe('"3"')
    expect(put?.body).toEqual({ document: { limits: { max_concurrency: 8 }, transport: { kind: 'http' } }, note: 'bigger pool' })
  })

  it('refuses to review an invalid value', async () => {
    stubGateway(routes())
    renderPage(<Config />, { path: '/config' })
    const field = await screen.findByLabelText('limits.max_concurrency')
    await userEvent.clear(field)
    await userEvent.type(field, '0')
    expect(screen.getByText('at least 1')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /Review/ })).toBeDisabled()
  })

  it('explains a version conflict', async () => {
    stubGateway(routes({ 'PUT /v1/admin/config/global': () => json({ error: 'version_conflict', current: 4 }, 409) }))
    renderPage(<Config />, { path: '/config' })
    await userEvent.selectOptions(await screen.findByLabelText('limits.drain'), 'true')
    await userEvent.click(screen.getByRole('button', { name: 'Review 1 change' }))
    await userEvent.click(within(await screen.findByRole('dialog')).getByRole('button', { name: 'Save as a new version' }))
    expect(await screen.findByText(/Someone saved version 4 meanwhile/)).toBeInTheDocument()
  })

  it('rolls back to an older version after confirming', async () => {
    const calls = stubGateway(routes({ 'POST /v1/admin/config/global/rollback': { scope: 'global', version: 4 } }))
    renderPage(<Config />, { path: '/config' })
    await userEvent.click(await screen.findByRole('button', { name: 'Roll back to 2' }))
    await userEvent.click(within(await screen.findByRole('dialog')).getByRole('button', { name: 'Roll back' }))
    await waitFor(() => expect(calls.some((c) => c.path === '/v1/admin/config/global/rollback')).toBe(true))
    const post = calls.find((c) => c.path === '/v1/admin/config/global/rollback')
    expect(post?.headers.get('If-Match')).toBe('"3"')
    expect(post?.body).toEqual({ version: 2, note: 'rollback to version 2' })
  })
})
