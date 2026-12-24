import { screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { Route, Routes } from 'react-router-dom'
import { describe, expect, it } from 'vitest'
import { OPERATOR, READ_ONLY, agent, json, renderPage, stubGateway } from '../test/gateway'
import AgentDetail from './AgentDetail'

const NONE = { agent_id: 'w-2', concurrency_limit: 4, concurrency_override: null, restart: null }
const RESTART = { state: 'requested', requested_at: '2026-12-10T10:00:00.000Z', timeout_seconds: 60, fingerprint: 'fp' }

function open(controls: object = NONE, over: object = {}, routes: object = {}) {
  const detail = { ...agent({ agent_id: 'w-2', in_flight: 3, concurrency_limit: 4, ...over }), capability_descriptions: {} }
  const calls = stubGateway({
    ...OPERATOR, 'GET /v1/agents/w-2': detail, 'GET /v1/admin/agents/w-2/controls': controls,
    'PUT /v1/admin/agents/w-2/concurrency': NONE, 'POST /v1/admin/agents/w-2/restart': () => json({ agent_id: 'w-2', restart: RESTART }, 202), ...routes,
  })
  renderPage(<Routes><Route path="/agents/:id" element={<AgentDetail />} /></Routes>, { path: '/agents/w-2' })
  return calls
}

const click = async (name: string) => userEvent.click(await screen.findByRole('button', { name }))
const sent = (calls: ReturnType<typeof stubGateway>, method: string) => calls.filter((c) => c.method === method).map((c) => c.body)

describe('AgentControls', () => {
  it('sets a concurrency limit after a dialog that names the Jobs in flight', async () => {
    const calls = open()
    await click('Change concurrency')
    expect(await screen.findByRole('dialog')).toHaveTextContent('It holds 3 Jobs now')
    expect(screen.queryByRole('button', { name: 'Use the configured limit' })).not.toBeInTheDocument()
    const field = screen.getByLabelText('Jobs at once')
    for (const bad of ['101', '0']) {
      await userEvent.clear(field)
      await userEvent.type(field, bad)
      expect(screen.getByRole('button', { name: 'Apply' })).toBeDisabled()
    }
    await userEvent.clear(field)
    await userEvent.type(field, '8')
    await click('Apply')
    expect(await screen.findByText('Concurrency limit 8 requested')).toBeInTheDocument()
    expect(sent(calls, 'PUT')).toEqual([{ concurrency_limit: 8 }])
  })

  it('shows an override that is still applying, and removes it', async () => {
    const calls = open({ ...NONE, concurrency_override: 6 })
    expect(await screen.findByText('override 6, applying')).toBeInTheDocument()
    await click('Change concurrency')
    await click('Use the configured limit')
    expect(await screen.findByText('Returning to the configured limit')).toBeInTheDocument()
    expect(sent(calls, 'PUT')).toEqual([{ concurrency_limit: null }])
  })

  it('requests a soft restart with its timeout', async () => {
    const calls = open()
    await click('Restart')
    expect(await screen.findByRole('dialog')).toHaveTextContent('It holds 3 Jobs now')
    await userEvent.click(screen.getAllByRole('button', { name: 'Restart' }).at(-1) as HTMLElement)
    expect(await screen.findByText('Restart requested')).toBeInTheDocument()
    expect(sent(calls, 'POST')).toEqual([{ timeout_seconds: 300 }])
  })

  it('shows a restart in progress and does not offer another', async () => {
    open({ ...NONE, restart: { ...RESTART, state: 'draining' } })
    expect(await screen.findByText('draining before restart')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Restart' })).toBeDisabled()
  })

  it('offers a Manager a restart but no concurrency', async () => {
    open({ ...NONE, concurrency_limit: null }, { role: 'manager', capabilities: [] })
    await click('Restart')
    expect(await screen.findByRole('dialog')).toHaveTextContent('hands the ones it runs to another Manager')
    expect(screen.queryByRole('button', { name: 'Change concurrency' })).not.toBeInTheDocument()
  })

  it('reports a refusal', async () => {
    open(NONE, {}, { 'POST /v1/admin/agents/w-2/restart': () => json({ error: 'agent_state', status: 'Unavailable' }, 409) })
    await click('Restart')
    await screen.findByRole('dialog')
    await userEvent.click(screen.getAllByRole('button', { name: 'Restart' }).at(-1) as HTMLElement)
    expect(await screen.findByText(/agent_state/)).toBeInTheDocument()
  })

  it('is not shown to a key that is not an Operator', async () => {
    const calls = open(NONE, {}, READ_ONLY)
    expect(await screen.findByText(/shown to Operator keys/)).toBeInTheDocument()
    expect(screen.queryByText('Controls')).not.toBeInTheDocument()
    expect(calls.some((c) => c.path.endsWith('/controls'))).toBe(false)
  })
})
