import { screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { describe, expect, it } from 'vitest'
import { OPERATOR, json, renderPage, stubGateway } from '../test/gateway'
import { pool } from '../test/pools'
import Pools from './Pools'

function open(p = pool(), routes: object = {}) {
  const calls = stubGateway({
    ...OPERATOR, 'GET /v1/admin/pools': { controller: 'das-controller-1', max_replicas: 20, pools: [p] },
    'PUT /v1/admin/pools/research': p, 'POST /v1/admin/pools/research/restart': () => json(p, 202), ...routes,
  })
  renderPage(<Pools />)
  return calls
}

const click = async (name: string) => userEvent.click(await screen.findByRole('button', { name }))

async function type(label: string, value: string) {
  const field = within(await screen.findByRole('dialog')).getByLabelText(label)
  await userEvent.clear(field)
  if (value) await userEvent.type(field, value)
}

describe('Pools', () => {
  it('shows each pool with its members', async () => {
    open(pool({}, { phase: 'growing', ready: 1 }))
    expect(await screen.findByText('starting, 1 of 2 ready')).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'das-worker-research-7d9f8c6b5-aaaa1' })).toHaveAttribute('href', '/agents/das-worker-research-7d9f8c6b5-aaaa1')
    expect(screen.getByText('das-controller-1')).toBeInTheDocument()
  })

  it('makes a pool smaller after saying who leaves, with the version it showed', async () => {
    const calls = open()
    await click('Change research')
    expect(screen.getByRole('button', { name: 'Apply' })).toBeDisabled()
    await type('Workers', '1')
    expect(screen.getByRole('dialog')).toHaveTextContent('1 worker will leave')
    await click('Apply')
    expect(await screen.findByText('Change to pool research requested')).toBeInTheDocument()
    const put = calls.find((c) => c.method === 'PUT')
    expect(put?.body).toEqual({ replicas: 1 })
    expect(put?.headers.get('If-Match')).toBe('"3"')
  })

  it('refuses a size over the maximum', async () => {
    open()
    await click('Change research')
    await type('Workers', '21')
    expect(screen.getByRole('alert')).toHaveTextContent('from 1 to 20')
    expect(screen.getByRole('button', { name: 'Apply' })).toBeDisabled()
  })

  it('offers the bounds of a pool that KEDA scales', async () => {
    const calls = open(pool({ mode: 'keda', default: { min_replicas: 1, max_replicas: 8 }, desired: { min_replicas: null, max_replicas: null } }))
    expect(await screen.findByText('1 to 8')).toBeInTheDocument()
    await click('Change research')
    await type('At most (workers)', '6')
    await click('Apply')
    await screen.findByText('Change to pool research requested')
    expect(calls.find((c) => c.method === 'PUT')?.body).toEqual({ max_replicas: 6 })
  })

  it('reports that someone else changed the pool', async () => {
    open(pool(), { 'PUT /v1/admin/pools/research': () => json({ error: 'version_conflict', current: 4 }, 409) })
    await click('Change research')
    await type('Workers', '4')
    await click('Apply')
    expect(await screen.findByText(/version_conflict/)).toBeInTheDocument()
  })

  it('starts a rolling restart after a confirmation', async () => {
    const calls = open()
    await click('Rolling restart research')
    await userEvent.click(within(await screen.findByRole('dialog')).getByRole('button', { name: 'Rolling restart' }))
    expect(await screen.findByText('Rolling restart of pool research requested')).toBeInTheDocument()
    expect(calls.some((c) => c.method === 'POST')).toBe(true)
  })

  it('shows why a restart stopped, and lets the Operator ask again', async () => {
    open(pool({}, { phase: 'failed', error: 'w1 did not come back' }))
    expect(await screen.findByText('w1 did not come back')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Rolling restart research' })).toBeEnabled()
  })

  it('says what to use where no controller runs', async () => {
    open(pool(), { 'GET /v1/admin/pools': { controller: null, max_replicas: null, pools: [] } })
    expect(await screen.findByText(/docker compose up --scale/)).toBeInTheDocument()
    expect(screen.queryByText('Pools', { exact: true })).not.toBeInTheDocument()
  })
})
