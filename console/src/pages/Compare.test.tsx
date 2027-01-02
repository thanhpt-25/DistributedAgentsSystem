import { screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { Route, Routes } from 'react-router-dom'
import { describe, expect, it } from 'vitest'
import { OPERATOR, json, renderPage, sse, stubGateway } from '../test/gateway'
import Compare from './Compare'
import RequestDetail from './RequestDetail'

const job = (id: string, capabilities: string[], depends_on: string[], tokens: number, verdict?: 'pass' | 'rework') => ({
  job_id: id, state: 'Succeeded', instruction: id, capabilities, depends_on, attempt: 1, worker_id: 'w', reason: null,
  result: { attempt: 1, status: 'Succeeded', content: 'x', error: null, usage: { input_tokens: tokens, output_tokens: 0, total_tokens: tokens }, duration_ms: 1000 },
  reviews: verdict ? [{ attempt: 1, verdict, effect: verdict === 'pass' ? 'succeeded' : 'rework', feedback: '', at: null }] : [],
})
const view = (id: string, jobs: unknown[], summary: string, extra: Record<string, unknown> = {}) => ({
  request_id: id, status: 'Completed', priority: 'normal', replans: 0, jobs,
  transitions: [{ job_id: 'x', from_state: null, to_state: 'Ready', attempt: 0, at: '2026-12-01T10:00:00Z' }, { scope: 'request', from_status: 'Running', to_status: 'Completed', at: '2026-12-01T10:00:10Z' }],
  token_usage: { total: { input_tokens: 100, output_tokens: 20, total_tokens: 120 } }, estimated_cost: null, replay_history: [], budget: null, webhook: null,
  final_result: { summary, jobs: [], failures: [] }, ...extra,
})
const A = view('req-a', [job('a1', ['research'], [], 10), job('a9', ['synth'], ['a1'], 30, 'pass')], 'Answer <i>A</i>')
const B = view('req-b', [job('b1', ['research'], [], 10), job('b2', ['code'], [], 5), job('b9', ['analysis'], ['b1', 'b2'], 50, 'rework')], 'Answer B', { replans: 1 })

const routes = { ...OPERATOR, 'GET /v1/requests/req-a': A, 'GET /v1/requests/req-b': B }
const inCompare = (url: string) =>
  renderPage(<Routes><Route path="/compare" element={<Compare />} /><Route path="/requests/:id" element={<RequestDetail />} /></Routes>, { path: url })

describe('Compare', () => {
  it('pairs the Jobs of two Requests and says what differs in words', async () => {
    stubGateway(routes)
    inCompare('/compare?a=req-a&b=req-b')
    const pairs = await screen.findByRole('table', { name: /Jobs of both Requests/ })
    const research = within(pairs).getByRole('rowheader', { name: 'research' }).closest('tr') as HTMLElement
    expect(within(research).getByText('Same')).toBeInTheDocument()
    const final = within(pairs).getByRole('rowheader', { name: 'Final Job' }).closest('tr') as HTMLElement
    expect(within(final).getByText(/Differs: verdict, reworks, tokens/)).toBeInTheDocument()
    expect(within(pairs).getByText('Only in the second')).toBeInTheDocument()
    const totals = screen.getByRole('table', { name: 'Totals of both Requests' })
    expect(within(within(totals).getByRole('rowheader', { name: 'Replans' }).closest('tr') as HTMLElement).getByText(/Differs/)).toBeInTheDocument()
    // The final results are plain text, side by side.
    expect(screen.getByText('Answer <i>A</i>')).toBeInTheDocument()
    expect(screen.getByText('Answer B')).toBeInTheDocument()
    expect(document.querySelector('i')).toBeNull()
  })

  it('shows a Request the caller may not see as not found', async () => {
    stubGateway({ ...routes, 'GET /v1/requests/req-b': () => json({ error: 'not_found' }, 404) })
    inCompare('/compare?a=req-a&b=req-b')
    expect(await screen.findByText(/Request req-b was not found/)).toBeInTheDocument()
  })

  it('asks for two ids when none is given', async () => {
    stubGateway(routes)
    inCompare('/compare')
    await userEvent.type(screen.getByLabelText('First Request'), 'req-a')
    await userEvent.type(screen.getByLabelText('Second Request'), 'req-b')
    await userEvent.click(screen.getByRole('button', { name: 'Compare' }))
    expect(await screen.findByRole('table', { name: 'Totals of both Requests' })).toBeInTheDocument()
  })

  it('opens from Request detail with a recent Request', async () => {
    stubGateway({
      ...routes,
      'GET /v1/requests/req-a/events': () => sse([{ event: 'snapshot', id: '1-0', data: { status: 'Completed' } }]),
      'GET /v1/requests': { items: [{ request_id: 'req-a', status: 'Completed', created_at: '2026-12-01T10:00:00Z', finished_at: null, job_count: 2, token_usage: { input: 1, output: 1, total: 2 } }, { request_id: 'req-b', status: 'Completed', created_at: '2026-12-01T11:00:00Z', finished_at: null, job_count: 3, token_usage: { input: 1, output: 1, total: 2 } }] },
    })
    inCompare('/requests/req-a')
    await userEvent.click(await screen.findByRole('button', { name: 'Compare with…' }))
    const dialog = await screen.findByRole('dialog')
    expect(within(dialog).queryByText('req-a')).toBeNull() // not itself
    await userEvent.click(await within(dialog).findByRole('button', { name: /req-b/ }))
    expect(await screen.findByRole('table', { name: 'Totals of both Requests' })).toBeInTheDocument()
  })
})
