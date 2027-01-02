import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { Route, Routes } from 'react-router-dom'
import { describe, expect, it } from 'vitest'
import { OPERATOR, json, renderPage, sse, stubGateway } from '../test/gateway'
import { bigRequest } from '../../e2e/big-request.mjs'
import RequestDetail from './RequestDetail'

const view = (over: Record<string, unknown> = {}) => ({
  request_id: 'r-1', status: 'Running', priority: 'normal', replans: 0,
  jobs: [
    {
      job_id: 'j1', state: 'Succeeded', instruction: 'Find the sources', capabilities: ['research'], depends_on: [],
      attempt: 1, worker_id: 'w1', reason: null,
      result: { attempt: 1, status: 'Succeeded', content: 'Three sources found', error: null, usage: { input_tokens: 10, output_tokens: 5, total_tokens: 15 }, duration_ms: 1500 },
    },
    { job_id: 'j2', state: 'Dispatched', instruction: 'Write it up', capabilities: ['writing'], depends_on: ['j1'], attempt: 1, worker_id: 'w2', reason: null, result: null },
  ],
  transitions: [
    { job_id: 'j1', from_state: null, to_state: 'Ready', attempt: 0, at: '2026-11-15T10:00:00Z' },
    { job_id: 'j1', from_state: 'Ready', to_state: 'Succeeded', attempt: 1, worker_id: 'w1', at: '2026-11-15T10:00:05Z' },
  ],
  token_usage: { input_tokens: 1000, output_tokens: 207, total_tokens: 1207 },
  estimated_cost: null, replay_history: [], budget: null, webhook: null, ...over,
})

const running = [{ event: 'snapshot', id: '1-0', data: { status: 'Running' } }, { event: 'job.dispatched', id: '2-0', data: { job_id: 'j2' } }]

const renderDetail = (routes: Record<string, unknown>) => {
  const calls = stubGateway({ ...OPERATOR, 'GET /v1/requests/r-1/events': () => sse(running), ...routes })
  renderPage(<Routes><Route path="/requests/:id" element={<RequestDetail />} /></Routes>, { path: '/requests/r-1' })
  return calls
}

describe('Request detail', () => {
  it('shows the jobs, their transitions and the token usage', async () => {
    renderDetail({ 'GET /v1/requests/r-1': view() })
    expect(await screen.findByText('input_tokens')).toBeInTheDocument()
    expect(screen.getByText('1000')).toBeInTheDocument()
    expect(screen.getByText('No price table: cost unknown.')).toBeInTheDocument()
    expect(screen.getAllByText('Succeeded').length).toBeGreaterThanOrEqual(2) // the job and its transition
    expect(screen.getAllByText(/attempt 1/).length).toBeGreaterThanOrEqual(1) // the transition line and the job panel
  })

  it('shows what each worker was asked and answered', async () => {
    const calls = renderDetail({ 'GET /v1/requests/r-1': view() })
    expect(await screen.findByText('Three sources found')).toBeInTheDocument()
    expect(screen.getByText('Find the sources')).toBeInTheDocument()
    expect(screen.getByText('Write it up')).toBeInTheDocument()
    expect(screen.getByText('No result yet.')).toBeInTheDocument()
    expect(calls.find((c) => c.path === '/v1/requests/r-1')?.query.get('detail')).toBe('true')
  })

  it('streams events into the live feed', async () => {
    renderDetail({ 'GET /v1/requests/r-1': view() })
    expect(await screen.findByText('job.dispatched')).toBeInTheDocument()
  })

  it('stops following a request that is already finished', async () => {
    renderDetail({
      'GET /v1/requests/r-1': view({ status: 'Completed' }),
      'GET /v1/requests/r-1/events': () => sse([{ event: 'snapshot', id: '1-0', data: { status: 'Completed' } }]),
    })
    expect(await screen.findByText('ended')).toBeInTheDocument()
  })

  it('cancels only after confirming', async () => {
    const calls = renderDetail({ 'GET /v1/requests/r-1': view(), 'POST /v1/requests/r-1/cancel': { status: 'Cancelled' } })
    const user = userEvent.setup()
    await user.click(await screen.findByRole('button', { name: 'Cancel request' }))
    expect(calls.some((c) => c.method === 'POST')).toBe(false)
    await user.click(within(await screen.findByRole('dialog')).getByRole('button', { name: 'Cancel request' }))
    expect(await screen.findByText('Request cancelled')).toBeInTheDocument()
    expect(calls.find((c) => c.method === 'POST')?.path).toBe('/v1/requests/r-1/cancel')
  })

  it('cannot cancel a finished request', async () => {
    renderDetail({ 'GET /v1/requests/r-1': view({ status: 'Completed' }) })
    await waitFor(() => expect(screen.getByRole('button', { name: 'Cancel request' })).toBeDisabled())
  })

  it('shows the final result and the replay history of a replayed request', async () => {
    renderDetail({
      'GET /v1/requests/r-1': view({
        status: 'Completed',
        final_result: { summary: 'Queues win on latency.', jobs: [], failures: [] },
        replay_history: [{ dead_letter_id: 'a'.repeat(32), at: '2026-11-15T09:00:00Z', error: 'boom' }],
      }),
    })
    expect(await screen.findByText('Queues win on latency.')).toBeInTheDocument()
    expect(screen.getByText('boom')).toBeInTheDocument()
  })

  it('says so when the request does not exist or belongs to another tenant', async () => {
    renderDetail({ 'GET /v1/requests/r-1': () => json({ error: 'not_found' }, 404) })
    expect(await screen.findByRole('alert')).toHaveTextContent('was not found')
  })
  it('draws the plan graph and opens a Job in the inspector', async () => {
    renderDetail({ 'GET /v1/requests/r-1': view() })
    const user = userEvent.setup()
    await user.click(await screen.findByRole('tab', { name: 'Flow' }))
    const graph = await screen.findByRole('group', { name: 'Plan graph' })
    await user.click(within(graph).getByRole('button', { name: /Job j2, Dispatched, writing, worker w2/ }))
    expect(within(graph).getByRole('button', { name: /Job j2/ })).toHaveAttribute('aria-pressed', 'true')
    const inspector = screen.getByText('Instruction (Manager → Worker)').closest('.inspector') as HTMLElement
    expect(within(inspector).getByText('Write it up')).toBeInTheDocument()
    expect(within(inspector).getByText('No result yet.')).toBeInTheDocument()
    // follow the dependency to the Job it reads from
    await user.click(within(inspector).getByRole('button', { name: 'j1' }))
    expect(await within(inspector).findByText('Three sources found')).toBeInTheDocument()
  })

  it('shows each attempt on its worker lane in the timeline', async () => {
    renderDetail({ 'GET /v1/requests/r-1': view() })
    const user = userEvent.setup()
    await user.click(await screen.findByRole('tab', { name: 'Timeline' }))
    const tl = await screen.findByRole('group', { name: 'Timeline by agent' })
    expect(within(tl).getByText('Manager')).toBeInTheDocument()
    expect(within(tl).getByText('w1')).toBeInTheDocument()
    expect(within(tl).getByRole('button', { name: /Job j1 attempt 1 on w1: Succeeded/ })).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Zoom in' }))
    expect(screen.getByRole('button', { name: /^Reset zoom/ })).toHaveTextContent('2×')
  })

  it('moves between timeline bars with the arrow keys and opens one with Enter', async () => {
    const transitions = [
      ...(view().transitions as unknown[]),
      { job_id: 'j2', from_state: 'Waiting', to_state: 'Ready', attempt: 0, at: '2026-11-15T10:00:05Z' },
      { job_id: 'j2', from_state: 'Ready', to_state: 'Dispatched', attempt: 1, worker_id: 'w2', at: '2026-11-15T10:00:06Z' },
    ]
    renderDetail({ 'GET /v1/requests/r-1': view({ transitions }) })
    const user = userEvent.setup()
    await user.click(await screen.findByRole('tab', { name: 'Timeline' }))
    const tl = await screen.findByRole('group', { name: 'Timeline by agent' })
    const first = within(tl).getByRole('button', { name: /Job j1 attempt 1/ })
    const second = within(tl).getByRole('button', { name: /Job j2 attempt 1/ })
    expect([first.getAttribute('tabindex'), second.getAttribute('tabindex')]).toEqual(['0', '-1']) // one tab stop
    first.focus()
    await user.keyboard('{ArrowRight}')
    expect(second).toHaveFocus()
    await user.keyboard('{Enter}')
    expect(second).toHaveAttribute('aria-pressed', 'true')
    await user.keyboard('{Home}')
    expect(first).toHaveFocus()
    await user.keyboard('{ArrowLeft}') // already the first: stays
    expect(first).toHaveFocus()
  })

  it('draws all 50 Jobs of a large Request, with the Jobs a replan replaced apart', async () => {
    renderDetail({ 'GET /v1/requests/r-1': bigRequest('r-1') })
    const user = userEvent.setup()
    await user.click(await screen.findByRole('tab', { name: 'Flow' }))
    const graph = await screen.findByRole('group', { name: 'Plan graph' })
    expect(graph.querySelectorAll('.flow-node:not(.flow-final):not(.replaced)')).toHaveLength(50)
    expect(screen.getByRole('group', { name: 'Jobs replaced by a replan' }).querySelectorAll('.flow-node.replaced')).toHaveLength(3)
    expect(within(graph).getByRole('button', { name: /Job final/ })).toBeInTheDocument()
  })

  it('lists the messages between the manager and its workers', async () => {
    renderDetail({ 'GET /v1/requests/r-1': view() })
    const user = userEvent.setup()
    await user.click(await screen.findByRole('tab', { name: 'Messages' }))
    const list = await screen.findByRole('list', { name: 'Messages between agents' })
    expect(within(list).getByText('Manager → w1')).toBeInTheDocument()
    expect(within(list).getByText('w1 → Manager')).toBeInTheDocument()
    expect(within(list).getByText('Three sources found')).toBeInTheDocument()
  })

  it('keeps the tab and the selected job in the URL', async () => {
    const calls = stubGateway({ ...OPERATOR, 'GET /v1/requests/r-1/events': () => sse(running), 'GET /v1/requests/r-1': view() })
    renderPage(<Routes><Route path="/requests/:id" element={<RequestDetail />} /></Routes>, { path: '/requests/r-1?tab=messages&job=j1' })
    expect(await screen.findByRole('list', { name: 'Messages between agents' })).toBeInTheDocument()
    expect(screen.getByRole('tab', { name: 'Messages' })).toHaveAttribute('aria-selected', 'true')
    expect(await screen.findByRole('button', { name: 'Copy result' })).toBeInTheDocument()
    expect(calls.length).toBeGreaterThan(0)
  })

  it('links an Operator to the trace of the request', async () => {
    renderDetail({ 'GET /v1/requests/r-1': view({ trace_id: 'a'.repeat(32), trace_sampled: true, trace_url: 'http://jaeger/trace/x' }) })
    const link = await screen.findByRole('link', { name: 'Open trace' })
    expect(link).toHaveAttribute('href', 'http://jaeger/trace/x')
    expect(link).toHaveAttribute('rel', 'noopener noreferrer')
  })

  it('says when the trace was not sampled and shows nothing without a trace', async () => {
    renderDetail({ 'GET /v1/requests/r-1': view({ trace_id: 'a'.repeat(32), trace_sampled: false, trace_url: null }) })
    expect(await screen.findByText('Trace not sampled')).toBeInTheDocument()
  })

  it('shows no trace row without a link or an unsampled trace', async () => {
    renderDetail({ 'GET /v1/requests/r-1': view({ trace_id: 'a'.repeat(32), trace_sampled: true, trace_url: null }) })
    expect(await screen.findByText('Replans')).toBeInTheDocument()
    expect(screen.queryByText('Trace')).not.toBeInTheDocument()
  })

  it('explains why a failed request failed', async () => {
    renderDetail({
      'GET /v1/requests/r-1': view({
        status: 'Failed',
        jobs: [
          { job_id: 'j1', state: 'Failed', instruction: 'Find', capabilities: ['research'], depends_on: [], attempt: 3, worker_id: 'w1', reason: 'retries_exhausted', result: null },
          { job_id: 'j2', state: 'Skipped', instruction: 'Write', capabilities: ['writing'], depends_on: ['j1'], attempt: 0, worker_id: null, reason: null, result: null },
        ],
        transitions: [{ job_id: 'j1', from_state: 'Dispatched', to_state: 'Failed', attempt: 3, worker_id: 'w1', at: '2026-11-15T10:00:05Z', dead_letter_id: 'd'.repeat(32) }],
      }),
    })
    const box = await screen.findByLabelText('Root cause')
    expect(box).toHaveTextContent('Why this request failed')
    expect(box).toHaveTextContent('ended Failed after attempt 3 on w1: retries_exhausted')
    expect(box).toHaveTextContent('Skipped because a Job they depend on failed: j2.')
    const user = userEvent.setup()
    await user.click(within(box).getByRole('button', { name: 'j1' }))
    expect(await screen.findByRole('group', { name: 'Plan graph' })).toBeInTheDocument()
  })
})
