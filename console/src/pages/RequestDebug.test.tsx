// Console v2 Phase C (das-trace-debug Req 9): what each Job was told, handed and spent, in the Flow tab and the
// inspector, and the log commands of the Summary tab.
import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { Route, Routes } from 'react-router-dom'
import { describe, expect, it } from 'vitest'
import { OPERATOR, TENANT_ADMIN, renderPage, sse, stubGateway } from '../test/gateway'
import RequestDetail from './RequestDetail'

const FEEDBACK = '<b>cite a source</b>' // shown as text, never as HTML (Req 9.7)

const debugged = (verdict = 'pass') => ({
  request_id: 'r-1', status: 'Running', priority: 'normal', replans: 0,
  jobs: [
    {
      job_id: 'j1', state: 'Succeeded', instruction: 'Find the sources', capabilities: ['research'], depends_on: [],
      attempt: 1, worker_id: 'w1', reason: null,
      result: { attempt: 1, status: 'Succeeded', content: 'Three sources', error: null, usage: { input_tokens: 10, output_tokens: 5, total_tokens: 15 }, duration_ms: 1500 },
      reviews: [], brief: null, handoff: null, llm_calls: [], llm_totals: { calls: 0, input_tokens: 0, output_tokens: 0, duration_ms: 0, cost: null }, llm_calls_dropped: 0,
    },
    {
      job_id: 'j2', state: 'Succeeded', instruction: 'Write it up', capabilities: ['writing'], depends_on: ['j1'],
      attempt: 2, worker_id: 'w2', reason: null,
      result: { attempt: 2, status: 'Succeeded', content: 'The report', error: null, usage: { input_tokens: 30, output_tokens: 9, total_tokens: 39 }, duration_ms: 2000 },
      reviews: [
        { attempt: 1, verdict: 'rework', effect: 'rework', feedback: FEEDBACK, model: 'm-review', at: '2027-01-02T00:00:00Z' },
        { attempt: 2, verdict, effect: verdict === 'fail' ? 'failed' : 'succeeded', feedback: '', model: 'm-review', at: '2027-01-02T00:01:00Z' },
      ],
      brief: {
        role: 'writing', now: '2027-01-02', goal: 'Write a report about', goal_chars: 20, goal_cut: true,
        request_text_sent: true, done_when: ['has three sources'], requirements: null, review_feedback: FEEDBACK,
        retry_after_truncation: false,
      },
      handoff: { deps: [{ job_id: 'j1', bytes: 20_000, shown: 'summary', shown_bytes: 480, reads: 2 }], request_reads: 1 },
      llm_calls: [
        { kind: 'tool_round', model: 'gpt-x', fallback: false, duration_ms: 900, input_tokens: 20, output_tokens: 4, retries: 1, outcome: 'success', tool_calls: 1, cost: '0.000100' },
        { kind: 'tool_round', model: 'gpt-y', fallback: true, duration_ms: 1200, input_tokens: 10, output_tokens: 5, retries: 0, outcome: 'success', tool_calls: 0, cost: null },
        { kind: 'review', model: 'm-review', fallback: null, duration_ms: null, input_tokens: 40, output_tokens: 2, retries: null, outcome: null, tool_calls: null, cost: '0.000200' },
      ],
      llm_totals: { calls: 3, input_tokens: 70, output_tokens: 11, duration_ms: 2100, cost: null },
      llm_calls_dropped: 4,
    },
  ],
  transitions: [
    { job_id: 'j1', from_state: null, to_state: 'Ready', attempt: 0, at: '2027-01-02T00:00:00Z' },
    { job_id: 'j2', from_state: null, to_state: 'Waiting', attempt: 0, at: '2027-01-02T00:00:00Z' },
  ],
  token_usage: {}, estimated_cost: null, replay_history: [], budget: null, webhook: null,
})

const open = (routes: Record<string, unknown>, path = '/requests/r-1', auth = OPERATOR) => {
  const calls = stubGateway({ ...auth, 'GET /v1/requests/r-1/events': () => sse([{ event: 'snapshot', id: '1-0', data: { status: 'Running' } }]), ...routes })
  renderPage(<Routes><Route path="/requests/:id" element={<RequestDetail />} /></Routes>, { path })
  return calls
}

describe('Request debug views', () => {
  it('marks a reviewed Job and labels the handoff edge', async () => {
    open({ 'GET /v1/requests/r-1': debugged() }, '/requests/r-1?tab=flow')
    const graph = await screen.findByRole('group', { name: 'Plan graph' })
    expect(within(graph).getByRole('button', { name: /Job j2, .*review ✓ pass · 1 rework/ })).toBeInTheDocument()
    expect(within(graph).getByText('review ✓ pass · 1 rework')).toBeInTheDocument()
    expect(within(graph).getByText('summary ✂ 19 KB · 2 reads')).toBeInTheDocument()
    expect(within(graph).getByRole('button', { name: /Job j1/ })).not.toHaveTextContent('review') // never reviewed
  })

  it('shows the verdicts, the brief, the handoff and the LLM calls in the inspector', async () => {
    open({ 'GET /v1/requests/r-1': debugged() }, '/requests/r-1?tab=messages&job=j2')
    const inspector = (await screen.findByText('Reviews')).closest('.inspector') as HTMLElement
    expect(within(inspector).getAllByText(FEEDBACK).length).toBe(2) // the verdict and the brief, as text
    expect(inspector.querySelector('b')).toBeNull()
    expect(within(inspector).getByText('Brief (attempt 2)')).toBeInTheDocument()
    expect(within(inspector).getByText(/goal cut to 20 of 20 shown, the whole Request was sent/)).toBeInTheDocument()
    expect(within(inspector).getByText('has three sources')).toBeInTheDocument()
    expect(within(inspector).getByText('480 / 20,000')).toBeInTheDocument()
    expect(within(inspector).getByText('read_request calls: 1')).toBeInTheDocument()
    const calls = within(inspector).getByText('LLM calls (attempt 2)').parentElement as HTMLElement
    expect(within(calls).getAllByRole('row')).toHaveLength(5) // header, 3 calls, total
    expect(within(calls).getByText('(fallback)')).toBeInTheDocument()
    expect(within(calls).getByText('Total, 3 calls')).toBeInTheDocument()
    expect(within(calls).getByText('4 more calls were not listed.')).toBeInTheDocument()
  })

  it('refreshes the open Request on job.reviewed', async () => {
    let served = 0
    const calls = open({
      'GET /v1/requests/r-1': () => (served++ === 0 ? debugged('rework') : debugged('fail')),
      'GET /v1/requests/r-1/events': () => sse([
        { event: 'snapshot', id: '1-0', data: { status: 'Running' } },
        { event: 'job.reviewed', id: '2-0', data: { job_id: 'j2', attempt: 2, verdict: 'fail', effect: 'failed' } },
      ]),
    }, '/requests/r-1?tab=flow')
    const graph = await screen.findByRole('group', { name: 'Plan graph' })
    await waitFor(() => expect(within(graph).getByText(/review ✗ fail/)).toBeInTheDocument())
    expect(calls.filter((c) => c.path === '/v1/requests/r-1').length).toBeGreaterThan(1)
  })

  it('gives an Operator the log commands of the Request', async () => {
    open({ 'GET /v1/requests/r-1': debugged() })
    expect(await screen.findByText('Logs')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Copy Docker Compose command' })).toBeInTheDocument()
    expect(screen.getByText(/kubectl logs .*grep -F r-1$/)).toBeInTheDocument()
  })

  it('shows no log commands to a tenant admin', async () => {
    open({ 'GET /v1/requests/r-1': debugged() }, '/requests/r-1', TENANT_ADMIN)
    expect(await screen.findByText('Replans')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Copy Docker Compose command' })).not.toBeInTheDocument()
  })

  it('shows nothing new for a Gateway older than Phase C', async () => {
    const old = debugged()
    for (const j of old.jobs) {
      for (const k of ['reviews', 'brief', 'handoff', 'llm_calls', 'llm_totals', 'llm_calls_dropped']) delete (j as Record<string, unknown>)[k]
    }
    open({ 'GET /v1/requests/r-1': old }, '/requests/r-1?tab=messages&job=j2')
    expect(await screen.findByText('Instruction (Manager → Worker)')).toBeInTheDocument()
    for (const title of ['Reviews', 'Handoff', 'LLM calls (attempt 2)']) expect(screen.queryByText(title)).not.toBeInTheDocument()
    const user = userEvent.setup()
    await user.click(screen.getByRole('tab', { name: 'Flow' }))
    expect(await screen.findByRole('group', { name: 'Plan graph' })).not.toHaveTextContent('review')
  })
})
