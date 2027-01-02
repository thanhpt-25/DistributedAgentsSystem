// A Request of 50 Jobs with a replan and retries (das-quality Req 9.1), shared by the mock gateway and the component
// tests: 20 research Jobs, 20 analysis Jobs reading them in pairs, 9 synthesis Jobs and one final Job. A replan replaced
// three earlier Jobs, and every fifth research Job needed a second attempt.
const JOBS = 50
const STEP_MS = 400

/** @param {string} id @param {number} start epoch ms of the first transition */
export function bigRequest(id = 'r-big', start = Date.parse('2026-12-01T10:00:00Z')) {
  const at = (n) => new Date(start + n * STEP_MS).toISOString()
  const spec = []
  for (let i = 0; i < 20; i++) spec.push({ id: `research-${i}`, caps: ['research'], deps: [] })
  for (let i = 0; i < 20; i++) spec.push({ id: `analysis-${i}`, caps: ['analysis'], deps: [`research-${i}`, `research-${(i + 1) % 20}`] })
  for (let i = 0; i < 9; i++) spec.push({ id: `synth-${i}`, caps: ['writing'], deps: [`analysis-${2 * i}`, `analysis-${2 * i + 1}`] })
  spec.push({ id: 'final', caps: ['writing', 'review'], deps: spec.filter((j) => j.id.startsWith('synth-')).map((j) => j.id) })
  const transitions = [
    { scope: 'request', from_status: 'Pending', to_status: 'Running', at: at(0) },
    ...['old-0', 'old-1', 'old-2'].flatMap((old, i) => [
      { job_id: old, from_state: null, to_state: 'Ready', attempt: 0, at: at(1) }, // one plan: one timestamp
      { job_id: old, from_state: 'Ready', to_state: 'Failed', attempt: 1, worker_id: 'w-0', at: at(4 + i) },
    ]),
  ]
  // The replan writes every Job of the new plan at once, so they share one creation time.
  for (const j of spec) transitions.push({ job_id: j.id, from_state: null, to_state: j.deps.length ? 'Waiting' : 'Ready', attempt: 0, at: at(10) })
  let tick = 11
  const jobs = spec.map((j, i) => {
    const retried = j.id.startsWith('research-') && i % 5 === 0
    const attempts = retried ? 2 : 1
    const worker = `w-${i % 6}`
    for (let a = 1; a <= attempts; a++) {
      transitions.push({ job_id: j.id, from_state: 'Ready', to_state: 'Dispatched', attempt: a, worker_id: worker, at: at(tick++) })
      transitions.push({ job_id: j.id, from_state: 'Dispatched', to_state: a < attempts ? 'TimedOut' : 'Succeeded', attempt: a, worker_id: worker, at: at(tick++) })
    }
    const tokens = 200 + i * 7
    return {
      job_id: j.id, state: 'Succeeded', instruction: `Step ${i + 1} of ${JOBS}: ${j.caps.join(' and ')}`, capabilities: j.caps, depends_on: j.deps,
      attempt: attempts, worker_id: worker, reason: null,
      result: { attempt: attempts, status: 'Succeeded', content: `Result of ${j.id}`, error: null, usage: { input_tokens: tokens, output_tokens: 50, total_tokens: tokens + 50 }, duration_ms: STEP_MS * 2 },
      reviews: j.id === 'final' ? [{ attempt: 1, verdict: 'pass', effect: 'succeeded', feedback: 'Complete.', model: 'fake-llm', at: at(tick) }] : [],
    }
  })
  transitions.push({ scope: 'request', from_status: 'Running', to_status: 'Completed', at: at(tick + 1) })
  const total = jobs.reduce((n, j) => n + j.result.usage.total_tokens, 0)
  return {
    request_id: id, status: 'Completed', priority: 'normal', replans: 1, jobs, transitions,
    token_usage: { total: { input_tokens: total - 50 * JOBS, output_tokens: 50 * JOBS, total_tokens: total } },
    estimated_cost: null, replay_history: [], budget: null, webhook: null,
    final_result: { summary: 'The combined answer of 50 Jobs.', jobs: [], failures: [] },
  }
}
