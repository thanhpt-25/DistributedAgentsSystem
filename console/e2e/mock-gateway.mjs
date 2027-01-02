// A stand-in Gateway for the browser tests: it serves the built console (dist/) and answers /v1 with fixtures, keeping
// just enough state that drain, replay, cancel and submit show their effect. POST /__reset restores the fixtures.
// Keys: e2e-operator-key sees everything; e2e-reader-key may read, and every /v1/admin route answers 403 for it.
import { createServer } from 'node:http'
import { readFile } from 'node:fs/promises'
import { extname, join, normalize } from 'node:path'
import { fileURLToPath } from 'node:url'
import { bigRequest } from '../src/test/big-request.mjs' // in src/ so the console image's build (which copies src/ only) finds it

const DIST = fileURLToPath(new URL('../dist/', import.meta.url))
const PORT = Number(process.env.PORT ?? 4173)
const ROLES = { 'e2e-operator-key': 'operator', 'e2e-reader-key': 'reader' }
const TYPES = { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css', '.svg': 'image/svg+xml' }
const ago = (minutes) => new Date(Date.now() - minutes * 60_000).toISOString()
const DLQ_ID = 'd'.repeat(32)
// Two real eval reports (das-quality Req 6): the Quality page reads them as stored eval runs.
const BENCH = fileURLToPath(new URL('../../docs/benchmarks/eval-hard/', import.meta.url))
const SUMMARY_TOTALS = ['tasks', 'graded', 'answer_failures', 'judge_failures', 'mean_score', 'mean_score_by_kind', 'total_tokens', 'mean_llm_calls', 'p50_latency_ms', 'p95_latency_ms']
const REPORTS = await Promise.all(
  [['er_00000000000000a1', 'single-hard.json', 3], ['er_00000000000000b2', 'das-hard.json', 2]].map(async ([id, file, days]) => {
    const text = await readFile(join(BENCH, file), 'utf8')
    const report = JSON.parse(text)
    const totals = Object.fromEntries(SUMMARY_TOTALS.map((k) => [k, report.totals[k] ?? null]))
    return { id, labels: { task_set: 'eval-hard', mode: report.totals.mode, note: file }, bytes: text.length, days, report, ...totals }
  }),
)

function freshState() {
  return {
    evalRuns: REPORTS.map(({ days, ...run }) => ({ ...run, recorded_at: ago(days * 1440) })),
    agents: [
      { agent_id: 'manager-1', role: 'manager', host: 'm1', capabilities: [], status: 'Available', in_flight: 1 },
      { agent_id: 'worker-research', role: 'worker', host: 'w1', capabilities: ['research'], status: 'Available', in_flight: 2, concurrency_limit: 4 },
      { agent_id: 'worker-review', role: 'worker', host: 'w2', capabilities: ['review'], status: 'Available', in_flight: 0, concurrency_limit: 2 },
      { agent_id: 'worker-old', role: 'worker', host: 'w3', capabilities: ['review'], status: 'Unavailable', in_flight: 0 },
    ],
    requests: [
      { request_id: 'r-done', status: 'Completed', created_at: ago(30), finished_at: ago(29) },
      { request_id: 'r-run', status: 'Running', created_at: ago(2), finished_at: null },
    ],
    audit: [],
    paused: {}, // Console v2 Phase E1: capability -> who paused it, and the desired state per agent
    controls: {},
    pool: { version: 0, replicas: null, concurrency_limit: null, running: 2, restart: null }, // Phase E2: one Worker pool
    // Console v2 Phase D4: one Config_Store scope with a version, and the keys the store holds.
    config: { version: 1, document: { limits: { max_concurrency: 4 } }, history: [{ version: 1, parent: 0, at: ago(60), action: 'put', fingerprint: 'fp-root', note: 'first', from_version: null }] },
    keys: [{ fingerprint: 'fp-store1', tenant: 'default', scopes: ['submit', 'read'], operator: false, source: 'store', state: 'active', created_at: ago(90), expires_at: null }],
    dlq: [{
      dead_letter_id: DLQ_ID, reason: 'retries_exhausted', status: 'Pending', request_id: 'r-done', job_id: 'j1', attempt: 3,
      capabilities: ['research'], last_error: 'LLM timeout after 30s', dead_lettered_at: ago(5), status_changed_at: null, discarded_at: null,
    }],
  }
}
let state = freshState()

const CONFIG_SCHEMA = {
  scopes: ['global', 'role:gateway', 'role:manager', 'role:worker'], keep: 100,
  storable: { limits: 'hot', 'transport.kind': 'restart' },
  schema: {
    type: 'object',
    properties: {
      limits: { type: 'object', properties: { max_concurrency: { type: 'integer', minimum: 1, default: 4 } } },
      transport: { type: 'object', properties: { kind: { enum: ['rabbitmq', 'http', 'kafka'], default: 'rabbitmq' } } },
    },
  },
}
const agentConfig = (a) => ({
  agent_id: a.agent_id, role: a.role, config_versions: { global: a.agent_id === 'worker-review' ? 0 : state.config.version },
  pending_restart: [], seen_seconds_ago: 2,
  fields: [{ path: 'limits.max_concurrency', value: state.config.document.limits?.max_concurrency ?? 4, source: 'redis', mode: 'hot' }],
})

/** GET and PUT /v1/admin/config/global and the key routes, as the Gateway answers them (das-config-store Req 3, 8). */
async function configAndKeys(req, res, path) {
  const c = state.config
  if (req.method === 'GET') {
    if (path === '/v1/admin/config/schema') return send(res, 200, CONFIG_SCHEMA)
    if (path === '/v1/admin/config/agents') return send(res, 200, { items: state.agents.filter((a) => a.status !== 'Unavailable').map(agentConfig) })
    if (path === '/v1/admin/config/global/history') return send(res, 200, { scope: 'global', active: c.version, items: c.history })
    if (path === '/v1/admin/config/global') return send(res, 200, { scope: 'global', version: c.version, active: c.version, document: c.document })
    if (path === '/v1/admin/tenants') return send(res, 200, { items: [{ id: 'default', source: 'default' }] })
    if (path === '/v1/admin/tenants/default/settings') return send(res, 200, { tenant: 'default', source: 'default', version: null, document: {} })
    if (path === '/v1/admin/keys') return send(res, 200, { tenant: null, items: state.keys })
    return null
  }
  const body = await readBody(req)
  if (req.method === 'PUT' && path === '/v1/admin/config/global') {
    if (req.headers['if-match'] !== `"${c.version}"`) return send(res, 409, { error: 'version_conflict', current: c.version })
    c.version += 1
    c.document = body.document
    c.history.unshift({ version: c.version, parent: c.version - 1, at: ago(0), action: 'put', fingerprint: 'fp-root', note: body.note ?? null, from_version: null })
    recordAudit('PUT /v1/admin/config/{scope}', 'global', 200)
    return send(res, 200, { scope: 'global', version: c.version })
  }
  if (req.method === 'POST' && path === '/v1/admin/keys') {
    const record = { fingerprint: `fp-new${state.keys.length}`, tenant: body.tenant ?? 'default', scopes: body.scopes, operator: false, source: 'store', state: 'active', created_at: ago(0), expires_at: null }
    state.keys.push(record)
    return send(res, 201, { ...record, key: `das_e2e_once_${state.keys.length}` })
  }
  const revoke = path.match(/^\/v1\/admin\/keys\/([^/]+)\/revoke$/)
  const record = revoke && state.keys.find((k) => k.fingerprint === revoke[1])
  if (req.method === 'POST' && record) {
    Object.assign(record, { state: 'revoked', revoked_at: ago(0) })
    return send(res, 200, record)
  }
  return null
}

const agentView = (a) => ({ ...a, last_heartbeat: ago(0), drained: a.status === 'Draining' && a.in_flight === 0 })
const listItem = (r) => ({ ...r, job_count: 2, token_usage: { input: 100, output: 50, total: 150 } })

// The Gateway's `?detail=true` Job: what was asked, and the Worker's answer once it is in.
const jobView = (job_id, instruction, depends_on, state, answered) => ({
  job_id, state, instruction, capabilities: ['research'], depends_on, attempt: answered ? 1 : 0, worker_id: answered ? 'w1' : null, reason: null,
  result: answered
    ? { attempt: 1, status: 'Succeeded', content: `Worker answer ${job_id}`, error: null, usage: { input_tokens: 10, output_tokens: 5, total_tokens: 15 }, duration_ms: 40 }
    : null,
})

/** The transition log as the Gateway keeps it: state changes only, each with the attempt the Job had after it. */
function transitionsOf(r) {
  const t0 = Date.parse(r.created_at)
  const at = (s) => new Date(t0 + s * 1000).toISOString()
  const log = [
    { job_id: 'j1', from_state: null, to_state: 'Waiting', attempt: 0, at: at(0) },
    { job_id: 'j2', from_state: null, to_state: 'Waiting', attempt: 0, at: at(0) },
    { job_id: 'j1', from_state: 'Waiting', to_state: 'Ready', attempt: 1, at: at(1) },
    { job_id: 'j1', from_state: 'Ready', to_state: 'Dispatched', attempt: 1, worker_id: 'w1', at: at(2) },
  ]
  if (r.status !== 'Completed') return log
  return [
    ...log,
    { job_id: 'j1', from_state: 'Dispatched', to_state: 'Succeeded', attempt: 1, worker_id: 'w1', at: at(8) },
    { job_id: 'j2', from_state: 'Waiting', to_state: 'Ready', attempt: 1, at: at(8) },
    { job_id: 'j2', from_state: 'Ready', to_state: 'Dispatched', attempt: 1, worker_id: 'w1', at: at(9) },
    { job_id: 'j2', from_state: 'Dispatched', to_state: 'Succeeded', attempt: 1, worker_id: 'w1', at: at(20) },
    { scope: 'request', from_status: 'Running', to_status: 'Completed', at: at(24) },
  ]
}

// Console v2 Phase C: what the reviewed, summarized Job j2 was told, handed and spent (das-trace-debug Req 9).
const debugOf = (job) => ({
  ...job,
  attempt: 2,
  reviews: [
    { attempt: 1, verdict: 'rework', effect: 'rework', feedback: 'Cite a source for each claim.', model: 'fake-llm', at: new Date().toISOString() },
    { attempt: 2, verdict: 'pass', effect: 'succeeded', feedback: '', model: 'fake-llm', at: new Date().toISOString() },
  ],
  brief: {
    role: 'research', now: new Date().toISOString().slice(0, 10), goal: 'Write a short report', goal_chars: 20, goal_cut: false,
    request_text_sent: false, done_when: ['cites its sources'], requirements: null,
    review_feedback: 'Cite a source for each claim.', retry_after_truncation: false,
  },
  handoff: { deps: [{ job_id: 'j1', bytes: 18_432, shown: 'summary', shown_bytes: 412, reads: 3 }], request_reads: 0 },
  llm_calls: [
    { kind: 'tool_round', model: 'fake-llm', fallback: false, duration_ms: 2140, input_tokens: 5120, output_tokens: 380, retries: 1, outcome: 'success', tool_calls: 2, cost: null },
    { kind: 'tool_round', model: 'fake-llm', fallback: false, duration_ms: 900, input_tokens: 800, output_tokens: 200, retries: 0, outcome: 'success', tool_calls: 0, cost: null },
    { kind: 'review', model: 'fake-llm', fallback: null, duration_ms: null, input_tokens: 700, output_tokens: 20, retries: null, outcome: null, tool_calls: null, cost: null },
  ],
  llm_totals: { calls: 3, input_tokens: 6620, output_tokens: 600, duration_ms: 3040, cost: null },
  llm_calls_dropped: 0,
})

function requestView(r) {
  const done = r.status === 'Completed'
  return {
    request_id: r.request_id, status: r.status, priority: 'normal', replans: 0,
    jobs: [
      jobView('j1', 'Search the sources', [], done ? 'Succeeded' : 'Dispatched', done),
      done ? debugOf(jobView('j2', 'Write it up', ['j1'], 'Succeeded', true)) : jobView('j2', 'Write it up', ['j1'], 'Waiting', false),
    ],
    transitions: transitionsOf(r),
    token_usage: { input_tokens: 100, output_tokens: 50, total_tokens: 150 }, estimated_cost: null,
    replay_history: [], budget: null, webhook: null,
    ...(done ? { final_result: { summary: 'Answer from the stub.', jobs: [], failures: [] } } : {}),
  }
}

function usageReport(tenant, query) {
  const today = new Date().toISOString().slice(0, 10)
  const finished = { Completed: 3, Failed: 1 }
  const model = { provider: 'ollama', model: 'fake-llm', input_tokens: 300, output_tokens: 100, total_tokens: 400, estimated_cost: null }
  return {
    tenant, from: query.get('from') ?? today, to: query.get('to') ?? today,
    days: [{ date: today, requests: { submitted: 4, finished }, models: [model] }],
    totals: { requests: { submitted: 4, finished }, input_tokens: 300, output_tokens: 100, total_tokens: 400, estimated_cost: null },
  }
}

const send = (res, status, body) => {
  res.writeHead(status, { 'Content-Type': 'application/json' })
  res.end(JSON.stringify(body))
}

const readBody = (req) =>
  new Promise((resolve) => {
    let text = ''
    req.on('data', (chunk) => { text += chunk })
    req.on('end', () => resolve(text ? JSON.parse(text) : undefined))
  })

function streamEvents(req, res, request) {
  res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache' })
  const frame = (event, id, data) => res.write(`event: ${event}\nid: ${id}\ndata: ${JSON.stringify(data)}\n\n`)
  frame('snapshot', '1-0', requestView(request))
  if (request.status === 'Completed') {
    frame('request.completed', '2-0', { status: 'Completed' })
    return res.end()
  }
  frame('job.dispatched', '2-0', { job_id: 'j1' })
  const keepalive = setInterval(() => res.write(': keepalive\n\n'), 5000)
  req.on('close', () => clearInterval(keepalive))
}

/** The Live feed: a short backlog, then the connection stays open with keepalives (a real feed never ends). */
function streamLive(req, res) {
  res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache' })
  const frame = (id, type, data, capabilities = null) =>
    res.write(`event: ${type}\nid: ${id}\ndata: ${JSON.stringify({ event_id: id, request_id: 'r-run', tenant: 'default', type, capabilities, data })}\n\n`)
  frame('1-0', 'request.created', { status: 'Pending' })
  frame('2-0', 'job.transition', { job_id: 'j1', from: 'Ready', to: 'Dispatched', attempt: 1, worker_id: null, at: ago(1) }, ['research'])
  const keepalive = setInterval(() => res.write(': keepalive\n\n'), 5000)
  req.on('close', () => clearInterval(keepalive))
}

const capabilityCatalog = () => {
  const caps = [...new Set(state.agents.filter((a) => a.role === 'worker').flatMap((a) => a.capabilities))].sort()
  return caps.map((capability) => {
    const workers = state.agents.filter((a) => a.role === 'worker' && a.capabilities.includes(capability))
    const up = workers.filter((a) => a.status === 'Available')
    const count = (s) => workers.filter((a) => a.status === s).length
    return {
      capability, description: capability === 'research' ? 'Find and read sources' : null,
      workers: { Available: count('Available'), Draining: count('Draining'), Unavailable: count('Unavailable') },
      in_flight: up.reduce((n, a) => n + a.in_flight, 0), concurrency: up.reduce((n, a) => n + (a.concurrency_limit ?? 0), 0), queue_depth: null,
      paused: state.paused[capability] ?? null,
    }
  })
}

const controlsView = (a) => {
  const c = state.controls[a.agent_id] ?? {}
  return { agent_id: a.agent_id, concurrency_limit: a.concurrency_limit ?? null, concurrency_override: c.override ?? null, restart: c.restart ?? null }
}

/** The fleet control routes (das-fleet-control Req 1 to 3); the agent applies a new limit at once here. */
async function fleetControl(req, res, path) {
  let m
  if ((m = path.match(/^\/v1\/admin\/agents\/([^/]+)\/(controls|concurrency|restart)$/))) {
    const a = state.agents.find((x) => x.agent_id === m[1])
    if (!a) return send(res, 404, { error: 'not_found' })
    if (m[2] === 'controls') return send(res, 200, controlsView(a))
    const body = await readBody(req)
    const c = (state.controls[a.agent_id] ??= { configured: a.concurrency_limit })
    if (m[2] === 'concurrency') {
      c.override = body.concurrency_limit
      a.concurrency_limit = body.concurrency_limit ?? c.configured
      recordAudit('PUT /v1/admin/agents/{agent_id}/concurrency', a.agent_id, 200)
      return send(res, 200, controlsView(a))
    }
    c.restart = { state: 'requested', requested_at: ago(0), timeout_seconds: body.timeout_seconds, fingerprint: 'fp-root' }
    recordAudit('POST /v1/admin/agents/{agent_id}/restart', a.agent_id, 202)
    return send(res, 202, { agent_id: a.agent_id, restart: c.restart })
  }
  if (req.method === 'POST' && (m = path.match(/^\/v1\/admin\/capabilities\/([^/]+)\/(pause|resume)$/))) {
    const body = await readBody(req)
    if (m[2] === 'pause') state.paused[m[1]] = { at: ago(0), fingerprint: 'fp-root', note: body?.note ?? null }
    else delete state.paused[m[1]]
    recordAudit(`POST /v1/admin/capabilities/{capability}/${m[2]}`, m[1], 200)
    return send(res, 200, { capability: m[1], paused: state.paused[m[1]] ?? null })
  }
  return null
}

/** Each read moves the pool one step, as the controller would between two polls: the size follows, then the phase. */
function poolView() {
  const p = state.pool
  const target = p.replicas ?? 2
  const phase = p.running > target ? 'draining' : p.running < target ? 'growing' : p.restart ? 'restarting' : 'stable'
  const members = Array.from({ length: p.running }, (_, i) => ({
    agent_id: `das-worker-research-7d9f8c6b5-aaaa${i}`, status: i >= target ? 'Draining' : 'Available', in_flight: i >= target ? 1 : 2, concurrency_limit: p.concurrency_limit ?? 4,
  }))
  const observed = { phase, replicas: p.running, ready: Math.min(p.running, target), min_replicas: null, max_replicas: null, error: null, at: ago(0), restart: p.restart }
  if (p.running !== target) p.running = target
  return {
    name: 'research', capabilities: ['research'], mode: 'replicas', version: p.version, default: { replicas: 2 },
    desired: { replicas: p.replicas, concurrency_limit: p.concurrency_limit }, observed, members,
  }
}

/** The Worker pool routes (das-fleet-control Req 7 to 10). */
async function workerPools(req, res, path) {
  const p = state.pool
  if (req.method === 'GET' && path === '/v1/admin/pools') return send(res, 200, { controller: 'das-controller-1', max_replicas: 20, pools: [poolView()] })
  if (req.method === 'PUT' && path === '/v1/admin/pools/research') {
    const body = await readBody(req)
    if (req.headers['if-match'] !== `"${p.version}"`) return send(res, 409, { error: 'version_conflict', current: p.version })
    Object.assign(p, body, { version: p.version + 1 })
    recordAudit('PUT /v1/admin/pools/{name}', 'research', 200)
    return send(res, 200, { name: 'research', version: p.version })
  }
  if (req.method === 'POST' && path === '/v1/admin/pools/research/restart') {
    p.restart = { requested_at: ago(0), done: 0, total: p.running, current: 'das-worker-research-7d9f8c6b5-aaaa0' }
    recordAudit('POST /v1/admin/pools/{name}/restart', 'research', 202)
    return send(res, 202, { name: 'research', version: p.version })
  }
  return send(res, 404, { error: 'not_found' })
}

const agentJobs = (id) => ({
  agent_id: id, indexed: 1,
  stats: { '1h': { jobs: 1, failed: 0, error_rate: 0, p95_ms: 40 }, '24h': { jobs: 1, failed: 0, error_rate: 0, p95_ms: 40 } },
  jobs: [{ request_id: 'r-done', tenant: 'default', job_id: 'j1', attempt: 1, status: 'Succeeded', duration_ms: 40, total_tokens: 15, capabilities: ['research'], error: null, at: ago(29) }],
})

// The Audit log (Console v2 Phase D1): admin changes are recorded newest first, as the Gateway's Audit_Stream does.
let auditSeq = 0
function recordAudit(action, target, status) {
  auditSeq += 1
  state.audit.unshift({ id: `${Date.now()}-${auditSeq}`, at: ago(0), action, target, http_status: status, error_code: null, key_fingerprint: 'fp-root', tenant: 'default', operator: true })
}

async function api(req, res, url) {
  const role = ROLES[req.headers['x-api-key']]
  if (!role) return send(res, 401, { error: 'unauthorized' })
  const path = url.pathname
  const q = url.searchParams
  if (path.startsWith('/v1/admin/') && role !== 'operator') return send(res, 403, { error: 'forbidden', scope: 'admin' })
  const match = (re) => path.match(re)
  let m
  if (path.startsWith('/v1/admin/config/') || path.startsWith('/v1/admin/tenants') || path.startsWith('/v1/admin/keys')) {
    const handled = await configAndKeys(req, res, path)
    if (handled !== null) return handled
    return send(res, 404, { error: 'not_found' })
  }

  if (path.startsWith('/v1/admin/pools')) return workerPools(req, res, path)
  if (req.method === 'DELETE' && (m = match(/^\/v1\/admin\/eval-runs\/([^/]+)$/))) {
    const before = state.evalRuns.length
    state.evalRuns = state.evalRuns.filter((r) => r.id !== m[1])
    if (state.evalRuns.length === before) return send(res, 404, { error: 'not_found' })
    res.writeHead(204)
    return res.end()
  }
  const controlled = await fleetControl(req, res, path)
  if (controlled !== null) return controlled

  if (req.method === 'GET') {
    if (path === '/v1/agents') return send(res, 200, state.agents.map(agentView))
    if ((m = match(/^\/v1\/agents\/([^/]+)$/))) {
      const found = state.agents.find((a) => a.agent_id === m[1])
      return found ? send(res, 200, { ...agentView(found), capability_descriptions: { research: 'Find and read sources' } }) : send(res, 404, { error: 'not_found' })
    }
    if ((m = match(/^\/v1\/admin\/agents\/([^/]+)\/jobs$/))) return send(res, 200, agentJobs(m[1]))
    if (path === '/v1/admin/capabilities') return send(res, 200, { capabilities: capabilityCatalog() })
    if (path === '/v1/admin/metrics') return send(res, 503, { error: 'metrics_unavailable' })
    if (path === '/v1/admin/eval-runs') return send(res, 200, { runs: state.evalRuns.map((run) => Object.fromEntries(Object.entries(run).filter(([k]) => k !== 'report'))) })
    if ((m = match(/^\/v1\/admin\/eval-runs\/([^/]+)$/))) {
      const run = state.evalRuns.find((r) => r.id === m[1])
      return run ? send(res, 200, run) : send(res, 404, { error: 'not_found' })
    }
    if (path === '/v1/admin/events') return streamLive(req, res)
    if (path === '/v1/admin/audit') {
      const action = q.get('action')
      return send(res, 200, { items: state.audit.filter((e) => !action || e.action.includes(action)), next_cursor: null })
    }
    if (path === '/v1/requests') {
      const wanted = q.get('status')?.split(',')
      const items = state.requests.filter((r) => !wanted || wanted.includes(r.status)).map(listItem)
      return send(res, 200, { items })
    }
    // The 50-Job Request of the performance test (das-quality Req 9.1); it is not in the list, so no count changes.
    if (path === '/v1/requests/r-big') return send(res, 200, bigRequest('r-big', Date.now() - 120_000))
    if (path === '/v1/requests/r-big/events') {
      res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache' })
      return res.end('event: request.completed\nid: 1-0\ndata: {"status":"Completed"}\n\n')
    }
    if ((m = match(/^\/v1\/requests\/([^/]+)\/events$/))) {
      const request = state.requests.find((r) => r.request_id === m[1])
      return request ? streamEvents(req, res, request) : send(res, 404, { error: 'not_found' })
    }
    if ((m = match(/^\/v1\/requests\/([^/]+)$/))) {
      const request = state.requests.find((r) => r.request_id === m[1])
      return request ? send(res, 200, requestView(request)) : send(res, 404, { error: 'not_found' })
    }
    if (path === '/v1/usage') return send(res, 200, usageReport('default', q))
    if (path === '/v1/admin/usage') return send(res, 200, { tenants: [usageReport('default', q)] })
    if (path === '/v1/admin/dlq') {
      const status = q.get('status')
      return send(res, 200, { items: state.dlq.filter((d) => !status || d.status === status) })
    }
    if ((m = match(/^\/v1\/admin\/dlq\/([^/]+)$/))) {
      const record = state.dlq.find((d) => d.dead_letter_id === m[1])
      if (!record) return send(res, 404, { error: 'not_found' })
      return send(res, 200, { ...record, message: { payload: { job_id: record.job_id } }, request_status: 'Failed', job_state: 'Failed', job_attempt: 3, request_exists: true })
    }
  }

  if (req.method === 'POST') {
    const body = await readBody(req)
    if (path === '/v1/requests') {
      state.requests.unshift({ request_id: 'r-new', status: 'Pending', created_at: ago(0), finished_at: null, prompt: body?.prompt })
      return send(res, 202, { request_id: 'r-new' })
    }
    if ((m = match(/^\/v1\/requests\/([^/]+)\/cancel$/))) {
      const request = state.requests.find((r) => r.request_id === m[1])
      if (!request) return send(res, 404, { error: 'not_found' })
      Object.assign(request, { status: 'Cancelled', finished_at: ago(0) })
      return send(res, 202, { status: 'Cancelled' })
    }
    if ((m = match(/^\/v1\/admin\/agents\/([^/]+)\/(drain|undrain)$/))) {
      const found = state.agents.find((a) => a.agent_id === m[1])
      if (!found) return send(res, 404, { error: 'not_found' })
      found.status = m[2] === 'drain' ? 'Draining' : 'Available'
      recordAudit(`POST /v1/admin/agents/{agent_id}/${m[2]}`, found.agent_id, 202)
      return send(res, 202, { agent_id: found.agent_id, status: found.status })
    }
    if ((m = match(/^\/v1\/admin\/dlq\/([^/]+)\/(replay|discard)$/))) {
      const record = state.dlq.find((d) => d.dead_letter_id === m[1])
      if (!record) return send(res, 404, { error: 'not_found' })
      record.status = m[2] === 'replay' ? 'Replayed' : 'Discarded'
      recordAudit(`POST /v1/admin/dlq/{dead_letter_id}/${m[2]}`, record.dead_letter_id, m[2] === 'replay' ? 202 : 200)
      return send(res, m[2] === 'replay' ? 202 : 200, { dead_letter_id: record.dead_letter_id, request_id: record.request_id, job_id: record.job_id, attempt: 4, status: record.status })
    }
  }
  return send(res, 404, { error: 'not_found' })
}

async function serveStatic(res, pathname) {
  const file = normalize(join(DIST, pathname === '/' ? 'index.html' : pathname))
  const known = file.startsWith(DIST) ? await readFile(file).catch(() => null) : null
  const body = known ?? (await readFile(join(DIST, 'index.html'))) // single-page app: unknown paths get the shell
  res.writeHead(200, { 'Content-Type': TYPES[extname(known ? file : 'index.html')] ?? 'application/octet-stream' })
  res.end(body)
}

createServer(async (req, res) => {
  const url = new URL(req.url ?? '/', 'http://localhost')
  if (url.pathname === '/healthz') return send(res, 200, { overall: 'healthy' })
  if (url.pathname === '/__reset' && req.method === 'POST') {
    state = freshState()
    return send(res, 200, { reset: true })
  }
  if (url.pathname.startsWith('/v1/')) return api(req, res, url)
  return serveStatic(res, url.pathname)
}).listen(PORT, '127.0.0.1', () => console.log(`mock gateway and console on http://127.0.0.1:${PORT}`))
