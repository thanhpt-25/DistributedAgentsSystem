// Shapes of the Gateway's JSON, as das/gateway/{app,listing,admin,usage}.py produce them. Timestamps are ISO 8601 UTC.

export const REQUEST_STATUSES = ['Pending', 'Running', 'Completed', 'Failed', 'Cancelled'] as const
export type RequestStatus = (typeof REQUEST_STATUSES)[number]
export type JobState = 'Waiting' | 'Ready' | 'Dispatched' | 'Succeeded' | 'Failed' | 'TimedOut' | 'Skipped' | 'Cancelled'
export type Priority = 'normal' | 'high'

export interface Page<T> {
  items: T[]
  next_cursor?: string
}

export interface TokenCounts {
  input: number
  output: number
  total: number
}

export interface RequestListItem {
  request_id: string
  status: RequestStatus
  created_at: string
  finished_at: string | null
  job_count: number
  token_usage: TokenCounts
}

export interface JobTransition {
  scope?: undefined
  job_id: string
  from_state: JobState | null
  to_state: JobState
  attempt: number
  worker_id?: string | null
  at: string
  dead_letter_id?: string | null
}

export interface RequestTransition {
  scope: 'request'
  from_status: RequestStatus
  to_status: RequestStatus
  dead_letter_id?: string | null
  at: string
}

export type Transition = JobTransition | RequestTransition

export interface Money {
  currency: string
  amount: string
  complete: boolean
}

export interface Budget {
  limits: { max_total_tokens?: number | null; max_cost?: string | null }
  used: { total_tokens: number; cost: string | null }
  exceeded: boolean
}

export interface JobReport {
  job_id: string
  state: JobState
  worker_id: string | null
  input_tokens: number
  output_tokens: number
}

/** A Worker's answer for one attempt of a Job (the Gateway's `?detail=true` view). */
export interface JobOutput {
  attempt: number
  status: 'Succeeded' | 'Failed' | 'TimedOut' | 'Cancelled'
  content: string
  error: string | null
  usage: { input_tokens: number; output_tokens: number; total_tokens: number }
  duration_ms: number
}

/** One verdict of the reviewer on an attempt (das-trace-debug Req 2.4); `model` only for an Operator. */
export interface ReviewView {
  attempt: number
  verdict: 'pass' | 'rework' | 'fail' | 'error'
  effect: 'succeeded' | 'rework' | 'failed'
  feedback: string
  model?: string | null
  at: string | null
}

/** What the current attempt was sent (das-trace-debug Req 4.2). */
export interface BriefView {
  role: string
  now: string
  goal: string
  goal_chars: number
  goal_cut: boolean
  request_text_sent: boolean
  done_when: string[] | null
  requirements: string[] | null
  review_feedback: string | null
  retry_after_truncation: boolean
}

/** How the current attempt was handed its dependency results (das-trace-debug Req 5.4). */
export interface HandoffView {
  deps: { job_id: string; bytes: number; shown: 'full' | 'summary' | 'head'; shown_bytes: number; reads: number }[]
  request_reads: number
}

/** One LLM call of the current attempt (das-trace-debug Req 6.4); a Manager call has tokens only. */
export interface LLMCallView {
  kind: 'completion' | 'tool_round' | 'correction' | 'review' | 'answer'
  model: string | null
  fallback: boolean | null
  duration_ms: number | null
  input_tokens: number
  output_tokens: number
  retries: number | null
  outcome: string | null
  tool_calls: number | null
  cost: string | null
}

export interface LLMTotals {
  calls: number
  input_tokens: number
  output_tokens: number
  duration_ms: number
  cost: string | null
}

export interface JobView {
  job_id: string
  state: JobState
  instruction: string
  capabilities: string[]
  depends_on: string[]
  attempt: number
  worker_id: string | null
  reason: string | null
  result: JobOutput | null
  /** Console v2 Phase C: absent from a Gateway older than the step that added it. */
  reviews?: ReviewView[]
  brief?: BriefView | null
  handoff?: HandoffView | null
  llm_calls?: LLMCallView[]
  llm_totals?: LLMTotals
  llm_calls_dropped?: number
}

export interface RequestView {
  request_id: string
  status: RequestStatus
  priority: Priority
  replans: number
  /** Console v2 Phase C (das-trace-debug Req 1): absent from a Gateway older than Phase C. */
  trace_id?: string | null
  trace_sampled?: boolean
  /** The link to the trace, only for an Operator and a sampled trace when the Gateway has `gateway.trace_url`. */
  trace_url?: string | null
  jobs: JobView[]
  transitions: Transition[]
  final_result?: { summary: string | null; jobs: JobReport[]; failures: unknown[]; error?: string | null }
  error?: string
  token_usage: Record<string, unknown>
  estimated_cost: Money | null
  replay_history: { dead_letter_id: string; at: string; error: string | null }[]
  budget: Budget | null
  webhook: { state: string; attempts: number; last_status: number | null } | null
}

export interface SubmitBody {
  prompt: string
  priority?: Priority
  budget?: { max_total_tokens?: number; max_cost?: string }
}

export type AgentStatus = 'Available' | 'Unavailable' | 'Draining'

export interface Agent {
  agent_id?: string // absent for a tenant other than the default one (Phase 5 Req 2.6)
  role: string
  host?: string
  capabilities: string[]
  status: AgentStatus
  last_heartbeat: string
  in_flight: number
  drained: boolean
  concurrency_limit?: number | null // Console v2 Phase B; null for a role without one
}

/** GET /v1/agents/{id}: the list entry plus its capability cards. */
export interface AgentDetail extends Agent {
  capability_descriptions: Record<string, string>
}

/** One Job_Result an agent produced (GET /v1/admin/agents/{id}/jobs); never the result's content. */
export interface AgentJob {
  request_id: string
  tenant: string
  job_id: string
  attempt: number
  status: string
  duration_ms: number | null
  total_tokens: number | null
  capabilities: string[] | null
  error: string | null
  at: string | null
}

export interface JobWindowStats {
  jobs: number
  failed: number
  error_rate: number | null
  p95_ms: number | null
}

export interface AgentJobs {
  agent_id: string
  jobs: AgentJob[]
  stats: Record<'1h' | '24h', JobWindowStats>
  indexed: number
}

/** Desired state an Operator set for one agent (GET /v1/admin/agents/{id}/controls; das-fleet-control Req 1, 2). */
export interface RestartRequest {
  state: 'requested' | 'draining'
  requested_at: string
  timeout_seconds: number
  fingerprint: string | null
}

export interface AgentControls {
  agent_id: string
  concurrency_limit: number | null // the limit in force, as the agent last reported it
  concurrency_override: number | null
  restart: RestartRequest | null
}

/** Who paused a Capability, when and why. */
export interface CapabilityPause {
  at: string
  fingerprint: string | null
  note: string | null
}

/** GET /v1/admin/capabilities */
export interface Capability {
  capability: string
  description: string | null
  workers: Record<AgentStatus, number>
  in_flight: number
  concurrency: number
  queue_depth: number | null // null: Prometheus is not configured on the Gateway
  paused?: CapabilityPause | null // absent from a Gateway older than Phase E
}

export type PoolPhase = 'stable' | 'growing' | 'draining' | 'restarting' | 'failed'

/** What an Operator may set on a Worker pool: `replicas`, or the two bounds when KEDA scales it. Null: the Helm values. */
export interface PoolSettings {
  replicas?: number | null
  min_replicas?: number | null
  max_replicas?: number | null
  concurrency_limit?: number | null
}

export interface PoolRestart {
  requested_at: string | null
  done: number | null
  total: number | null
  current: string | null
}

/** GET /v1/admin/pools/{name}; `observed` is null until the controller's first pass over the pool. */
export interface WorkerPool {
  name: string
  capabilities: string[]
  mode: 'replicas' | 'keda'
  version: number
  default: PoolSettings
  desired: PoolSettings
  observed: {
    phase: PoolPhase
    replicas: number | null
    ready: number | null
    min_replicas: number | null
    max_replicas: number | null
    error: string | null
    at: string | null
    restart: PoolRestart | null
  } | null
  members: { agent_id: string; status: AgentStatus; in_flight: number; concurrency_limit: number | null }[]
}

/** GET /v1/admin/pools; `controller` is null when no `das controller` runs (always so on Compose). */
export interface WorkerPools {
  controller: string | null
  max_replicas: number | null
  pools: WorkerPool[]
}

/** GET /v1/admin/metrics?name= */
export interface MetricSeries {
  name: string
  series: { labels: Record<string, string>; value: number | null }[]
}

/** One frame of the Live feed (GET /v1/admin/events). */
export interface LiveEvent {
  event_id: string
  request_id: string
  tenant: string
  type: string
  capabilities: string[] | null
  data: Record<string, unknown>
}

export const DLQ_STATUSES = ['Pending', 'Replayed', 'Discarded'] as const
export type DlqStatus = (typeof DLQ_STATUSES)[number]
export const DLQ_REASONS = ['retries_exhausted', 'delivery_limit', 'malformed'] as const

export interface DeadLetter {
  dead_letter_id: string
  reason: (typeof DLQ_REASONS)[number]
  status: DlqStatus
  request_id: string | null
  job_id: string | null
  attempt: number | null
  capabilities: string[] | null
  last_error: string | null
  dead_lettered_at: string
  status_changed_at: string | null
  discarded_at: string | null
}

export interface DeadLetterDetail extends DeadLetter {
  message?: unknown
  raw_b64?: string
  truncated?: boolean
  request_status: string | null
  job_state: string | null
  job_attempt: number | null
  request_exists: boolean | null
}

export interface UsageModel {
  provider: string
  model: string
  input_tokens: number
  output_tokens: number
  total_tokens: number
  estimated_cost: { amount?: string } | string | number | null
}

export interface UsageDay {
  date: string
  requests: { submitted: number; finished: Record<string, number> }
  models: UsageModel[]
}

export interface UsageReport {
  tenant: string
  from: string
  to: string
  days: UsageDay[]
  totals: {
    requests: { submitted: number; finished: Record<string, number> }
    input_tokens: number
    output_tokens: number
    total_tokens: number
    estimated_cost: Money | null
  }
}

export interface Health {
  overall: string
  redis?: string
  http: number
}

/** What the signed-in key may do, probed once after sign-in. */
export interface Capabilities {
  operator: boolean
  admin: boolean
  tenants: string[]
}

/** One stored Admin_API call (GET /v1/admin/audit, Console v2 Phase D1). */
export interface AuditEntry {
  id: string
  at: string
  action: string
  target: string | null
  http_status: number
  error_code: string | null
  key_fingerprint: string | null
  tenant: string | null
  operator: boolean | null
}

export interface AuditPage {
  items: AuditEntry[]
  next_cursor: string | null
}

// ---- Config_Store (Console v2 Phase D2/D4)

export type FieldMode = 'hot' | 'restart'
export type ConfigScope = 'global' | 'role:gateway' | 'role:manager' | 'role:worker'

/** GET /v1/admin/config/schema: the Agent_Config JSON Schema and the storable paths with their Field_Mode. */
export interface ConfigSchema {
  scopes: ConfigScope[]
  keep: number
  storable: Record<string, FieldMode>
  schema: JsonSchema
}

export interface JsonSchema {
  type?: string | string[]
  properties?: Record<string, JsonSchema>
  additionalProperties?: boolean | JsonSchema
  patternProperties?: Record<string, JsonSchema>
  items?: JsonSchema
  anyOf?: JsonSchema[]
  $ref?: string
  $defs?: Record<string, JsonSchema>
  enum?: unknown[]
  const?: unknown
  default?: unknown
  minimum?: number
  maximum?: number
  exclusiveMinimum?: number
  exclusiveMaximum?: number
  description?: string
  title?: string
}

export type ConfigDocument = Record<string, unknown>

/** GET /v1/admin/config/{scope}. */
export interface ConfigVersionView {
  scope: ConfigScope
  version: number
  active: number
  document: ConfigDocument
}

export interface ConfigHistoryItem {
  version: number
  parent: number
  at: string
  action: 'put' | 'rollback'
  fingerprint: string | null
  note: string | null
  from_version: number | null
}

export interface ConfigHistory {
  scope: ConfigScope
  active: number
  items: ConfigHistoryItem[]
}

export type FieldSource = 'env' | 'redis' | 'file' | 'default'

export interface EffectiveField {
  path: string
  value: unknown
  source: FieldSource
  mode: FieldMode | null
}

/** GET /v1/admin/agents/{id}/config: what one agent runs with. */
export interface AgentConfigReport {
  agent_id: string
  role: string
  config_versions: Partial<Record<ConfigScope, number>>
  pending_restart: string[]
  fields: EffectiveField[]
  /** Seconds since the agent last checked the Config_Store (GET /v1/admin/config/agents only). */
  seen_seconds_ago?: number | null
}

// ---- tenants and keys (Console v2 Phase D3/D4)

export type TenantSource = 'default' | 'config' | 'store'

export interface TenantItem {
  id: string
  source: TenantSource
}

export interface TenantSettingsView {
  tenant: string
  source: TenantSource
  version: number | null
  document: ConfigDocument
}

export type KeyScope = 'submit' | 'read' | 'admin'
export type KeyState = 'active' | 'expired' | 'revoked'

export interface KeyItem {
  fingerprint: string
  tenant: string | null
  scopes: string[]
  operator: boolean
  source: 'config' | 'store'
  state: KeyState
  created_at?: string | null
  created_by?: string | null
  expires_at?: string | null
  revoked_at?: string | null
  revoked_by?: string | null
}

/** POST /v1/admin/keys and .../rotate: the only answer that carries the key itself. */
export interface IssuedKey extends KeyItem {
  key: string
}

// ---- Console v2 Phase F (das-quality Req 2, 4): the Quality page

/** A range query of `GET /v1/admin/metrics?name=&range=`: one value per day, `null` where Prometheus has none. */
export interface MetricRange {
  name: string
  range: string
  series: { labels: Record<string, string>; values: [string, number | null][] }[]
}

export interface EvalRunLabels {
  task_set: string
  mode: 'das' | 'single'
  commit?: string
  note?: string
}

/** An Eval_Run without its report (GET /v1/admin/eval-runs); a total an older report lacks is null. */
export interface EvalRunSummary {
  id: string
  labels: EvalRunLabels
  recorded_at: string
  bytes: number
  tasks: number | null
  graded: number | null
  answer_failures: number | null
  judge_failures: number | null
  mean_score: number | null
  mean_score_by_kind: Record<string, number | null> | null
  total_tokens: number | null
  mean_llm_calls: number | null
  p50_latency_ms: number | null
  p95_latency_ms: number | null
}

export interface EvalCheck {
  id: string
  weight: number
  score: number | null
  reason: string | null
}

/** One task of an Answer_Report (das-agent-collaboration Req 2.7). Text from the Judge is shown as plain text. */
export interface EvalTask {
  id: string
  kind: string
  status: string
  score: number | null
  checks?: EvalCheck[]
  string_failures?: string[]
  tokens?: { input?: number; output?: number; total?: number }
  llm_calls?: number
  latency_ms?: number | null
  error?: string | null
}

export interface EvalRun extends EvalRunSummary {
  report: { tasks: EvalTask[]; totals: Record<string, unknown> }
}
