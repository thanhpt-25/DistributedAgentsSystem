// Server state for every page: React Query owns caching and polling, so no view runs its own timer.
import { useInfiniteQuery, useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useEffect, useMemo, useRef, useState } from 'react'
import { useAuth } from '../auth/AuthContext'
import { useToast } from '../ui/Providers'
import { api, errorMessage, fetchHealth, type Query } from './client'
import { followEvents, followStream, type StreamState } from './events'
import { appendCapped, LIVE_MAX, toLiveEvent } from '../lib/live'
import type { AuditFilters } from '../lib/audit'
import type {
  Agent, AgentConfigReport, AgentControls, AgentDetail, AgentJobs, AuditPage, Capability, ConfigDocument, ConfigHistory, ConfigSchema, ConfigScope, ConfigVersionView, IssuedKey, KeyItem, KeyScope, TenantItem, TenantSettingsView, DeadLetter, EvalRun, EvalRunSummary, LiveEvent, MetricRange, MetricSeries, DeadLetterDetail, DlqStatus, Page, RequestListItem, RequestStatus, RequestView, PoolSettings, RestartRequest, SubmitBody, UsageReport, WorkerPool, WorkerPools,
} from './types'

const POLL_MS = 5_000
const HEALTH_POLL_MS = 10_000
const USAGE_POLL_MS = 30_000
const DLQ_PAGE = 50
const FEED_MAX = 200
const REFRESH_DEBOUNCE_MS = 400

const toIso = (local: string): string | undefined => (local ? new Date(local).toISOString() : undefined)

/** `tenant=…` for an Operator who picked a tenant; empty for everyone else (their key already scopes them). */
export function useTenantQuery(): Query {
  const { caps, tenant } = useAuth()
  return useMemo(() => (caps.operator && tenant ? { tenant } : {}), [caps.operator, tenant])
}

export const useHealth = () =>
  useQuery({ queryKey: ['health'], queryFn: ({ signal }) => fetchHealth(signal), refetchInterval: HEALTH_POLL_MS })

export const useAgents = () =>
  useQuery({ queryKey: ['agents'], queryFn: ({ signal }) => api<Agent[]>('/v1/agents', { signal }), refetchInterval: POLL_MS })

// ---- requests

export interface RequestFilters {
  status: RequestStatus[]
  after: string
  before: string
  limit: number
}

export function useRequestList(filters: RequestFilters, autoRefresh: boolean) {
  const tenant = useTenantQuery()
  return useInfiniteQuery({
    queryKey: ['requests', 'list', filters, tenant],
    initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam, signal }) =>
      api<Page<RequestListItem>>('/v1/requests', {
        signal,
        query: {
          status: filters.status.join(',') || undefined,
          created_after: toIso(filters.after),
          created_before: toIso(filters.before),
          limit: filters.limit,
          cursor: pageParam,
          ...tenant,
        },
      }),
    getNextPageParam: (last) => last.next_cursor,
    refetchInterval: autoRefresh ? POLL_MS : false,
  })
}

/** One page of requests, for the overview's counts and recent list. */
export function useRequestPage(status: RequestStatus | undefined, limit: number) {
  const tenant = useTenantQuery()
  return useQuery({
    queryKey: ['requests', 'page', status, limit, tenant],
    queryFn: ({ signal }) => api<Page<RequestListItem>>('/v1/requests', { signal, query: { status, limit, ...tenant } }),
    refetchInterval: POLL_MS,
  })
}

export const useRequest = (id: string) =>
  useQuery({
    queryKey: ['request', id],
    queryFn: ({ signal }) => api<RequestView>(`/v1/requests/${encodeURIComponent(id)}?detail=true`, { signal }),
    refetchInterval: POLL_MS,
  })

export function useSubmitRequest() {
  const queryClient = useQueryClient()
  const toast = useToast()
  return useMutation({
    mutationFn: (v: { body: SubmitBody; idempotencyKey: string }) =>
      api<{ request_id: string }>('/v1/requests', { method: 'POST', body: v.body, headers: { 'Idempotency-Key': v.idempotencyKey } }),
    onSuccess: () => {
      toast.success('Request submitted')
      void queryClient.invalidateQueries({ queryKey: ['requests'] })
    },
  })
}

export function useCancelRequest(id: string) {
  const queryClient = useQueryClient()
  const toast = useToast()
  return useMutation({
    mutationFn: () => api(`/v1/requests/${encodeURIComponent(id)}/cancel`, { method: 'POST' }),
    onSuccess: () => {
      toast.success('Request cancelled')
      void queryClient.invalidateQueries({ queryKey: ['request', id] })
      void queryClient.invalidateQueries({ queryKey: ['requests'] })
    },
    onError: (e) => toast.error(errorMessage(e)),
  })
}

export interface FeedEvent {
  key: string
  event: string
  text: string
}

const FINISHED = new Set<RequestStatus>(['Completed', 'Failed', 'Cancelled'])

/**
 * Live Event_Stream of one Request; each event also refreshes the Request after a short debounce. `status` is the
 * Request's latest known status: the stream ends on its own once a Request is finished, and when a replay reopens it
 * the feed follows it again.
 */
export function useEventFeed(requestId: string, status?: RequestStatus) {
  const queryClient = useQueryClient()
  const [events, setEvents] = useState<FeedEvent[]>([])
  const [state, setState] = useState<StreamState>('connecting')
  const [reopened, setReopened] = useState(0)
  const wasFinished = useRef(false)
  useEffect(() => {
    if (status === undefined) return
    const finished = FINISHED.has(status)
    if (wasFinished.current && !finished) setReopened((n) => n + 1)
    wasFinished.current = finished
  }, [status])
  useEffect(() => {
    const controller = new AbortController()
    let timer: number | undefined
    void followEvents(requestId, {
      signal: controller.signal,
      onState: setState,
      onEvent: (frame) => {
        const text = typeof frame.data === 'string' ? frame.data : JSON.stringify(frame.data)
        setEvents((prev) => [...prev, { key: `${frame.id}#${prev.length}`, event: frame.event, text }].slice(-FEED_MAX))
        window.clearTimeout(timer)
        timer = window.setTimeout(() => void queryClient.invalidateQueries({ queryKey: ['request', requestId] }), REFRESH_DEBOUNCE_MS)
      },
    })
    return () => {
      controller.abort()
      window.clearTimeout(timer)
      setEvents([]) // a new request, or a reopened one, starts with an empty feed
    }
  }, [requestId, queryClient, reopened])
  return { events, state }
}

// ---- dead letters (admin scope)

export interface DlqFilters {
  status: DlqStatus
  reason: string
  request_id: string
  capability: string
}

export function useDlqList(filters: DlqFilters) {
  const tenant = useTenantQuery()
  return useInfiniteQuery({
    queryKey: ['dlq', 'list', filters, tenant],
    initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam, signal }) =>
      api<Page<DeadLetter>>('/v1/admin/dlq', { signal, query: { ...filters, limit: DLQ_PAGE, cursor: pageParam, ...tenant } }),
    getNextPageParam: (last) => last.next_cursor,
    refetchInterval: POLL_MS,
  })
}

/** Pending records for the overview tile; quiet when the key cannot read the DLQ. */
export function useDlqPending() {
  const { caps } = useAuth()
  const tenant = useTenantQuery()
  return useQuery({
    queryKey: ['dlq', 'pending', tenant],
    queryFn: ({ signal }) => api<Page<DeadLetter>>('/v1/admin/dlq', { signal, query: { status: 'Pending', limit: 100, ...tenant } }),
    enabled: caps.admin,
    retry: false,
    refetchInterval: POLL_MS,
  })
}

export const useDlqItem = (id: string) =>
  useQuery({
    queryKey: ['dlq', 'item', id],
    queryFn: ({ signal }) => api<DeadLetterDetail>(`/v1/admin/dlq/${encodeURIComponent(id)}`, { signal }),
    refetchInterval: POLL_MS * 2,
  })

export function useDlqAction(kind: 'replay' | 'discard') {
  const queryClient = useQueryClient()
  const toast = useToast()
  return useMutation({
    mutationFn: (deadLetterId: string) =>
      api<{ job_id?: string; attempt?: number }>(`/v1/admin/dlq/${encodeURIComponent(deadLetterId)}/${kind}`, { method: 'POST' }),
    onSuccess: (r) => {
      toast.success(kind === 'replay' ? `Replayed: job ${r.job_id}, attempt ${r.attempt}` : 'Discarded')
      void queryClient.invalidateQueries({ queryKey: ['dlq'] })
      void queryClient.invalidateQueries({ queryKey: ['requests'] })
    },
    onError: (e) => toast.error(errorMessage(e)),
  })
}

// ---- agents

export function useAgentControl() {
  const queryClient = useQueryClient()
  const toast = useToast()
  return useMutation({
    mutationFn: (v: { agentId: string; command: 'drain' | 'undrain'; releaseLeases: boolean }) =>
      api<{ status: string }>(`/v1/admin/agents/${encodeURIComponent(v.agentId)}/${v.command}`, {
        method: 'POST',
        body: v.command === 'drain' ? { release_leases: v.releaseLeases } : undefined,
      }),
    onSuccess: (r, v) => {
      toast.success(`${v.command} accepted: now ${r.status}`)
      void queryClient.invalidateQueries({ queryKey: ['agents'] })
    },
    onError: (e) => toast.error(errorMessage(e)),
  })
}

// ---- fleet (Console v2 Phase B)

export const useAgent = (id: string) =>
  useQuery({
    queryKey: ['agents', id],
    queryFn: ({ signal }) => api<AgentDetail>(`/v1/agents/${encodeURIComponent(id)}`, { signal }),
    refetchInterval: POLL_MS,
  })

/** The agent's newest Job results and their 1 h / 24 h statistics; Operators only. */
export function useAgentJobs(id: string) {
  const { caps } = useAuth()
  return useQuery({
    queryKey: ['agents', id, 'jobs'],
    queryFn: ({ signal }) => api<AgentJobs>(`/v1/admin/agents/${encodeURIComponent(id)}/jobs`, { signal }),
    enabled: caps.operator,
    refetchInterval: POLL_MS,
  })
}

export function useCapabilities() {
  const { caps } = useAuth()
  return useQuery({
    queryKey: ['capabilities'],
    queryFn: ({ signal }) => api<{ capabilities: Capability[] }>('/v1/admin/capabilities', { signal }),
    enabled: caps.operator,
    refetchInterval: POLL_MS,
  })
}

// ---- Worker pools (Console v2 Phase E2, das-fleet-control Req 7 to 10); Operators only

export const usePools = () =>
  useQuery({
    queryKey: ['pools'],
    queryFn: ({ signal }) => api<WorkerPools>('/v1/admin/pools', { signal }),
    refetchInterval: POLL_MS,
  })

/** A field left out keeps its value; `null` returns it to the Helm values. */
export function useChangePool(name: string) {
  const queryClient = useQueryClient()
  const toast = useToast()
  return useMutation({
    mutationFn: (v: { version: number; settings: PoolSettings }) =>
      api<WorkerPool>(`/v1/admin/pools/${encodeURIComponent(name)}`, { method: 'PUT', headers: { 'If-Match': `"${v.version}"` }, body: v.settings }),
    onSuccess: () => toast.success(`Change to pool ${name} requested`),
    onError: (e) => toast.error(errorMessage(e)),
    onSettled: () => void queryClient.invalidateQueries({ queryKey: ['pools'] }),
  })
}

export function useRestartPool(name: string) {
  const queryClient = useQueryClient()
  const toast = useToast()
  return useMutation({
    mutationFn: () => api<WorkerPool>(`/v1/admin/pools/${encodeURIComponent(name)}/restart`, { method: 'POST' }),
    onSuccess: () => toast.success(`Rolling restart of pool ${name} requested`),
    onError: (e) => toast.error(errorMessage(e)),
    onSettled: () => void queryClient.invalidateQueries({ queryKey: ['pools'] }),
  })
}

// ---- fleet control (Console v2 Phase E1, das-fleet-control Req 5); Operators only

export function useAgentControls(id: string) {
  const { caps } = useAuth()
  return useQuery({
    queryKey: ['agents', id, 'controls'],
    queryFn: ({ signal }) => api<AgentControls>(`/v1/admin/agents/${encodeURIComponent(id)}/controls`, { signal }),
    enabled: caps.operator,
    refetchInterval: POLL_MS,
  })
}

/** `null` removes the override: the agent returns to its configured limit. */
export function useSetConcurrency(id: string) {
  const queryClient = useQueryClient()
  const toast = useToast()
  return useMutation({
    mutationFn: (limit: number | null) =>
      api<AgentControls>(`/v1/admin/agents/${encodeURIComponent(id)}/concurrency`, { method: 'PUT', body: { concurrency_limit: limit } }),
    onSuccess: (_, limit) => {
      toast.success(limit === null ? 'Returning to the configured limit' : `Concurrency limit ${limit} requested`)
      void queryClient.invalidateQueries({ queryKey: ['agents'] })
    },
    onError: (e) => toast.error(errorMessage(e)),
  })
}

export function useRestartAgent(id: string) {
  const queryClient = useQueryClient()
  const toast = useToast()
  return useMutation({
    mutationFn: (timeoutSeconds: number) =>
      api<{ restart: RestartRequest }>(`/v1/admin/agents/${encodeURIComponent(id)}/restart`, { method: 'POST', body: { timeout_seconds: timeoutSeconds } }),
    onSuccess: () => {
      toast.success('Restart requested')
      void queryClient.invalidateQueries({ queryKey: ['agents'] })
    },
    onError: (e) => toast.error(errorMessage(e)),
  })
}

export function usePauseCapability() {
  const queryClient = useQueryClient()
  const toast = useToast()
  return useMutation({
    mutationFn: (v: { capability: string; command: 'pause' | 'resume'; note?: string }) =>
      api<{ capability: string }>(`/v1/admin/capabilities/${encodeURIComponent(v.capability)}/${v.command}`, {
        method: 'POST',
        body: v.note ? { note: v.note } : undefined,
      }),
    onSuccess: (_, v) => {
      toast.success(`${v.capability} ${v.command === 'pause' ? 'paused' : 'resumed'}`)
      void queryClient.invalidateQueries({ queryKey: ['capabilities'] })
    },
    onError: (e) => toast.error(errorMessage(e)),
  })
}

/** A named Prometheus query through the Gateway; quiet (no retry) when the Gateway has no Prometheus. */
export function useMetric(name: string) {
  const { caps } = useAuth()
  return useQuery({
    queryKey: ['metrics', name],
    queryFn: ({ signal }) => api<MetricSeries>('/v1/admin/metrics', { signal, query: { name } }),
    enabled: caps.operator,
    retry: false,
    refetchInterval: POLL_MS * 3,
  })
}

/** A named query over 7 or 30 days, one point per day (das-quality Req 2). */
export function useMetricRange(name: string, range: string) {
  const { caps } = useAuth()
  return useQuery({
    queryKey: ['metrics', name, range],
    queryFn: ({ signal }) => api<MetricRange>('/v1/admin/metrics', { signal, query: { name, range } }),
    enabled: caps.operator,
    retry: false,
    refetchInterval: POLL_MS * 12,
  })
}

// ---- eval runs (Console v2 Phase F2/F3, das-quality Req 4): at most 200 are kept, so one call reads them all

export function useEvalRuns() {
  const { caps } = useAuth()
  return useQuery({
    queryKey: ['eval-runs'],
    queryFn: ({ signal }) => api<{ runs: EvalRunSummary[] }>('/v1/admin/eval-runs', { signal, query: { limit: 200 } }),
    enabled: caps.operator,
    refetchInterval: POLL_MS * 12,
  })
}

export function useEvalRun(id: string | null) {
  return useQuery({
    queryKey: ['eval-run', id],
    queryFn: ({ signal }) => api<EvalRun>(`/v1/admin/eval-runs/${encodeURIComponent(id ?? '')}`, { signal }),
    enabled: !!id,
    staleTime: Infinity, // a stored run never changes
  })
}

export function useDeleteEvalRun() {
  const queryClient = useQueryClient()
  const toast = useToast()
  return useMutation({
    mutationFn: (id: string) => api(`/v1/admin/eval-runs/${encodeURIComponent(id)}`, { method: 'DELETE' }),
    onSuccess: () => {
      toast.success('Eval run deleted')
      void queryClient.invalidateQueries({ queryKey: ['eval-runs'] })
    },
    onError: (e) => toast.error(errorMessage(e)),
  })
}

const LIVE_FLUSH_MS = 250

/**
 * The Live feed: every Request's events, for an admin (own tenant) or an Operator (the picked tenant, or all).
 * Frames are gathered and flushed every 250 ms so a busy system does not re-render per event; `paused` keeps the
 * connection but stops adding rows (they are counted in `missed` instead).
 */
export function useLiveFeed({ enabled, paused, backlog = 200 }: { enabled: boolean; paused: boolean; backlog?: number }) {
  const tenant = useTenantQuery()
  const [events, setEvents] = useState<LiveEvent[]>([])
  const [state, setState] = useState<StreamState>('connecting')
  const [missed, setMissed] = useState(0)
  const pausedRef = useRef(paused)
  useEffect(() => {
    pausedRef.current = paused
  }, [paused])
  useEffect(() => {
    if (!enabled) return
    const controller = new AbortController()
    let pending: LiveEvent[] = []
    const timer = window.setInterval(() => {
      if (!pausedRef.current) setMissed(0) // resumed: what was skipped is no longer news
      if (pending.length === 0) return
      const batch = pending
      pending = []
      if (pausedRef.current) setMissed((n) => n + batch.length)
      else setEvents((prev) => appendCapped(prev, batch, LIVE_MAX))
    }, LIVE_FLUSH_MS)
    const query = new URLSearchParams({ backlog: String(backlog), ...(tenant.tenant ? { tenant: String(tenant.tenant) } : {}) })
    void followStream(`/v1/admin/events?${query.toString()}`, {
      signal: controller.signal,
      onState: setState,
      onEvent: (frame) => {
        const e = toLiveEvent(frame)
        if (e) pending.push(e)
      },
    })
    return () => {
      controller.abort()
      window.clearInterval(timer)
      setEvents([]) // another tenant starts from its own backlog
    }
  }, [enabled, backlog, tenant])
  return { events, state, missed }
}

// ---- usage

export function useUsage(range: { from: string; to: string }) {
  const { caps } = useAuth()
  const tenant = useTenantQuery()
  return useQuery({
    queryKey: ['usage', range, caps.operator, tenant],
    queryFn: async ({ signal }): Promise<UsageReport[]> => {
      if (!caps.operator) return [await api<UsageReport>('/v1/usage', { signal, query: range })]
      const r = await api<UsageReport | { tenants: UsageReport[] }>('/v1/admin/usage', { signal, query: { ...range, ...tenant } })
      return 'tenants' in r ? r.tenants : [r]
    },
    refetchInterval: USAGE_POLL_MS,
  })
}

// ---- audit (Console v2 Phase D1)

const AUDIT_PAGE = 50

/** The Audit log, newest first; an Operator sees the tenant picked in the sidebar, or every tenant. */
export function useAudit(filters: AuditFilters) {
  const tenant = useTenantQuery()
  return useInfiniteQuery({
    queryKey: ['audit', filters, tenant],
    initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam, signal }) =>
      api<AuditPage>('/v1/admin/audit', {
        signal,
        query: {
          action: filters.action || undefined,
          status: filters.status || undefined,
          fingerprint: filters.fingerprint || undefined,
          target: filters.target || undefined,
          since: toIso(filters.since),
          until: toIso(filters.until),
          limit: AUDIT_PAGE,
          cursor: pageParam,
          ...tenant,
        },
      }),
    getNextPageParam: (last) => last.next_cursor ?? undefined,
    refetchInterval: POLL_MS,
  })
}

// ---- Config_Store (Console v2 Phase D4, das-config-store Req 10.1): Operators only

export const useConfigSchema = () =>
  useQuery({ queryKey: ['config', 'schema'], queryFn: ({ signal }) => api<ConfigSchema>('/v1/admin/config/schema', { signal }), staleTime: Infinity })

export const useConfigScope = (scope: ConfigScope) =>
  useQuery({
    queryKey: ['config', scope],
    queryFn: ({ signal }) => api<ConfigVersionView>(`/v1/admin/config/${scope}`, { signal }),
    refetchInterval: POLL_MS,
  })

export const useConfigHistory = (scope: ConfigScope) =>
  useQuery({
    queryKey: ['config', scope, 'history'],
    queryFn: ({ signal }) => api<ConfigHistory>(`/v1/admin/config/${scope}/history`, { signal }),
    refetchInterval: POLL_MS,
  })

/** Every agent's configuration report, Gateways included, with how long ago it last checked in. */
export const useAgentConfigs = () =>
  useQuery({
    queryKey: ['config', 'agents'],
    queryFn: async ({ signal }) => (await api<{ items: AgentConfigReport[] }>('/v1/admin/config/agents', { signal })).items,
    refetchInterval: POLL_MS,
  })

export function useSaveConfig(scope: ConfigScope) {
  const queryClient = useQueryClient()
  const toast = useToast()
  return useMutation({
    mutationFn: (v: { document: ConfigDocument; version: number; note: string }) =>
      api<{ scope: ConfigScope; version: number }>(`/v1/admin/config/${scope}`, {
        method: 'PUT',
        headers: { 'If-Match': `"${v.version}"` },
        body: { document: v.document, ...(v.note ? { note: v.note } : {}) },
      }),
    onSuccess: (r) => {
      toast.success(`Saved ${scope} as version ${r.version}`)
      void queryClient.invalidateQueries({ queryKey: ['config'] })
    },
  })
}

export function useRollbackConfig(scope: ConfigScope) {
  const queryClient = useQueryClient()
  const toast = useToast()
  return useMutation({
    mutationFn: (v: { version: number; active: number }) =>
      api<{ scope: ConfigScope; version: number }>(`/v1/admin/config/${scope}/rollback`, {
        method: 'POST',
        headers: { 'If-Match': `"${v.active}"` },
        body: { version: v.version, note: `rollback to version ${v.version}` },
      }),
    onSuccess: (r) => {
      toast.success(`Rolled back: version ${r.version} is active`)
      void queryClient.invalidateQueries({ queryKey: ['config'] })
    },
    onError: (e) => toast.error(errorMessage(e)),
  })
}

// ---- tenants and keys (Console v2 Phase D4, das-config-store Req 10.2)

export const useTenants = () =>
  useQuery({ queryKey: ['tenants'], queryFn: ({ signal }) => api<{ items: TenantItem[] }>('/v1/admin/tenants', { signal }) })

export const useTenantSettings = (tenant: string) =>
  useQuery({
    queryKey: ['tenants', tenant, 'settings'],
    enabled: tenant !== '',
    queryFn: ({ signal }) => api<TenantSettingsView>(`/v1/admin/tenants/${encodeURIComponent(tenant)}/settings`, { signal }),
  })

export function useCreateTenant() {
  const queryClient = useQueryClient()
  const toast = useToast()
  return useMutation({
    mutationFn: (v: { id: string; document?: ConfigDocument }) =>
      api<{ id: string; version: number }>('/v1/admin/tenants', { method: 'POST', body: v.document ? v : { id: v.id } }),
    onSuccess: (r) => {
      toast.success(`Tenant ${r.id} created`)
      void queryClient.invalidateQueries({ queryKey: ['tenants'] })
    },
  })
}

export function useSaveTenantSettings(tenant: string) {
  const queryClient = useQueryClient()
  const toast = useToast()
  return useMutation({
    mutationFn: (v: { document: ConfigDocument; version: number }) =>
      api<{ tenant: string; version: number }>(`/v1/admin/tenants/${encodeURIComponent(tenant)}/settings`, {
        method: 'PUT',
        headers: { 'If-Match': `"${v.version}"` },
        body: { document: v.document },
      }),
    onSuccess: (r) => {
      toast.success(`Settings of ${r.tenant} saved (version ${r.version})`)
      void queryClient.invalidateQueries({ queryKey: ['tenants', tenant] })
    },
  })
}

/** The keys of the tenant picked in the sidebar (an Operator), every tenant's, or the caller's own tenant's. */
export function useKeys() {
  const tenant = useTenantQuery()
  return useQuery({
    queryKey: ['keys', tenant],
    queryFn: ({ signal }) => api<{ tenant: string | null; items: KeyItem[] }>('/v1/admin/keys', { signal, query: tenant }),
    refetchInterval: POLL_MS,
  })
}

export function useIssueKey() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (v: { tenant?: string; scopes: KeyScope[]; expires_in_days?: number }) =>
      api<IssuedKey>('/v1/admin/keys', { method: 'POST', body: v }),
    onSuccess: () => void queryClient.invalidateQueries({ queryKey: ['keys'] }),
  })
}

export function useRotateKey() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (fingerprint: string) => api<IssuedKey>(`/v1/admin/keys/${fingerprint}/rotate`, { method: 'POST', body: {} }),
    onSuccess: () => void queryClient.invalidateQueries({ queryKey: ['keys'] }),
  })
}

export function useRevokeKey() {
  const queryClient = useQueryClient()
  const toast = useToast()
  return useMutation({
    mutationFn: (fingerprint: string) => api<KeyItem>(`/v1/admin/keys/${fingerprint}/revoke`, { method: 'POST' }),
    onSuccess: (r) => {
      toast.success(`Key ${r.fingerprint} revoked`)
      void queryClient.invalidateQueries({ queryKey: ['keys'] })
    },
    onError: (e) => toast.error(errorMessage(e)),
  })
}
