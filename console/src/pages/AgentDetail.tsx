// Agent detail: one agent's identity, load, capability cards and, for an Operator, the Jobs it ran (story AG-2).
import { CButton, CCol, CRow } from '@coreui/react'
import { useState } from 'react'
import { Link, useParams } from 'react-router-dom'
import { useAgent, useAgentJobs } from '../api/hooks'
import type { AgentDetail as AgentInfo, AgentJob, JobWindowStats } from '../api/types'
import { useAuth } from '../auth/AuthContext'
import { isStale } from '../lib/agents'
import { millis, percent } from '../lib/fleet'
import { num, shortId } from '../lib/format'
import DataTable from '../ui/DataTable'
import Load from '../ui/Load'
import { CenteredSpinner, ErrorAlert, KeyValue, PageHeader, RelTime, Section, StatCard, StatusBadge } from '../ui/parts'
import AgentControls from './AgentControls'
import { ControlModal, type Control } from './Agents'

const pct = percent
const ms = millis

function Identity({ agent }: { agent: AgentInfo }) {
  const stale = isStale(agent)
  return (
    <KeyValue
      rows={[
        ['Role', agent.role],
        ['Host', <span key="h" className="mono">{agent.host ?? '–'}</span>],
        ['Status', <span key="s"><StatusBadge status={agent.status} />{agent.drained && <> <StatusBadge status="drained" tone="secondary" /></>}</span>],
        ['Heartbeat', <span key="hb" className={stale ? 'text-danger' : undefined}><RelTime iso={agent.last_heartbeat} />{stale ? ' (late)' : ''}</span>],
        ['Load', <Load key="l" inFlight={agent.in_flight} limit={agent.concurrency_limit} />],
      ]}
    />
  )
}

function Cards({ agent }: { agent: AgentInfo }) {
  const rows = agent.capabilities.map((cap) => ({ cap, text: agent.capability_descriptions[cap] ?? null }))
  return (
    <DataTable
      rows={rows}
      rowKey={(r) => r.cap}
      empty="This agent advertises no capability."
      columns={[
        { header: 'Capability', cell: (r) => <span className="mono">{r.cap}</span> },
        { header: 'Card', cell: (r) => r.text ?? <span className="text-body-secondary">no card</span> },
      ]}
    />
  )
}

function WindowTiles({ label, s }: { label: string; s: JobWindowStats }) {
  return (
    <>
      <CCol sm={6} xl={3}><StatCard label={`Jobs, ${label}`} value={num(s.jobs)} sub={`${num(s.failed)} not succeeded`} tone="info" /></CCol>
      <CCol sm={6} xl={3}><StatCard label={`Error rate, ${label}`} value={pct(s.error_rate)} sub={`p95 ${ms(s.p95_ms)}`} tone={s.failed ? 'warning' : 'success'} /></CCol>
    </>
  )
}

function JobsTable({ jobs }: { jobs: AgentJob[] }) {
  return (
    <DataTable
      rows={jobs}
      rowKey={(j) => `${j.request_id}/${j.job_id}/${j.attempt}`}
      empty="No Job results recorded for this agent yet."
      columns={[
        { header: 'Request', cell: (j) => <Link className="mono" to={`/requests/${encodeURIComponent(j.request_id)}`}>{shortId(j.request_id)}</Link> },
        { header: 'Job', cell: (j) => <span className="mono">{j.job_id} #{j.attempt}</span> },
        { header: 'Capability', cell: (j) => (j.capabilities ?? []).join(', ') || '–' },
        { header: 'Result', cell: (j) => <span title={j.error ?? undefined}><StatusBadge status={j.status} /></span> },
        { header: 'Duration', numeric: true, cell: (j) => ms(j.duration_ms) },
        { header: 'Tokens', numeric: true, cell: (j) => num(j.total_tokens) },
        { header: 'At', cell: (j) => <RelTime iso={j.at} /> },
      ]}
    />
  )
}

function History({ id }: { id: string }) {
  const jobs = useAgentJobs(id)
  if (jobs.isError) return <ErrorAlert error={jobs.error} />
  if (!jobs.data) return <CenteredSpinner />
  return (
    <>
      <CRow className="g-3 mb-3">
        <WindowTiles label="1h" s={jobs.data.stats['1h']} />
        <WindowTiles label="24h" s={jobs.data.stats['24h']} />
      </CRow>
      <Section title={`Recent Jobs (statistics over the newest ${num(jobs.data.indexed)} results)`} flush>
        <JobsTable jobs={jobs.data.jobs} />
      </Section>
    </>
  )
}

function DrainButton({ agent, onControl }: { agent: AgentInfo; onControl: (c: Control) => void }) {
  if (!agent.agent_id || agent.role === 'gateway' || agent.status === 'Unavailable') return null
  const command = agent.status === 'Draining' ? 'undrain' : 'drain'
  return (
    <CButton size="sm" color={command === 'drain' ? 'danger' : 'secondary'} variant="outline" onClick={() => onControl({ agent: { ...agent, agent_id: agent.agent_id as string }, command })}>
      {command === 'drain' ? 'Drain' : 'Undrain'}
    </CButton>
  )
}

export default function AgentDetail() {
  const { id = '' } = useParams()
  const { caps } = useAuth()
  const agent = useAgent(id)
  const [control, setControl] = useState<Control | null>(null)
  if (agent.isError) return <><PageHeader title={`Agent ${id}`} /><ErrorAlert error={agent.error} /></>
  if (!agent.data) return <CenteredSpinner />
  const a = agent.data
  return (
    <>
      <PageHeader title={`Agent ${id}`} actions={caps.operator ? <DrainButton agent={a} onControl={setControl} /> : null} />
      <CRow className="g-3 mb-3">
        <CCol lg={5}>
          <Section title="Agent"><Identity agent={a} /></Section>
          {caps.operator && a.role !== 'gateway' && <AgentControls id={id} agent={a} />}
        </CCol>
        <CCol lg={7}><Section title="Capabilities" flush><Cards agent={a} /></Section></CCol>
      </CRow>
      {caps.operator ? <History id={id} /> : <p className="text-body-secondary small">The Jobs this agent ran are shown to Operator keys.</p>}
      {control && <ControlModal control={control} onClose={() => setControl(null)} />}
    </>
  )
}
