// Worker pools (Console v2 Phase E2, plan section 7.7): the Worker Deployments that `das controller` scales, how far each
// is from the size asked for, and its members. Kubernetes only: elsewhere no controller runs and the page says so.
import { CAlert, CButton } from '@coreui/react'
import { useState } from 'react'
import { Link } from 'react-router-dom'
import { usePools, useRestartPool } from '../api/hooks'
import type { WorkerPool } from '../api/types'
import { num } from '../lib/format'
import { desiredSize, isChanged, phaseOf } from '../lib/pools'
import DataTable from '../ui/DataTable'
import Load from '../ui/Load'
import { CenteredSpinner, ErrorAlert, PageHeader, RelTime, Section, StatusBadge } from '../ui/parts'
import { useConfirm } from '../ui/Providers'
import { PoolSizeModal } from './PoolModals'

function Phase({ pool }: { pool: WorkerPool }) {
  const { label, tone } = phaseOf(pool)
  return (
    <>
      <StatusBadge status={label} tone={tone} />
      {pool.observed?.error && <div className="small text-danger">{pool.observed.error}</div>}
    </>
  )
}

function Actions({ pool, onChange }: { pool: WorkerPool; onChange: () => void }) {
  const confirm = useConfirm()
  const restart = useRestartPool(pool.name)
  const running = pool.observed?.phase === 'restarting'
  const ask = async () => {
    const ok = await confirm({
      title: `Restart pool ${pool.name}?`,
      body: 'Its workers restart one at a time: each finishes the Jobs it holds, and the next one waits until it is back. A pool of one worker takes no Job meanwhile; they wait in the queue.',
      confirmLabel: 'Rolling restart',
      danger: true,
    })
    if (ok) restart.mutate()
  }
  return (
    <div className="d-flex flex-wrap gap-2">
      <CButton size="sm" color="secondary" variant="outline" aria-label={`Change ${pool.name}`} onClick={onChange}>Change</CButton>
      <CButton size="sm" color="danger" variant="outline" aria-label={`Rolling restart ${pool.name}`} disabled={running || restart.isPending} onClick={() => void ask()}>Rolling restart</CButton>
    </div>
  )
}

function PoolTable({ pools, onChange }: { pools: WorkerPool[]; onChange: (p: WorkerPool) => void }) {
  return (
    <DataTable
      rows={pools}
      rowKey={(p) => p.name}
      empty="The controller manages no pool."
      columns={[
        { header: 'Pool', cell: (p) => <><span className="mono">{p.name}</span>{isChanged(p) && <div className="small text-body-secondary">changed from the Helm values</div>}</> },
        { header: 'Capabilities', cell: (p) => <Link to="/capabilities" className="mono">{p.capabilities.join(', ')}</Link> },
        { header: 'Desired', numeric: true, cell: desiredSize },
        { header: 'Running', numeric: true, cell: (p) => num(p.observed?.replicas) },
        { header: 'Ready', numeric: true, cell: (p) => num(p.observed?.ready) },
        { header: 'Scaled by', cell: (p) => (p.mode === 'keda' ? 'KEDA, by queue' : 'Operator') },
        { header: 'Jobs at once', numeric: true, cell: (p) => p.desired.concurrency_limit ?? <span className="text-body-secondary">configured</span> },
        { header: 'Status', cell: (p) => <Phase pool={p} /> },
        { header: '', cell: (p) => <Actions pool={p} onChange={() => onChange(p)} /> },
      ]}
    />
  )
}

function Members({ pool }: { pool: WorkerPool }) {
  return (
    <Section title={`Workers of ${pool.name}`} flush>
      <DataTable
        rows={pool.members}
        rowKey={(m) => m.agent_id}
        empty="No worker of this pool has registered."
        columns={[
          { header: 'Worker', cell: (m) => <Link to={`/agents/${encodeURIComponent(m.agent_id)}`} className="mono">{m.agent_id}</Link> },
          { header: 'Status', cell: (m) => <StatusBadge status={m.status} /> },
          { header: 'Load', cell: (m) => <Load inFlight={m.in_flight} limit={m.concurrency_limit} /> },
        ]}
      />
    </Section>
  )
}

export default function Pools() {
  const query = usePools()
  const [changing, setChanging] = useState<string | null>(null)
  if (!query.data) return query.isError ? <ErrorAlert error={query.error} /> : <CenteredSpinner />
  const { controller, max_replicas, pools } = query.data
  const target = pools.find((p) => p.name === changing)
  const seen = pools.map((p) => p.observed?.at).find(Boolean)
  return (
    <>
      <PageHeader title="Worker pools" />
      {query.isError && <ErrorAlert error={query.error} />}
      {controller === null ? (
        <CAlert color="info">
          No <span className="mono">das controller</span> runs, so pools cannot be resized here. On Kubernetes, set <span className="mono">controller.enabled</span> in the Helm values. On Docker Compose,
          use <span className="mono">docker compose up --scale</span>; concurrency, restart and pause work from <Link to="/agents">Agents</Link> and <Link to="/capabilities">Capabilities</Link>.
        </CAlert>
      ) : (
        <>
          <Section title="Pools" flush><PoolTable pools={pools} onChange={(p) => setChanging(p.name)} /></Section>
          {pools.map((p) => <Members key={p.name} pool={p} />)}
          <p className="small text-body-secondary">Applied by <span className="mono">{controller}</span>{seen && <>, last pass <RelTime iso={seen} /></>}. At most {num(max_replicas)} workers per pool.</p>
        </>
      )}
      {target && <PoolSizeModal key={target.name} pool={target} maxReplicas={max_replicas ?? 1} onClose={() => setChanging(null)} />}
    </>
  )
}
