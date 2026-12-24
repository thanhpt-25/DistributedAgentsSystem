// Capabilities: for each capability the workers advertise, its card, who serves it, how loaded they are and how much
// waits in its queue (story AG-4). Rates and latencies come from named Prometheus queries when the Gateway has one.
import { CAlert, CButton } from '@coreui/react'
import { useMemo, useState } from 'react'
import { useCapabilities, useMetric } from '../api/hooks'
import type { Capability } from '../api/types'
import { byCapability, fixed, percent } from '../lib/fleet'
import { num } from '../lib/format'
import DataTable from '../ui/DataTable'
import Load from '../ui/Load'
import { ErrorAlert, PageHeader, RelTime, Section, StatusBadge } from '../ui/parts'
import { PauseModal } from './PauseModal'

function Coverage({ c }: { c: Capability }) {
  const up = c.workers.Available ?? 0
  if (up === 0) return <StatusBadge status="no worker" tone="danger" />
  return <span>{up} up{c.workers.Draining ? ` · ${c.workers.Draining} draining` : ''}{c.workers.Unavailable ? ` · ${c.workers.Unavailable} down` : ''}</span>
}

/** Who paused it, when and why (das-fleet-control Req 5.2). */
function PauseInfo({ c }: { c: Capability }) {
  if (!c.paused) return null
  return (
    <div className="small text-body-secondary">
      <StatusBadge status="paused" tone="warning" /> <RelTime iso={c.paused.at} /> by <span className="mono">{c.paused.fingerprint ?? 'unknown'}</span>
      {c.paused.note && <>: {c.paused.note}</>}
    </div>
  )
}

interface Rates {
  perMin: Map<string, number | null>
  p95: Map<string, number | null>
  errors: Map<string, number | null>
}

function CapabilityTable({ rows, rates, onControl }: { rows: Capability[]; rates: Rates; onControl: (c: Capability) => void }) {
  return (
    <DataTable
      rows={rows}
      rowKey={(c) => c.capability}
      empty="No worker advertises a capability."
      columns={[
        { header: 'Capability', cell: (c) => <><span className="mono">{c.capability}</span><PauseInfo c={c} /></> },
        { header: 'Description', cell: (c) => c.description ?? <span className="text-body-secondary">no card</span> },
        { header: 'Workers', cell: (c) => <Coverage c={c} /> },
        { header: 'Load', cell: (c) => <Load inFlight={c.in_flight} limit={c.concurrency} /> },
        { header: 'Queued', numeric: true, cell: (c) => num(c.queue_depth) },
        { header: 'Jobs/min', numeric: true, cell: (c) => fixed(rates.perMin.get(c.capability), 1) },
        { header: 'p95', numeric: true, cell: (c) => fixed(rates.p95.get(c.capability), 1, ' s') },
        { header: 'Errors 1h', numeric: true, cell: (c) => percent(rates.errors.get(c.capability)) },
        {
          header: '',
          cell: (c) => (
            <CButton size="sm" color={c.paused ? 'secondary' : 'warning'} variant="outline" aria-label={`${c.paused ? 'Resume' : 'Pause'} ${c.capability}`} onClick={() => onControl(c)}>
              {c.paused ? 'Resume' : 'Pause'}
            </CButton>
          ),
        },
      ]}
    />
  )
}

export default function Capabilities() {
  const catalog = useCapabilities()
  const [control, setControl] = useState<Capability | null>(null)
  const perMin = useMetric('capability_jobs_per_minute')
  const p95 = useMetric('capability_p95_seconds')
  const errors = useMetric('capability_error_ratio')
  const rates = useMemo(
    () => ({ perMin: byCapability(perMin.data), p95: byCapability(p95.data), errors: byCapability(errors.data) }),
    [perMin.data, p95.data, errors.data],
  )
  const rows = catalog.data?.capabilities ?? []
  const missing = rows.filter((c) => (c.workers.Available ?? 0) === 0)
  return (
    <>
      <PageHeader title="Capabilities" />
      {catalog.isError && <ErrorAlert error={catalog.error} />}
      {missing.length > 0 && (
        <CAlert color="danger">No available worker for {missing.map((c) => c.capability).join(', ')}: their Jobs wait.</CAlert>
      )}
      {perMin.isError && (
        <CAlert color="info" className="small">Rates and latencies need Prometheus: set <span className="mono">gateway.prometheus_url</span> on the Gateway.</CAlert>
      )}
      <Section title="Capability catalog" flush>
        <CapabilityTable rows={rows} rates={rates} onControl={setControl} />
      </Section>
      {control && <PauseModal target={control} onClose={() => setControl(null)} />}
    </>
  )
}
