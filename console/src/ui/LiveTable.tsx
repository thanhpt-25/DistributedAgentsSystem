// One table for the Live feed page and the Overview's short feed.
import { Link } from 'react-router-dom'
import type { LiveEvent } from '../api/types'
import { shortId } from '../lib/format'
import { describe, eventTime, stateOf } from '../lib/live'
import DataTable from './DataTable'
import { StatusBadge } from './parts'

export default function LiveTable({ rows, showTenant, compact = false }: { rows: LiveEvent[]; showTenant: boolean; compact?: boolean }) {
  return (
    <DataTable
      rows={rows}
      rowKey={(e) => e.event_id}
      empty="No events yet. They appear here as Requests run."
      columns={[
        { header: 'Time', cell: (e) => <span className="mono">{eventTime(e)}</span> },
        ...(showTenant ? [{ header: 'Tenant', cell: (e: LiveEvent) => e.tenant }] : []),
        { header: 'Request', cell: (e) => <Link className="mono" to={`/requests/${encodeURIComponent(e.request_id)}`}>{shortId(e.request_id)}</Link> },
        { header: 'Event', cell: (e) => <span className="mono">{e.type}</span> },
        { header: 'Detail', cell: (e) => <span className="mono">{describe(e)}</span> },
        ...(compact ? [] : [{ header: 'Capabilities', cell: (e: LiveEvent) => (e.capabilities ?? []).join(', ') || '–' }]),
        ...(compact ? [] : [{ header: 'State', cell: (e: LiveEvent) => (stateOf(e) ? <StatusBadge status={stateOf(e)} /> : '–') }]),
      ]}
    />
  )
}

