// One table for the Live feed page and the Overview's short feed. The Live feed draws only the rows in view
// (das-quality Req 9.3): with 2,000 events kept, the page holds a few dozen row elements.
import { useVirtualizer } from '@tanstack/react-virtual'
import { useRef } from 'react'
import { Link } from 'react-router-dom'
import type { LiveEvent } from '../api/types'
import { shortId } from '../lib/format'
import { describe, eventTime, stateOf } from '../lib/live'
import DataTable, { type Column } from './DataTable'
import { EmptyState, StatusBadge } from './parts'

const EMPTY = 'No events yet. They appear here as Requests run.'
const ROW_PX = 41
const VIEW_PX = 560
const OVERSCAN = 10

function liveColumns(showTenant: boolean, compact: boolean): Column<LiveEvent>[] {
  return [
    { header: 'Time', cell: (e) => <span className="mono">{eventTime(e)}</span> },
    ...(showTenant ? [{ header: 'Tenant', cell: (e: LiveEvent) => e.tenant }] : []),
    { header: 'Request', cell: (e) => <Link className="mono" to={`/requests/${encodeURIComponent(e.request_id)}`}>{shortId(e.request_id)}</Link> },
    { header: 'Event', cell: (e) => <span className="mono">{e.type}</span> },
    { header: 'Detail', cell: (e) => <span className="mono">{describe(e)}</span> },
    ...(compact ? [] : [{ header: 'Capabilities', cell: (e: LiveEvent) => (e.capabilities ?? []).join(', ') || '–' }]),
    ...(compact ? [] : [{ header: 'State', cell: (e: LiveEvent) => (stateOf(e) ? <StatusBadge status={stateOf(e)} /> : '–') }]),
  ]
}

export default function LiveTable({ rows, showTenant, compact = false }: { rows: LiveEvent[]; showTenant: boolean; compact?: boolean }) {
  return <DataTable rows={rows} rowKey={(e) => e.event_id} empty={EMPTY} columns={liveColumns(showTenant, compact)} />
}

/** The same table with a fixed-height scroll area; spacer rows keep the scroll height and the table semantics. */
export function VirtualLiveTable({ rows, showTenant }: { rows: LiveEvent[]; showTenant: boolean }) {
  const scroller = useRef<HTMLDivElement>(null)
  const columns = liveColumns(showTenant, false)
  // eslint-disable-next-line react-hooks/incompatible-library -- the virtualizer's functions are read during render only
  const virtual = useVirtualizer({
    count: rows.length, getScrollElement: () => scroller.current, estimateSize: () => ROW_PX, overscan: OVERSCAN,
    initialRect: { width: 0, height: VIEW_PX }, getItemKey: (i) => rows[i].event_id,
  })
  if (!rows.length) return <EmptyState text={EMPTY} />
  const items = virtual.getVirtualItems()
  const before = items.length ? items[0].start : 0
  const after = items.length ? virtual.getTotalSize() - items[items.length - 1].end : 0
  return (
    <div ref={scroller} className="live-scroll" style={{ maxHeight: VIEW_PX, overflowY: 'auto' }} tabIndex={0} role="region" aria-label="The feed, newest first">
      <table className="table align-middle mb-0">
        <thead className="sticky-top"><tr>{columns.map((c) => <th key={c.header} scope="col">{c.header}</th>)}</tr></thead>
        <tbody>
          {before > 0 && <tr aria-hidden="true" style={{ height: before }} />}
          {items.map((item) => (
            <tr key={item.key} style={{ height: ROW_PX }}>
              {columns.map((c) => <td key={c.header}>{c.cell(rows[item.index])}</td>)}
            </tr>
          ))}
          {after > 0 && <tr aria-hidden="true" style={{ height: after }} />}
        </tbody>
      </table>
    </div>
  )
}
