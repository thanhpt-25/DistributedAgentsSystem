// Audit log: every admin change and every refused admin call (Console v2 Phase D1, story AC-2). A tenant admin sees
// their own tenant; an Operator the tenant picked in the sidebar, or all of them. Filters live in the URL.
import { CFormInput, CFormSelect } from '@coreui/react'
import { useMemo } from 'react'
import { useSearchParams } from 'react-router-dom'
import { useAudit } from '../api/hooks'
import type { AuditEntry } from '../api/types'
import { useAuth } from '../auth/AuthContext'
import { actor, AUDIT_STATUSES, auditParams, parseAuditFilters, splitAction, statusTone, type AuditFilters } from '../lib/audit'
import DataTable from '../ui/DataTable'
import { CenteredSpinner, ErrorAlert, Field, FilterCard, ListFooter, PageHeader, RelTime, Section, StatusBadge } from '../ui/parts'

interface FiltersProps {
  filters: AuditFilters
  update: (patch: Partial<AuditFilters>) => void
}

function FiltersCard({ filters, update }: FiltersProps) {
  return (
    <FilterCard>
      <Field label="Action" htmlFor="action" cols={{ sm: 6, lg: 3 }}>
        <CFormInput id="action" size="sm" type="search" placeholder="e.g. replay or POST" value={filters.action} onChange={(e) => update({ action: e.target.value })} />
      </Field>
      <Field label="Status" htmlFor="status" cols={{ sm: 6, lg: 1 }}>
        <CFormSelect id="status" size="sm" value={filters.status} onChange={(e) => update({ status: e.target.value })}>
          <option value="">any</option>
          {AUDIT_STATUSES.map((s) => <option key={s} value={s}>{s}</option>)}
          <option value="401">401</option>
          <option value="403">403</option>
        </CFormSelect>
      </Field>
      <Field label="Key fingerprint" htmlFor="fingerprint" cols={{ sm: 6, lg: 2 }}>
        <CFormInput id="fingerprint" size="sm" value={filters.fingerprint} onChange={(e) => update({ fingerprint: e.target.value.trim() })} />
      </Field>
      <Field label="Target" htmlFor="target" cols={{ sm: 6, lg: 2 }}>
        <CFormInput id="target" size="sm" value={filters.target} onChange={(e) => update({ target: e.target.value.trim() })} />
      </Field>
      <Field label="Since" htmlFor="since" cols={{ sm: 6, lg: 2 }}>
        <CFormInput id="since" type="datetime-local" size="sm" value={filters.since} onChange={(e) => update({ since: e.target.value })} />
      </Field>
      <Field label="Until" htmlFor="until" cols={{ sm: 6, lg: 2 }}>
        <CFormInput id="until" type="datetime-local" size="sm" value={filters.until} onChange={(e) => update({ until: e.target.value })} />
      </Field>
    </FilterCard>
  )
}

function Action({ entry }: { entry: AuditEntry }) {
  const { method, path } = splitAction(entry.action)
  return (
    <span className="mono" title={entry.action}>
      <strong>{method}</strong> {path}
    </span>
  )
}

function AuditTable({ rows, showTenant }: { rows: AuditEntry[]; showTenant: boolean }) {
  return (
    <DataTable
      rows={rows}
      rowKey={(r) => r.id}
      empty="No admin call matches these filters."
      columns={[
        { header: 'When', cell: (r) => <RelTime iso={r.at} /> },
        { header: 'Action', cell: (r) => <Action entry={r} /> },
        { header: 'Target', cell: (r) => <span className="mono">{r.target ?? '–'}</span> },
        { header: 'Status', cell: (r) => <StatusBadge status={String(r.http_status)} tone={statusTone(r.http_status)} /> },
        { header: 'Error', cell: (r) => <span className="mono">{r.error_code ?? '–'}</span> },
        { header: 'Key', cell: (r) => <span className="mono">{actor(r)}</span> },
        ...(showTenant ? [{ header: 'Tenant', cell: (r: AuditEntry) => r.tenant ?? '–' }] : []),
      ]}
    />
  )
}

export default function Audit() {
  const { caps, tenant } = useAuth()
  const [params, setParams] = useSearchParams()
  const filters = useMemo(() => parseAuditFilters(params), [params])
  const query = useAudit(filters)
  const rows = query.data?.pages.flatMap((p) => p.items) ?? []
  const update = (patch: Partial<AuditFilters>) => setParams(auditParams({ ...filters, ...patch }), { replace: true })
  const scope = caps.operator ? tenant || 'all tenants' : 'your tenant'

  return (
    <>
      <PageHeader title="Audit log" />
      <p className="text-body-secondary small">Admin changes and refused admin calls of {scope}, kept for 90 days by default. Reads are not stored.</p>
      <FiltersCard filters={filters} update={update} />
      {query.isError && <ErrorAlert error={query.error} />}
      <Section title="Entries" flush>
        {query.isPending ? <CenteredSpinner /> : <AuditTable rows={rows} showTenant={caps.operator && !tenant} />}
      </Section>
      <ListFooter shown={rows.length} hasMore={query.hasNextPage} loading={query.isFetchingNextPage} onMore={() => void query.fetchNextPage()} />
    </>
  )
}
