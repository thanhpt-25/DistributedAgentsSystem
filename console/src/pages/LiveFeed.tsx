// Live feed: every Request's events as they happen (story CM-5). An admin sees their own tenant; an Operator the
// tenant picked in the sidebar, or all of them. Filters apply to what is already buffered, so changing one never
// reconnects; pausing keeps the connection and counts what it skips.
import { CButton, CFormInput, CFormSelect } from '@coreui/react'
import { useMemo, useState } from 'react'
import { useSearchParams } from 'react-router-dom'
import { useLiveFeed } from '../api/hooks'
import type { LiveEvent } from '../api/types'
import { useAuth } from '../auth/AuthContext'
import { LIVE_MAX, matchesLive, seen, streamTone, type LiveFilter } from '../lib/live'
import { VirtualLiveTable } from '../ui/LiveTable'
import { Field, FilterCard, PageHeader, Section, StatusBadge } from '../ui/parts'

/** Rows drawn at once; the rest stay in the buffer and in the counts. */
const SHOWN = 500

const FILTER_KEYS: (keyof LiveFilter)[] = ['type', 'capability', 'state', 'q']

function useLiveFilter(): [LiveFilter, (key: keyof LiveFilter, value: string) => void] {
  const [params, setParams] = useSearchParams()
  const filter = Object.fromEntries(FILTER_KEYS.map((k) => [k, params.get(k) ?? ''])) as unknown as LiveFilter
  const set = (key: keyof LiveFilter, value: string) => {
    const next = new URLSearchParams(params)
    if (value) next.set(key, value)
    else next.delete(key)
    setParams(next, { replace: true })
  }
  return [filter, set]
}

function Select({ id, label, value, options, any, onChange }: { id: string; label: string; value: string; options: string[]; any: string; onChange: (v: string) => void }) {
  return (
    <Field label={label} htmlFor={id} cols={{ sm: 6, lg: 2 }}>
      <CFormSelect id={id} size="sm" value={value} onChange={(e) => onChange(e.target.value)}>
        <option value="">{any}</option>
        {options.map((o) => <option key={o} value={o}>{o}</option>)}
      </CFormSelect>
    </Field>
  )
}

function LiveFilters({ filter, events, onChange }: { filter: LiveFilter; events: LiveEvent[]; onChange: (k: keyof LiveFilter, v: string) => void }) {
  const known = useMemo(() => seen(events), [events])
  const types = ['job', 'request', ...known.types]
  return (
    <FilterCard>
      <Select id="type" label="Event" value={filter.type} options={types} any="any event" onChange={(v) => onChange('type', v)} />
      <Select id="capability" label="Capability" value={filter.capability} options={known.capabilities} any="any capability" onChange={(v) => onChange('capability', v)} />
      <Select id="state" label="State" value={filter.state} options={known.states} any="any state" onChange={(v) => onChange('state', v)} />
      <Field label="Search" htmlFor="q" cols={{ sm: 6, lg: 4 }}>
        <CFormInput id="q" size="sm" type="search" placeholder="request, tenant, job or worker" value={filter.q} onChange={(e) => onChange('q', e.target.value)} />
      </Field>
    </FilterCard>
  )
}

export default function LiveFeed() {
  const { caps, tenant } = useAuth()
  const [paused, setPaused] = useState(false)
  const [filter, setFilter] = useLiveFilter()
  const { events, state, missed } = useLiveFeed({ enabled: caps.admin, paused })
  const matching = useMemo(() => events.filter((e) => matchesLive(e, filter)).reverse(), [events, filter])
  const scope = caps.operator ? tenant || 'all tenants' : 'your tenant'
  const actions = (
    <>
      <StatusBadge status={state} tone={streamTone(state)} />{' '}
      <CButton size="sm" color="secondary" variant="outline" onClick={() => setPaused((p) => !p)}>{paused ? `Resume${missed ? ` (${missed} new)` : ''}` : 'Pause'}</CButton>
    </>
  )
  return (
    <>
      <PageHeader title="Live feed" actions={actions} />
      <LiveFilters filter={filter} events={events} onChange={setFilter} />
      <Section title={`Events of ${scope}: ${matching.length} shown of ${events.length} kept (last ${LIVE_MAX})`} flush>
        <VirtualLiveTable rows={matching.slice(0, SHOWN)} showTenant={caps.operator && !tenant} />
      </Section>
    </>
  )
}
