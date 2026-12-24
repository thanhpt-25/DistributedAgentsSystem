// Configuration (Console v2 Phase D4, das-config-store Req 10.1): the Config_Store of one scope as a form generated
// from the Agent_Config schema, with each field's mode, the values an agent's environment overrides shown read-only, a
// diff before saving, the history with rollback, and the agents that still run an older version. Operators only.
import {
  CAlert, CBadge, CButton, CFormInput, CFormSelect, CFormTextarea, CModal, CModalBody, CModalFooter, CModalHeader,
  CModalTitle, CTable, CTableBody, CTableDataCell, CTableHead, CTableHeaderCell, CTableRow,
} from '@coreui/react'
import { useMemo, useState } from 'react'
import { useSearchParams } from 'react-router-dom'
import { ApiError } from '../api/client'
import { useAgentConfigs, useConfigHistory, useConfigSchema, useConfigScope, useRollbackConfig, useSaveConfig } from '../api/hooks'
import type { AgentConfigReport, ConfigDocument, ConfigHistoryItem, ConfigScope, EffectiveField, FieldMode } from '../api/types'
import {
  diffDocuments, effectiveByPath, envOverrides, getPath, parseInput, reached, runningVersion, SCOPES, setPath, show,
  storableFields, toText, type Change, type FieldSpec,
} from '../lib/config'
import DataTable from '../ui/DataTable'
import { CenteredSpinner, ErrorAlert, Field, FilterCard, PageHeader, RelTime, Section, StatusBadge } from '../ui/parts'
import { useConfirm } from '../ui/Providers'

const isScope = (s: string | null): s is ConfigScope => SCOPES.includes(s as ConfigScope)

export function ModeBadge({ mode }: { mode: FieldMode }) {
  return (
    <CBadge color={mode === 'hot' ? 'success' : 'warning'} className={mode === 'hot' ? '' : 'text-dark'} title={
      mode === 'hot' ? 'Applied by running agents within one heartbeat' : 'Applied when the agent restarts'
    }>
      {mode}
    </CBadge>
  )
}

interface FieldRowProps {
  spec: FieldSpec
  value: unknown
  text: string | undefined
  error: string | undefined
  inherited: EffectiveField | undefined
  lockedBy: string[]
  onChange: (text: string) => void
}

function FieldInput({ spec, shown, disabled, onChange }: { spec: FieldSpec; shown: string; disabled: boolean; onChange: (t: string) => void }) {
  const id = `field-${spec.path}`
  if (spec.kind === 'boolean' || spec.kind === 'enum') {
    const options = spec.kind === 'boolean' ? ['true', 'false'] : (spec.options ?? [])
    return (
      <CFormSelect id={id} size="sm" aria-label={spec.path} value={shown} disabled={disabled} onChange={(e) => onChange(e.target.value)}>
        <option value="">(inherit)</option>
        {options.map((o) => <option key={o} value={o}>{o}</option>)}
      </CFormSelect>
    )
  }
  if (spec.kind === 'json') {
    return <CFormTextarea id={id} rows={2} className="mono" aria-label={spec.path} value={shown} disabled={disabled} placeholder="(inherit)" onChange={(e) => onChange(e.target.value)} />
  }
  return (
    <CFormInput
      id={id} size="sm" aria-label={spec.path} value={shown} disabled={disabled} placeholder="(inherit)"
      inputMode={spec.kind === 'string' ? undefined : 'decimal'} onChange={(e) => onChange(e.target.value)}
    />
  )
}

function FieldRow({ spec, value, text, error, inherited, lockedBy, onChange }: FieldRowProps) {
  const shown = text ?? toText(spec, value)
  return (
    <CTableRow>
      <CTableDataCell className="mono small" style={{ minWidth: 220 }}>
        {spec.path} {spec.description && <span className="text-body-secondary" title={spec.description}>ⓘ</span>}
      </CTableDataCell>
      <CTableDataCell><ModeBadge mode={spec.mode} /></CTableDataCell>
      <CTableDataCell style={{ minWidth: 220 }}>
        <FieldInput spec={spec} shown={shown} disabled={lockedBy.length > 0} onChange={onChange} />
        {error && <div className="text-danger small">{error}</div>}
        {lockedBy.length > 0 && <div className="small text-body-secondary">set by the environment of {lockedBy.join(', ')}: a stored value would not apply there</div>}
      </CTableDataCell>
      <CTableDataCell className="small text-body-secondary">
        {inherited ? <><span className="mono">{show(inherited.value)}</span> ({inherited.source})</> : '–'}
      </CTableDataCell>
    </CTableRow>
  )
}

function DiffTable({ changes }: { changes: Change[] }) {
  return (
    <CTable small responsive className="mb-0">
      <CTableHead>
        <CTableRow>
          <CTableHeaderCell>Field</CTableHeaderCell>
          <CTableHeaderCell>Before</CTableHeaderCell>
          <CTableHeaderCell>After</CTableHeaderCell>
        </CTableRow>
      </CTableHead>
      <CTableBody>
        {changes.map((c) => (
          <CTableRow key={c.path}>
            <CTableDataCell className="mono">{c.path}</CTableDataCell>
            <CTableDataCell className="mono text-danger">{show(c.before)}</CTableDataCell>
            <CTableDataCell className="mono text-success">{show(c.after)}</CTableDataCell>
          </CTableRow>
        ))}
      </CTableBody>
    </CTable>
  )
}

function saveProblem(error: unknown): string {
  if (!(error instanceof ApiError)) return String(error)
  const body = error.body as { error?: string; current?: number; errors?: { field: string; reason: string }[] } | null
  if (body?.error === 'version_conflict') return `Someone saved version ${body.current} meanwhile: discard your changes to see it, then edit again.`
  if (body?.error === 'invalid_document') return (body.errors ?? []).map((e) => `${e.field}: ${e.reason}`).join('; ')
  return error.describe()
}

interface ReviewProps {
  scope: ConfigScope
  changes: Change[]
  restart: string[]
  saving: boolean
  error: unknown
  onSave: (note: string) => void
  onClose: () => void
}

function ReviewModal({ scope, changes, restart, saving, error, onSave, onClose }: ReviewProps) {
  const [note, setNote] = useState('')
  return (
    <CModal visible size="lg" alignment="center" onClose={onClose}>
      <CModalHeader>
        <CModalTitle>Save {scope}</CModalTitle>
      </CModalHeader>
      <CModalBody>
        <DiffTable changes={changes} />
        {restart.length > 0 && <CAlert color="warning" className="mt-3 mb-0">Applied only when the agents restart: {restart.join(', ')}</CAlert>}
        <CFormInput id="config-note" className="mt-3" label="Note (optional)" maxLength={500} value={note} onChange={(e) => setNote(e.target.value)} />
        {error !== null && error !== undefined && <CAlert color="danger" className="mt-3 mb-0" role="alert">{saveProblem(error)}</CAlert>}
      </CModalBody>
      <CModalFooter>
        <CButton color="secondary" variant="outline" onClick={onClose}>Back</CButton>
        <CButton color="primary" disabled={saving} onClick={() => onSave(note)}>Save as a new version</CButton>
      </CModalFooter>
    </CModal>
  )
}

function AgentsTable({ reports, scope, active }: { reports: AgentConfigReport[]; scope: ConfigScope; active: number }) {
  return (
    <DataTable
      rows={reached(reports, scope)}
      rowKey={(r) => r.agent_id}
      empty="No agent has reported its configuration yet."
      columns={[
        { header: 'Agent', cell: (r) => <span className="mono">{r.agent_id}</span> },
        { header: 'Role', cell: (r) => r.role },
        { header: 'Runs version', cell: (r) => runningVersion(r, scope), numeric: true },
        {
          header: 'State',
          cell: (r) => runningVersion(r, scope) < active
            ? <StatusBadge status="older version" tone="warning" />
            : <StatusBadge status="up to date" tone="success" />,
        },
        { header: 'Waiting for a restart', cell: (r) => (r.pending_restart.length ? <span className="mono small">{r.pending_restart.join(', ')}</span> : '–') },
        { header: 'Last seen', cell: (r) => (r.seen_seconds_ago == null ? '–' : `${r.seen_seconds_ago}s ago`) },
      ]}
    />
  )
}

function HistoryTable({ items, active, onRollback, busy }: { items: ConfigHistoryItem[]; active: number; onRollback: (v: number) => void; busy: boolean }) {
  return (
    <DataTable
      rows={items}
      rowKey={(i) => String(i.version)}
      empty="Nothing stored yet: agents run their files and environment."
      columns={[
        { header: 'Version', cell: (i) => (i.version === active ? <strong>{i.version} (active)</strong> : i.version), numeric: true },
        { header: 'When', cell: (i) => <RelTime iso={i.at} /> },
        { header: 'Change', cell: (i) => (i.action === 'rollback' ? `rollback to ${i.from_version}` : 'edit') },
        { header: 'By', cell: (i) => <span className="mono">{i.fingerprint ?? '–'}</span> },
        { header: 'Note', cell: (i) => i.note ?? '–' },
        {
          header: '',
          cell: (i) => i.version === active ? null : (
            <CButton size="sm" color="secondary" variant="outline" disabled={busy} onClick={() => onRollback(i.version)}>
              Roll back to {i.version}
            </CButton>
          ),
        },
      ]}
    />
  )
}

interface Edits {
  draft: ConfigDocument
  texts: Record<string, string>
  errors: Record<string, string>
}

const NO_EDITS = (document: ConfigDocument): Edits => ({ draft: document, texts: {}, errors: {} })

/** The edits of one scope: a draft document, the text typed in each field and its parse error. They belong to the scope
 * and active version they started from, so a new version (saved here or elsewhere) starts them over. */
function useEdits(scope: ConfigScope, version: number | undefined, stored: ConfigDocument) {
  const base = `${scope}@${version ?? ''}`
  const [held, setHeld] = useState<{ base: string; edits: Edits } | null>(null)
  const edits = held?.base === base ? held.edits : NO_EDITS(stored)
  const update = (fn: (prev: Edits) => Edits) => setHeld((h) => ({ base, edits: fn(h?.base === base ? h.edits : NO_EDITS(stored)) }))
  const edit = (spec: FieldSpec, text: string) => {
    const parsed = parseInput(spec, text)
    update((prev) => {
      const errors = { ...prev.errors }
      if ('error' in parsed) errors[spec.path] = parsed.error
      else delete errors[spec.path]
      return {
        draft: 'error' in parsed ? prev.draft : setPath(prev.draft, spec.path, parsed.value),
        texts: { ...prev.texts, [spec.path]: text },
        errors,
      }
    })
  }
  const discard = () => setHeld(null)
  return { edits, edit, discard, hasErrors: Object.keys(edits.errors).length > 0 }
}

interface FieldsTableProps {
  fields: FieldSpec[]
  edits: Edits
  reports: AgentConfigReport[]
  scope: ConfigScope
  onEdit: (spec: FieldSpec, text: string) => void
}

function FieldsTable({ fields, edits, reports, scope, onEdit }: FieldsTableProps) {
  const inherited = effectiveByPath(reports, scope)
  const sections = [...new Set(fields.map((f) => f.section))]
  return (
    <CTable small responsive align="middle" className="mb-0">
      <CTableHead>
        <CTableRow>
          <CTableHeaderCell>Field</CTableHeaderCell>
          <CTableHeaderCell>Mode</CTableHeaderCell>
          <CTableHeaderCell>Stored value</CTableHeaderCell>
          <CTableHeaderCell>Agents run (source)</CTableHeaderCell>
        </CTableRow>
      </CTableHead>
      <CTableBody>
        {sections.flatMap((section) => [
          <CTableRow key={`section-${section}`}>
            <CTableHeaderCell colSpan={4} className="eyebrow pt-3">{section}</CTableHeaderCell>
          </CTableRow>,
          ...fields.filter((f) => f.section === section).map((spec) => (
            <FieldRow
              key={spec.path}
              spec={spec}
              value={getPath(edits.draft, spec.path)}
              text={edits.texts[spec.path]}
              error={edits.errors[spec.path]}
              inherited={inherited.get(spec.path)}
              lockedBy={envOverrides(reports, scope, spec.path)}
              onChange={(t) => onEdit(spec, t)}
            />
          )),
        ])}
      </CTableBody>
    </CTable>
  )
}

function ConfigFilters({ scope, filter, active, onScope, onFilter }: {
  scope: ConfigScope; filter: string; active: number | undefined; onScope: (s: string) => void; onFilter: (f: string) => void
}) {
  return (
    <FilterCard>
      <Field label="Scope" htmlFor="scope" cols={{ sm: 6, lg: 3 }}>
        <CFormSelect id="scope" size="sm" value={scope} onChange={(e) => onScope(e.target.value)}>
          {SCOPES.map((s) => <option key={s} value={s}>{s}</option>)}
        </CFormSelect>
      </Field>
      <Field label="Find a field" htmlFor="filter" cols={{ sm: 6, lg: 3 }}>
        <CFormInput id="filter" size="sm" type="search" placeholder="e.g. limits or temperature" value={filter} onChange={(e) => onFilter(e.target.value)} />
      </Field>
      <Field label="Active version" cols={{ sm: 6, lg: 2 }}>
        <div className="mono">{active ?? '…'}</div>
      </Field>
    </FilterCard>
  )
}

const INTRO = (
  <p className="text-body-secondary small">
    Stored values sit between the environment and each agent&apos;s file: env &gt; role &gt; global &gt; file &gt; default. Leave a field
    empty to inherit. <strong>hot</strong> fields reach running agents within one heartbeat; <strong>restart</strong> fields when they restart.
  </p>
)

function useRollbackFlow(scope: ConfigScope, active: number | undefined) {
  const rollback = useRollbackConfig(scope)
  const confirm = useConfirm()
  const start = async (target: number) => {
    const ok = await confirm({
      title: `Roll back ${scope} to version ${target}?`,
      body: 'Its document is stored again as a new version, and running agents apply its hot fields within a heartbeat.',
      confirmLabel: 'Roll back',
    })
    if (ok && active !== undefined) rollback.mutate({ version: target, active })
  }
  return { start: (v: number) => void start(v), busy: rollback.isPending }
}

function EditActions({ count, hasErrors, onDiscard, onReview }: { count: number; hasErrors: boolean; onDiscard: () => void; onReview: () => void }) {
  return (
    <>
      <CButton color="secondary" variant="outline" disabled={!count && !hasErrors} onClick={onDiscard}>Discard changes</CButton>
      <CButton color="primary" disabled={!count || hasErrors} onClick={onReview}>Review {count || ''} change{count === 1 ? '' : 's'}</CButton>
    </>
  )
}

export default function Config() {
  const [params, setParams] = useSearchParams()
  const scope: ConfigScope = isScope(params.get('scope')) ? (params.get('scope') as ConfigScope) : 'global'
  const [filter, setFilter] = useState('')
  const [reviewing, setReviewing] = useState(false)
  const schema = useConfigSchema()
  const current = useConfigScope(scope)
  const history = useConfigHistory(scope)
  const agents = useAgentConfigs()
  const save = useSaveConfig(scope)
  const active = current.data?.active
  const rollback = useRollbackFlow(scope, active)
  const stored = useMemo(() => current.data?.document ?? {}, [current.data])
  const { edits, edit, discard, hasErrors } = useEdits(scope, current.data?.version, stored)
  const fields = useMemo(() => (schema.data ? storableFields(schema.data.schema, schema.data.storable) : []), [schema.data])
  const reports = agents.data ?? []
  const changes = diffDocuments(stored, edits.draft)
  const modeOf = (path: string) => fields.find((f) => path === f.path || path.startsWith(`${f.path}.`) || f.path.startsWith(`${path}.`))?.mode
  const restart = changes.filter((c) => modeOf(c.path) === 'restart').map((c) => c.path)
  const actions = <EditActions count={changes.length} hasErrors={hasErrors} onDiscard={discard} onReview={() => { save.reset(); setReviewing(true) }} />
  if (schema.isError) return <ErrorAlert error={schema.error} />
  return (
    <>
      <PageHeader title="Configuration" actions={actions} />
      {INTRO}
      <ConfigFilters scope={scope} filter={filter} active={active} onScope={(s) => setParams({ scope: s }, { replace: true })} onFilter={setFilter} />
      {current.isError && <ErrorAlert error={current.error} />}
      <Section title="Agents" flush>
        {agents.isPending ? <CenteredSpinner /> : <AgentsTable reports={reports} scope={scope} active={active ?? 0} />}
      </Section>
      <Section title="Fields" flush>
        {schema.isPending || current.isPending ? <CenteredSpinner /> : (
          <FieldsTable fields={fields.filter((f) => !filter || f.path.includes(filter.trim()))} edits={edits} reports={reports} scope={scope} onEdit={edit} />
        )}
      </Section>
      <Section title="History" flush>
        {history.isPending ? <CenteredSpinner /> : (
          <HistoryTable items={history.data?.items ?? []} active={history.data?.active ?? 0} busy={rollback.busy} onRollback={rollback.start} />
        )}
      </Section>
      {reviewing && active !== undefined && (
        <ReviewModal
          scope={scope} changes={changes} restart={restart} saving={save.isPending} error={save.error} onClose={() => setReviewing(false)}
          onSave={(note) => save.mutate({ document: edits.draft, version: active, note }, { onSuccess: () => setReviewing(false) })}
        />
      )}
    </>
  )
}
