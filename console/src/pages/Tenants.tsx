// Tenants & keys (Console v2 Phase D4, das-config-store Req 10.2). Operators list and create tenants and change the
// settings of the tenants the store holds; a tenant admin sees its own tenant. Both list, issue, rotate and revoke the
// keys the store holds, a tenant admin within its own tenant and Scopes (Req 8.4). A new key is shown once, in a modal
// that forgets it when closed: it is never put in the query cache, the URL or storage.
import {
  CAlert, CButton, CFormCheck, CFormInput, CFormSelect, CFormTextarea, CInputGroup, CModal, CModalBody, CModalFooter,
  CModalHeader, CModalTitle,
} from '@coreui/react'
import { useState } from 'react'
import { ApiError } from '../api/client'
import {
  useCreateTenant, useIssueKey, useKeys, useRevokeKey, useRotateKey, useSaveTenantSettings, useTenants, useTenantSettings,
} from '../api/hooks'
import type { IssuedKey, KeyItem, KeyScope, TenantItem } from '../api/types'
import { useAuth } from '../auth/AuthContext'
import DataTable from '../ui/DataTable'
import { CenteredSpinner, ErrorAlert, Field, PageHeader, RelTime, Section, StatusBadge, type Tone } from '../ui/parts'
import { useConfirm, useToast } from '../ui/Providers'

const KEY_SCOPES: KeyScope[] = ['submit', 'read', 'admin']
const STATE_TONE: Record<KeyItem['state'], Tone> = { active: 'success', expired: 'secondary', revoked: 'danger' }
const TENANT_RE = /^[a-z0-9][a-z0-9_-]{0,62}$/

export function problem(error: unknown): string {
  if (!(error instanceof ApiError)) return String(error)
  const body = error.body as { error?: string; current?: number; parameter?: string; errors?: { field: string; reason: string }[] } | null
  switch (body?.error) {
    case 'tenant_exists': return 'A tenant with this id already exists.'
    case 'version_conflict': return `Someone saved version ${body.current} meanwhile: reload the settings and edit again.`
    case 'invalid_document': return (body.errors ?? []).map((e) => `${e.field}: ${e.reason}`).join('; ')
    case 'forbidden': return 'A key may grant only Scopes it holds itself.'
    default: return error.describe()
  }
}

function CreateTenant() {
  const [id, setId] = useState('')
  const create = useCreateTenant()
  const valid = TENANT_RE.test(id)
  return (
    <div className="p-3 border-top">
      <CInputGroup size="sm" style={{ maxWidth: 420 }}>
        <CFormInput aria-label="New tenant id" placeholder="new tenant id, e.g. acme" value={id} onChange={(e) => setId(e.target.value.trim())} />
        <CButton color="primary" disabled={!valid || create.isPending} onClick={() => create.mutate({ id }, { onSuccess: () => setId('') })}>
          Create tenant
        </CButton>
      </CInputGroup>
      {id && !valid && <div className="small text-danger">Lower-case letters, digits, - and _, starting with a letter or digit.</div>}
      {create.isError && <div className="small text-danger" role="alert">{problem(create.error)}</div>}
    </div>
  )
}

function TenantList({ items, selected, onSelect }: { items: TenantItem[]; selected: string; onSelect: (t: string) => void }) {
  return (
    <DataTable
      rows={items}
      rowKey={(t) => t.id}
      empty="No tenant is visible to this key."
      columns={[
        { header: 'Tenant', cell: (t) => <span className="mono">{t.id}</span> },
        {
          header: 'Defined in',
          cell: (t) => <StatusBadge status={t.source === 'store' ? 'console' : t.source} tone={t.source === 'store' ? 'info' : 'secondary'} />,
        },
        {
          header: '',
          cell: (t) => (
            <CButton size="sm" color="secondary" variant={t.id === selected ? undefined : 'outline'} onClick={() => onSelect(t.id)}>
              {t.id === selected ? 'Selected' : 'Settings'}
            </CButton>
          ),
        },
      ]}
    />
  )
}

function TenantSettings({ tenant }: { tenant: string }) {
  const { caps } = useAuth()
  const settings = useTenantSettings(tenant)
  const save = useSaveTenantSettings(tenant)
  const [edited, setEdited] = useState<string | null>(null)
  if (settings.isPending) return <CenteredSpinner />
  if (settings.isError) return <ErrorAlert error={settings.error} />
  const editable = caps.operator && settings.data.source === 'store'
  const text = edited ?? JSON.stringify(settings.data.document, null, 2)
  let parsed: unknown = null
  try { parsed = JSON.parse(text) } catch { parsed = null }
  const valid = typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)
  return (
    <div className="p-3">
      <p className="small text-body-secondary mb-2">
        {settings.data.source === 'store' ? `Version ${settings.data.version ?? 0}, kept in the store.`
          : `Defined in the ${settings.data.source === 'config' ? 'Gateway configuration' : 'built-in default'}: change it there.`}
      </p>
      <CFormTextarea
        aria-label={`Settings of ${tenant}`} className="mono" rows={8} value={text} readOnly={!editable}
        onChange={(e) => setEdited(e.target.value)} invalid={editable && !valid}
      />
      {editable && (
        <CButton className="mt-2" color="primary" size="sm" disabled={!valid || save.isPending}
          onClick={() => save.mutate({ document: parsed as Record<string, unknown>, version: settings.data.version ?? 0 }, { onSuccess: () => setEdited(null) })}>
          Save settings
        </CButton>
      )}
      {save.isError && <CAlert color="danger" className="mt-2 mb-0" role="alert">{problem(save.error)}</CAlert>}
    </div>
  )
}

function NewKeyModal({ issued, onClose }: { issued: IssuedKey; onClose: () => void }) {
  const toast = useToast()
  const copy = () => {
    void navigator.clipboard?.writeText(issued.key).then(() => toast.success('Key copied'), () => toast.error('Copy failed: select the key and copy it'))
  }
  return (
    <CModal visible alignment="center" backdrop="static" onClose={onClose}>
      <CModalHeader closeButton={false}>
        <CModalTitle>New key {issued.fingerprint}</CModalTitle>
      </CModalHeader>
      <CModalBody>
        <CAlert color="warning">This is the only time the key is shown. Store it now: the Gateway keeps only its digest.</CAlert>
        <CFormInput readOnly className="mono" aria-label="New key" value={issued.key} onFocus={(e) => e.target.select()} />
        <div className="small text-body-secondary mt-2">
          Tenant <span className="mono">{issued.tenant}</span>, Scopes {issued.scopes.join(', ')}
          {issued.expires_at ? <>, expires <RelTime iso={issued.expires_at} /></> : ', no expiry'}
        </div>
      </CModalBody>
      <CModalFooter>
        <CButton color="secondary" variant="outline" onClick={copy}>Copy</CButton>
        <CButton color="primary" onClick={onClose}>I have stored it</CButton>
      </CModalFooter>
    </CModal>
  )
}

interface IssueProps {
  tenants: string[]
  operator: boolean
  onIssued: (k: IssuedKey) => void
}

function IssueKey({ tenants, operator, onIssued }: IssueProps) {
  const [tenant, setTenant] = useState(tenants[0] ?? '')
  const [scopes, setScopes] = useState<KeyScope[]>(['submit', 'read'])
  const [days, setDays] = useState('')
  const issue = useIssueKey()
  const daysOk = days === '' || (/^\d+$/.test(days) && Number(days) >= 1)
  const toggle = (s: KeyScope) => setScopes((prev) => (prev.includes(s) ? prev.filter((x) => x !== s) : [...prev, s]))
  const submit = () => issue.mutate(
    { ...(operator ? { tenant } : {}), scopes, ...(days ? { expires_in_days: Number(days) } : {}) },
    { onSuccess: onIssued },
  )
  return (
    <div className="d-flex flex-wrap align-items-end gap-3 p-3 border-top">
      {operator && (
        <Field label="Tenant" htmlFor="key-tenant">
          <CFormSelect id="key-tenant" size="sm" value={tenant} onChange={(e) => setTenant(e.target.value)}>
            {tenants.map((t) => <option key={t} value={t}>{t}</option>)}
          </CFormSelect>
        </Field>
      )}
      <div>
        <div className="small mb-1">Scopes</div>
        {KEY_SCOPES.map((s) => <CFormCheck inline key={s} id={`scope-${s}`} label={s} checked={scopes.includes(s)} onChange={() => toggle(s)} />)}
      </div>
      <Field label="Expires in days (empty: never)" htmlFor="key-days">
        <CFormInput id="key-days" size="sm" inputMode="numeric" value={days} invalid={!daysOk} onChange={(e) => setDays(e.target.value.trim())} />
      </Field>
      <CButton color="primary" size="sm" disabled={!scopes.length || !daysOk || issue.isPending || (operator && !tenant)} onClick={submit}>
        Issue key
      </CButton>
      {issue.isError && <div className="w-100 small text-danger" role="alert">{problem(issue.error)}</div>}
    </div>
  )
}

function KeyActions({ k, onIssued }: { k: KeyItem; onIssued: (k: IssuedKey) => void }) {
  const confirm = useConfirm()
  const toast = useToast()
  const revoke = useRevokeKey()
  const rotate = useRotateKey()
  if (k.source !== 'store' || k.state === 'revoked') return null
  const onRevoke = async () => {
    const ok = await confirm({ title: `Revoke key ${k.fingerprint}?`, body: 'Calls with it are refused within seconds. This cannot be undone.', confirmLabel: 'Revoke', danger: true })
    if (ok) revoke.mutate(k.fingerprint)
  }
  const onRotate = async () => {
    const ok = await confirm({ title: `Rotate key ${k.fingerprint}?`, body: 'A new key with the same tenant and Scopes is issued, and this one is revoked at once.', confirmLabel: 'Rotate' })
    if (ok) rotate.mutate(k.fingerprint, { onSuccess: onIssued, onError: (e) => toast.error(problem(e)) })
  }
  return (
    <span className="d-flex gap-2 justify-content-end">
      <CButton size="sm" color="secondary" variant="outline" disabled={rotate.isPending} onClick={() => void onRotate()}>Rotate</CButton>
      <CButton size="sm" color="danger" variant="outline" disabled={revoke.isPending} onClick={() => void onRevoke()}>Revoke</CButton>
    </span>
  )
}

function KeyTable({ items, onIssued }: { items: KeyItem[]; onIssued: (k: IssuedKey) => void }) {
  return (
    <DataTable
      rows={items}
      rowKey={(k) => k.fingerprint}
      empty="No key is visible to this key."
      columns={[
        { header: 'Fingerprint', cell: (k) => <span className="mono">{k.fingerprint}</span> },
        { header: 'Tenant', cell: (k) => (k.operator ? <StatusBadge status="operator" tone="warning" /> : <span className="mono">{k.tenant}</span>) },
        { header: 'Scopes', cell: (k) => k.scopes.join(', ') },
        { header: 'Defined in', cell: (k) => (k.source === 'store' ? 'console' : 'configuration') },
        { header: 'State', cell: (k) => <StatusBadge status={k.state} tone={STATE_TONE[k.state]} /> },
        { header: 'Created', cell: (k) => <RelTime iso={k.created_at} /> },
        { header: 'Expires', cell: (k) => (k.expires_at ? <RelTime iso={k.expires_at} /> : '–') },
        { header: '', cell: (k) => <KeyActions k={k} onIssued={onIssued} /> },
      ]}
    />
  )
}

export default function Tenants() {
  const { caps } = useAuth()
  const tenants = useTenants()
  const keys = useKeys()
  const [selected, setSelected] = useState('')
  const [issued, setIssued] = useState<IssuedKey | null>(null)
  const items = tenants.data?.items ?? []
  const current = selected || items[0]?.id || ''
  return (
    <>
      <PageHeader title="Tenants & keys" />
      <Section title="Tenants" flush>
        {tenants.isPending ? <CenteredSpinner /> : tenants.isError ? <ErrorAlert error={tenants.error} /> : (
          <TenantList items={items} selected={current} onSelect={setSelected} />
        )}
        {caps.operator && <CreateTenant />}
      </Section>
      {current && (
        <Section title={`Settings of ${current}`} flush>
          <TenantSettings key={current} tenant={current} />
        </Section>
      )}
      <Section title="Keys" flush>
        {keys.isPending ? <CenteredSpinner /> : keys.isError ? <ErrorAlert error={keys.error} /> : (
          <KeyTable items={keys.data.items} onIssued={setIssued} />
        )}
        <IssueKey
          key={items.map((t) => t.id).join(',')}
          tenants={items.map((t) => t.id)} operator={caps.operator} onIssued={setIssued}
        />
      </Section>
      {issued && <NewKeyModal issued={issued} onClose={() => setIssued(null)} />}
    </>
  )
}
