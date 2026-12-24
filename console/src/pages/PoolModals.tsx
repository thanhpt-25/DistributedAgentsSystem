// Changing the size and limit of a Worker pool (das-fleet-control Req 7, 8). The controller applies it: a smaller size
// drains the Workers that leave before their pods stop.
import { CButton, CFormInput, CFormLabel, CModal, CModalBody, CModalFooter, CModalHeader, CModalTitle, CSpinner } from '@coreui/react'
import { useState } from 'react'
import { useChangePool } from '../api/hooks'
import type { WorkerPool } from '../api/types'
import { leaving, readForm, toForm, type PoolForm } from '../lib/pools'

interface FieldProps {
  id: keyof PoolForm
  label: string
  fallback: string
  form: PoolForm
  onChange: (form: PoolForm) => void
}

function NumberField({ id, label, fallback, form, onChange }: FieldProps) {
  return (
    <div>
      <CFormLabel htmlFor={id}>{label}</CFormLabel>
      <CFormInput id={id} inputMode="numeric" value={form[id]} placeholder={fallback} onChange={(e) => onChange({ ...form, [id]: e.target.value })} text={`Empty: ${fallback}, from the Helm values.`} />
    </div>
  )
}

function Fields({ pool, form, onChange }: { pool: WorkerPool; form: PoolForm; onChange: (form: PoolForm) => void }) {
  const shared = { form, onChange }
  return (
    <>
      {pool.mode === 'keda' ? (
        <>
          <NumberField id="min_replicas" label="At least (workers)" fallback={String(pool.default.min_replicas)} {...shared} />
          <NumberField id="max_replicas" label="At most (workers)" fallback={String(pool.default.max_replicas)} {...shared} />
        </>
      ) : (
        <NumberField id="replicas" label="Workers" fallback={String(pool.default.replicas)} {...shared} />
      )}
      <NumberField id="concurrency_limit" label="Jobs at once, per worker" fallback="the configured limit" {...shared} />
    </>
  )
}

export function PoolSizeModal({ pool, maxReplicas, onClose }: { pool: WorkerPool; maxReplicas: number; onClose: () => void }) {
  const mutation = useChangePool(pool.name)
  const [opened] = useState(pool) // the version and values that the form shows, also after a poll brought newer ones
  const [form, setForm] = useState(() => toForm(pool))
  const read = readForm(opened, form, maxReplicas)
  const fewer = leaving(pool, form)
  const changed = 'settings' in read && Object.keys(read.settings).length > 0
  return (
    <CModal visible alignment="center" onClose={onClose}>
      <CModalHeader><CModalTitle>Change pool {pool.name}?</CModalTitle></CModalHeader>
      <CModalBody className="d-grid gap-3">
        <Fields pool={opened} form={form} onChange={setForm} />
        {'error' in read && <p className="mb-0 text-danger" role="alert">{read.error}</p>}
        {'settings' in read && fewer > 0 && (
          <p className="mb-0">
            {fewer} worker{fewer === 1 ? '' : 's'} will leave, the least busy first. {fewer === 1 ? 'It takes' : 'They take'} no new Job and {fewer === 1 ? 'finishes' : 'finish'} what {fewer === 1 ? 'it holds' : 'they hold'}; only then does Kubernetes stop {fewer === 1 ? 'it' : 'them'}.
          </p>
        )}
        {pool.mode === 'keda' && <p className="mb-0 small text-body-secondary">KEDA picks the number of workers between these bounds from the queue. It does not drain them first.</p>}
      </CModalBody>
      <CModalFooter>
        <CButton color="secondary" variant="outline" onClick={onClose}>Cancel</CButton>
        <CButton
          color="primary"
          disabled={mutation.isPending || !changed}
          onClick={() => 'settings' in read && mutation.mutate({ version: opened.version, settings: read.settings }, { onSettled: onClose })}
        >
          {mutation.isPending ? <CSpinner size="sm" /> : 'Apply'}
        </CButton>
      </CModalFooter>
    </CModal>
  )
}
