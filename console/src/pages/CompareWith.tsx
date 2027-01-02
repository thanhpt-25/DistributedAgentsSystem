// "Compare with…" on Request detail (das-quality Req 7.1): pick the other Request by id, or from the most recent ones.
import { CButton, CFormInput, CFormLabel, CListGroup, CListGroupItem, CModal, CModalBody, CModalFooter, CModalHeader, CModalTitle } from '@coreui/react'
import { useState, type FormEvent } from 'react'
import { useNavigate } from 'react-router-dom'
import { useRequestPage } from '../api/hooks'
import { shortId } from '../lib/format'
import { RelTime, StatusBadge } from '../ui/parts'

const RECENT = 10

function Recent({ current, onPick }: { current: string; onPick: (id: string) => void }) {
  const recent = useRequestPage(undefined, RECENT + 1)
  const items = (recent.data?.items ?? []).filter((r) => r.request_id !== current).slice(0, RECENT)
  if (!items.length) return null
  return (
    <>
      <div className="eyebrow mt-3 mb-1">Recent Requests</div>
      <CListGroup>
        {items.map((r) => (
          <CListGroupItem key={r.request_id} as="button" type="button" className="d-flex gap-2 align-items-center small" onClick={() => onPick(r.request_id)}>
            <span className="mono">{shortId(r.request_id)}</span> <StatusBadge status={r.status} /> <span className="ms-auto text-body-secondary"><RelTime iso={r.created_at} /></span>
          </CListGroupItem>
        ))}
      </CListGroup>
    </>
  )
}

export default function CompareWith({ current }: { current: string }) {
  const navigate = useNavigate()
  const [open, setOpen] = useState(false)
  const [other, setOther] = useState('')
  const go = (id: string) => navigate(`/compare?${new URLSearchParams({ a: current, b: id })}`)
  const submit = (e: FormEvent) => {
    e.preventDefault()
    if (other.trim()) go(other.trim())
  }
  return (
    <>
      <CButton color="secondary" variant="outline" onClick={() => setOpen(true)}>Compare with…</CButton>
      {open && (
        <CModal visible alignment="center" onClose={() => setOpen(false)}>
          <form onSubmit={submit}>
            <CModalHeader><CModalTitle>Compare with another Request</CModalTitle></CModalHeader>
            <CModalBody>
              <CFormLabel htmlFor="compare-other">Request ID</CFormLabel>
              <CFormInput id="compare-other" value={other} onChange={(e) => setOther(e.target.value)} autoFocus />
              <Recent current={current} onPick={go} />
            </CModalBody>
            <CModalFooter>
              <CButton color="secondary" variant="ghost" onClick={() => setOpen(false)}>Close</CButton>
              <CButton type="submit" color="primary" disabled={!other.trim()}>Compare</CButton>
            </CModalFooter>
          </form>
        </CModal>
      )}
    </>
  )
}
