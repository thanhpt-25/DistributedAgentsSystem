// Confirms pausing or resuming a Capability (das-fleet-control Req 5.2).
import { CButton, CFormInput, CFormLabel, CModal, CModalBody, CModalFooter, CModalHeader, CModalTitle, CSpinner } from '@coreui/react'
import { useState } from 'react'
import { usePauseCapability } from '../api/hooks'
import type { Capability } from '../api/types'

const MAX_NOTE = 500

export function PauseModal({ target, onClose }: { target: Capability; onClose: () => void }) {
  const mutation = usePauseCapability()
  const [note, setNote] = useState('')
  const command = target.paused ? 'resume' : 'pause'
  const label = target.paused ? 'Resume' : 'Pause'
  const n = target.in_flight
  return (
    <CModal visible alignment="center" onClose={onClose}>
      <CModalHeader><CModalTitle>{label} {target.capability}?</CModalTitle></CModalHeader>
      <CModalBody className="d-grid gap-3">
        <p className="mb-0">
          {target.paused
            ? 'Managers dispatch the Jobs that waited for it.'
            : `Managers dispatch no new Job that needs it, in any tenant, until someone resumes it. Waiting Jobs do not fail, but their Requests take longer. Its workers hold ${n} Job${n === 1 ? '' : 's'} now; ${n === 1 ? 'that one runs' : 'those run'} to the end.`}
        </p>
        {!target.paused && (
          <div>
            <CFormLabel htmlFor="pause-note">Note (optional)</CFormLabel>
            <CFormInput id="pause-note" maxLength={MAX_NOTE} value={note} onChange={(e) => setNote(e.target.value)} placeholder="Why it is paused" />
          </div>
        )}
      </CModalBody>
      <CModalFooter>
        <CButton color="secondary" variant="outline" onClick={onClose}>Cancel</CButton>
        <CButton
          color={target.paused ? 'primary' : 'warning'}
          disabled={mutation.isPending}
          onClick={() => mutation.mutate({ capability: target.capability, command, note: note.trim() }, { onSettled: onClose })}
        >
          {mutation.isPending ? <CSpinner size="sm" /> : label}
        </CButton>
      </CModalFooter>
    </CModal>
  )
}
