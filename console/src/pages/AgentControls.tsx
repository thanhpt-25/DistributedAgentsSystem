// Fleet controls of one agent (das-fleet-control Req 5.1), for Operators: a Worker's concurrency limit and a soft
// restart. The Gateway stores what was asked; the agent applies it with its next heartbeat, so both show as pending.
import { CButton, CFormInput, CFormLabel, CModal, CModalBody, CModalFooter, CModalHeader, CModalTitle, CSpinner } from '@coreui/react'
import { useState, type ReactNode } from 'react'
import { useAgentControls, useRestartAgent, useSetConcurrency } from '../api/hooks'
import type { AgentControls as Controls, AgentDetail } from '../api/types'
import { num } from '../lib/format'
import { CenteredSpinner, ErrorAlert, KeyValue, RelTime, Section, StatusBadge } from '../ui/parts'

const MAX_CONCURRENCY = 100
const DEFAULT_RESTART_TIMEOUT = 300
const MAX_RESTART_TIMEOUT = 3600

type Dialog = 'concurrency' | 'restart'

const holds = (n: number) => (n > 0 ? `It holds ${n} Job${n === 1 ? '' : 's'} now` : 'It holds no Job now')

const inRange = (text: string, max: number) => /^\d+$/.test(text) && Number(text) >= 1 && Number(text) <= max

function Frame({ title, onClose, children, actions }: { title: string; onClose: () => void; children: ReactNode; actions: ReactNode }) {
  return (
    <CModal visible alignment="center" onClose={onClose}>
      <CModalHeader><CModalTitle>{title}</CModalTitle></CModalHeader>
      <CModalBody className="d-grid gap-3">{children}</CModalBody>
      <CModalFooter>
        <CButton color="secondary" variant="outline" onClick={onClose}>Cancel</CButton>
        {actions}
      </CModalFooter>
    </CModal>
  )
}

interface ModalProps {
  id: string
  agent: AgentDetail
  onClose: () => void
}

function ConcurrencyModal({ id, agent, controls, onClose }: ModalProps & { controls: Controls }) {
  const mutation = useSetConcurrency(id)
  const [limit, setLimit] = useState(String(controls.concurrency_override ?? controls.concurrency_limit ?? 1))
  const apply = (value: number | null) => mutation.mutate(value, { onSettled: onClose })
  return (
    <Frame
      title="Change concurrency?"
      onClose={onClose}
      actions={
        <>
          {controls.concurrency_override !== null && (
            <CButton color="secondary" disabled={mutation.isPending} onClick={() => apply(null)}>Use the configured limit</CButton>
          )}
          <CButton color="primary" disabled={mutation.isPending || !inRange(limit, MAX_CONCURRENCY)} onClick={() => apply(Number(limit))}>
            {mutation.isPending ? <CSpinner size="sm" /> : 'Apply'}
          </CButton>
        </>
      }
    >
      <p className="mb-0">{holds(agent.in_flight)}. A lower limit never cancels them: the worker takes no new Job until it is below the limit.</p>
      <div>
        <CFormLabel htmlFor="concurrency">Jobs at once</CFormLabel>
        <CFormInput id="concurrency" type="number" min={1} max={MAX_CONCURRENCY} value={limit} onChange={(e) => setLimit(e.target.value)} text={`1 to ${MAX_CONCURRENCY}. It applies with the next heartbeat and belongs to this agent id.`} />
      </div>
    </Frame>
  )
}

function RestartModal({ id, agent, onClose }: ModalProps) {
  const mutation = useRestartAgent(id)
  const [timeout, setTimeoutText] = useState(String(DEFAULT_RESTART_TIMEOUT))
  const worker = agent.role === 'worker'
  return (
    <Frame
      title="Restart agent?"
      onClose={onClose}
      actions={
        <CButton color="danger" disabled={mutation.isPending || !inRange(timeout, MAX_RESTART_TIMEOUT)} onClick={() => mutation.mutate(Number(timeout), { onSettled: onClose })}>
          {mutation.isPending ? <CSpinner size="sm" /> : 'Restart'}
        </CButton>
      }
    >
      <p className="mb-0">
        {worker ? `${holds(agent.in_flight)}. It takes no new Job, finishes what it holds and exits; ` : 'It takes no new Request, hands the ones it runs to another Manager and exits; '}
        Compose or Kubernetes then starts it again. Undrain cancels a restart that is still waiting.
      </p>
      <div>
        <CFormLabel htmlFor="restart-timeout">Wait at most (seconds)</CFormLabel>
        <CFormInput id="restart-timeout" type="number" min={1} max={MAX_RESTART_TIMEOUT} value={timeout} onChange={(e) => setTimeoutText(e.target.value)} text="After this it exits even with work in flight; that work is delivered again elsewhere." />
      </div>
    </Frame>
  )
}

function Limit({ controls }: { controls: Controls }) {
  const { concurrency_limit: limit, concurrency_override: override } = controls
  if (override === null) return <>{num(limit)} <span className="text-body-secondary">(configured)</span></>
  return <>{num(limit)} <StatusBadge status={override === limit ? `override ${override}` : `override ${override}, applying`} tone="info" /></>
}

function Restart({ controls }: { controls: Controls }) {
  if (!controls.restart) return <span className="text-body-secondary">none requested</span>
  const { state, requested_at, timeout_seconds } = controls.restart
  return (
    <>
      <StatusBadge status={state === 'draining' ? 'draining before restart' : 'restart requested'} tone="warning" /> <RelTime iso={requested_at} />, waits at most {num(timeout_seconds)} s
    </>
  )
}

export default function AgentControls({ id, agent }: { id: string; agent: AgentDetail }) {
  const controls = useAgentControls(id)
  const [dialog, setDialog] = useState<Dialog | null>(null)
  const close = () => setDialog(null)
  if (controls.isError) return <ErrorAlert error={controls.error} />
  if (!controls.data) return <CenteredSpinner />
  const c = controls.data
  const worker = agent.role === 'worker'
  const down = agent.status === 'Unavailable'
  return (
    <Section title="Controls">
      <KeyValue
        rows={[
          ...(worker ? [['Concurrency', <Limit key="c" controls={c} />] as [string, ReactNode]] : []),
          ['Restart', <Restart key="r" controls={c} />],
        ]}
      />
      <div className="d-flex flex-wrap gap-2 mt-3">
        {worker && <CButton size="sm" color="secondary" variant="outline" disabled={down} onClick={() => setDialog('concurrency')}>Change concurrency</CButton>}
        <CButton size="sm" color="danger" variant="outline" disabled={down || c.restart !== null} onClick={() => setDialog('restart')}>Restart</CButton>
      </div>
      {dialog === 'concurrency' && <ConcurrencyModal id={id} agent={agent} controls={c} onClose={close} />}
      {dialog === 'restart' && <RestartModal id={id} agent={agent} onClose={close} />}
    </Section>
  )
}
