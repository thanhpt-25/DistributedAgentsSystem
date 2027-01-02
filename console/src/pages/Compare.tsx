// Two Requests side by side (das-quality Req 7, story CM-8), for two runs of the same prompt: their totals, their Jobs
// paired by what they do, and their final results as plain text. Built in the browser from two Request detail calls.
import { CButton, CCol, CFormInput, CRow } from '@coreui/react'
import { useState, type FormEvent } from 'react'
import { Link, useNavigate, useSearchParams } from 'react-router-dom'
import { useRequest } from '../api/hooks'
import type { JobView, RequestView } from '../api/types'
import { differences, jobFigures, jobKey, pairJobs, replacedJobs, requestFigures, type JobFigures, type RequestFigures } from '../lib/compare'
import { num, shortId } from '../lib/format'
import { ms } from '../lib/quality'
import { CenteredSpinner, ErrorAlert, Field, FilterCard, PageHeader, Section, StatusBadge } from '../ui/parts'

const REQUEST_LABELS: Record<keyof RequestFigures, string> = {
  status: 'status', jobs: 'Jobs', replans: 'replans', tokens: 'tokens', cost: 'cost', durationMs: 'duration',
}
const JOB_LABELS: Record<keyof JobFigures, string> = {
  state: 'state', attempts: 'attempts', durationMs: 'duration', verdict: 'verdict', reworks: 'reworks', calls: 'LLM calls',
  models: 'models', tokens: 'tokens', cost: 'cost',
}
const text = (v: string | number | null): string => (v === null || v === '' ? '–' : typeof v === 'number' ? num(v) : v)
const sameOrNot = (diff: string[]) => (diff.length ? <span><span aria-hidden="true">≠ </span>Differs: {diff.join(', ')}</span> : <span className="text-body-secondary">Same</span>)

function Totals({ a, b }: { a: RequestView; b: RequestView }) {
  const fa = requestFigures(a)
  const fb = requestFigures(b)
  const rows: [string, string, string][] = [
    ['Status', fa.status, fb.status], ['Jobs', num(fa.jobs), num(fb.jobs)], ['Replans', num(fa.replans), num(fb.replans)],
    ['Tokens', text(fa.tokens), text(fb.tokens)], ['Estimated cost', text(fa.cost), text(fb.cost)], ['Duration', ms(fa.durationMs), ms(fb.durationMs)],
  ]
  return (
    <Section title="Totals" flush>
      <div className="table-responsive">
        <table className="table table-sm align-middle mb-0">
          <caption className="visually-hidden">Totals of both Requests</caption>
          <thead><tr><th scope="col">Figure</th><th scope="col">{shortId(a.request_id)}</th><th scope="col">{shortId(b.request_id)}</th><th scope="col">Difference</th></tr></thead>
          <tbody>
            {rows.map(([label, x, y]) => (
              <tr key={label}><th scope="row" className="fw-normal">{label}</th><td>{x}</td><td>{y}</td><td>{sameOrNot(x === y ? [] : [label.toLowerCase()])}</td></tr>
            ))}
          </tbody>
        </table>
      </div>
      <div className="p-2 small">{sameOrNot(differences(fa, fb, REQUEST_LABELS))}</div>
    </Section>
  )
}

const figureLine = (f: JobFigures) =>
  `${f.state} · ${num(f.attempts)} attempt(s) · ${ms(f.durationMs)} · verdict ${f.verdict ?? '–'}, ${num(f.reworks)} rework(s) · ${text(f.calls)} LLM call(s)${f.models ? ` (${f.models})` : ''} · ${text(f.tokens)} tokens · cost ${text(f.cost)}`

function JobCell({ job, view }: { job: JobView; view: RequestView }) {
  return (
    <>
      <div><Link className="mono" to={`/requests/${view.request_id}?tab=flow&job=${job.job_id}`}>{job.job_id}</Link> <StatusBadge status={job.state} /></div>
      <div className="small text-body-secondary">{figureLine(jobFigures(job, view.transitions))}</div>
    </>
  )
}

function Pairs({ a, b }: { a: RequestView; b: RequestView }) {
  const { pairs, onlyA, onlyB } = pairJobs(a.jobs, b.jobs)
  return (
    <Section title="Jobs, paired by what they do" flush>
      <div className="table-responsive">
        <table className="table table-sm align-middle mb-0">
          <caption className="visually-hidden">Jobs of both Requests, paired by their capabilities and their order in the plan</caption>
          <thead><tr><th scope="col">Work</th><th scope="col">{shortId(a.request_id)}</th><th scope="col">{shortId(b.request_id)}</th><th scope="col">Difference</th></tr></thead>
          <tbody>
            {pairs.map((p) => (
              <tr key={`${p.a.job_id}-${p.b.job_id}`}>
                <th scope="row" className="fw-normal">{p.final ? 'Final Job' : jobKey(p.a)}</th>
                <td><JobCell job={p.a} view={a} /></td>
                <td><JobCell job={p.b} view={b} /></td>
                <td className="small">{sameOrNot(differences(jobFigures(p.a, a.transitions), jobFigures(p.b, b.transitions), JOB_LABELS))}</td>
              </tr>
            ))}
            {onlyA.map((j) => <tr key={`a-${j.job_id}`}><th scope="row" className="fw-normal">{jobKey(j)}</th><td><JobCell job={j} view={a} /></td><td>No such Job</td><td className="small">Only in the first</td></tr>)}
            {onlyB.map((j) => <tr key={`b-${j.job_id}`}><th scope="row" className="fw-normal">{jobKey(j)}</th><td>No such Job</td><td><JobCell job={j} view={b} /></td><td className="small">Only in the second</td></tr>)}
          </tbody>
        </table>
      </div>
    </Section>
  )
}

function Replaced({ a, b }: { a: RequestView; b: RequestView }) {
  const ra = replacedJobs(a)
  const rb = replacedJobs(b)
  if (!ra.length && !rb.length) return null
  const list = (ids: string[]) => (ids.length ? ids.map((id) => <span key={id} className="mono me-2">{id}</span>) : 'none')
  return (
    <Section title="Jobs a replan replaced">
      <div className="small">{shortId(a.request_id)}: {list(ra)}</div>
      <div className="small">{shortId(b.request_id)}: {list(rb)}</div>
    </Section>
  )
}

function Finals({ a, b }: { a: RequestView; b: RequestView }) {
  const one = (v: RequestView) => (
    <CCol md={6}>
      <div className="fw-semibold small mb-1">{shortId(v.request_id)}</div>
      {v.final_result?.summary ? <pre className="block">{v.final_result.summary}</pre> : <span className="text-body-secondary">{v.error ? `Error: ${v.error}` : 'No final result yet.'}</span>}
    </CCol>
  )
  return (
    <Section title="Final results">
      <CRow className="g-3">{one(a)}{one(b)}</CRow>
    </Section>
  )
}

function notFound(id: string, error: unknown): Error | unknown {
  return (error as { status?: number }).status === 404 ? new Error(`Request ${id} was not found. It may belong to another tenant or have been purged.`) : error
}

function Comparison({ aId, bId }: { aId: string; bId: string }) {
  const a = useRequest(aId)
  const b = useRequest(bId)
  if (a.isError) return <ErrorAlert error={notFound(aId, a.error)} />
  if (b.isError) return <ErrorAlert error={notFound(bId, b.error)} />
  if (!a.data || !b.data) return <CenteredSpinner />
  return (
    <>
      <Totals a={a.data} b={b.data} />
      <Pairs a={a.data} b={b.data} />
      <Replaced a={a.data} b={b.data} />
      <Finals a={a.data} b={b.data} />
    </>
  )
}

function PickTwo({ a, b }: { a: string; b: string }) {
  const navigate = useNavigate()
  const [x, setX] = useState(a)
  const [y, setY] = useState(b)
  const submit = (e: FormEvent) => {
    e.preventDefault()
    if (x.trim() && y.trim()) navigate(`/compare?${new URLSearchParams({ a: x.trim(), b: y.trim() })}`)
  }
  return (
    <form onSubmit={submit}>
      <FilterCard>
        <Field label="First Request" htmlFor="cmp-a" cols={{ sm: 6, lg: 4 }}><CFormInput id="cmp-a" value={x} onChange={(e) => setX(e.target.value)} /></Field>
        <Field label="Second Request" htmlFor="cmp-b" cols={{ sm: 6, lg: 4 }}><CFormInput id="cmp-b" value={y} onChange={(e) => setY(e.target.value)} /></Field>
        <CCol xs="auto"><CButton type="submit" color="primary" disabled={!x.trim() || !y.trim()}>Compare</CButton></CCol>
      </FilterCard>
    </form>
  )
}

export default function Compare() {
  const [params] = useSearchParams()
  const a = params.get('a') ?? ''
  const b = params.get('b') ?? ''
  return (
    <>
      <PageHeader title="Compare two Requests" />
      <PickTwo key={`${a}|${b}`} a={a} b={b} />
      {a && b && <Comparison aId={a} bId={b} />}
    </>
  )
}
