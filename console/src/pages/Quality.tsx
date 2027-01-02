// Quality (das-quality Req 6, stories QL-1 and QL-2), for Operators: the stored eval runs with their trend and a
// task-by-task comparison of two of them, and the reviewer's verdicts, truncations, fallbacks and retries per day.
// The Judge's reasons, notes and errors are model or operator text: they are only ever shown as plain text.
import { CAlert, CButton, CFormCheck, CFormSelect, CNav, CNavItem, CNavLink } from '@coreui/react'
import { Fragment, useMemo, useState } from 'react'
import { useSearchParams } from 'react-router-dom'
import { ApiError } from '../api/client'
import { useDeleteEvalRun, useEvalRun, useEvalRuns, useMetricRange } from '../api/hooks'
import type { EvalRun, EvalRunSummary, EvalTask } from '../api/types'
import { num } from '../lib/format'
import { dailyChart, deltaText, kindScores, ms, pairTasks, score, taskSets, trend, type TaskPair } from '../lib/quality'
import DataTable from '../ui/DataTable'
import { useConfirm } from '../ui/Providers'
import SeriesChartCard from '../ui/SeriesChartCard'
import { CenteredSpinner, ErrorAlert, Field, FilterCard, KeyValue, PageHeader, RelTime, Section, StatusBadge } from '../ui/parts'

type Tab = 'runs' | 'reviewer'
const TABS: { id: Tab; label: string }[] = [
  { id: 'runs', label: 'Eval runs' },
  { id: 'reviewer', label: 'Reviewer stats' },
]
const RANGES = ['7d', '30d'] as const

const runName = (r: EvalRunSummary) => r.labels.note ?? r.id
const NO_RUNS: EvalRunSummary[] = []

// --------------------------------------------------------------------------- eval runs

function Checks({ task }: { task: EvalTask | null }) {
  if (!task) return <div className="text-body-secondary small">Not in this run.</div>
  return (
    <div className="small">
      <div>Status {task.status} · score {score(task.score)} · {num(task.tokens?.total ?? null)} tokens · {ms(task.latency_ms)}</div>
      {task.error && <div className="text-danger">{task.error}</div>}
      <ul className="mb-0 ps-3">
        {(task.checks ?? []).map((c) => (
          <li key={c.id}>
            <span className="mono">{c.id}</span> (weight {c.weight}): {score(c.score)}
            {c.reason && <div className="text-body-secondary text-break">{c.reason}</div>}
          </li>
        ))}
        {(task.string_failures ?? []).map((s) => <li key={`s-${s}`}>String check failed: <span className="mono">{s}</span></li>)}
      </ul>
    </div>
  )
}

function TaskRows({ pairs, a, b }: { pairs: TaskPair[]; a: EvalRun; b: EvalRun }) {
  const [open, setOpen] = useState<string | null>(null)
  return (
    <div className="table-responsive">
      <table className="table table-sm align-middle mb-0">
        <caption className="visually-hidden">Scores of each task in both runs</caption>
        <thead>
          <tr>
            <th scope="col">Task</th><th scope="col">Kind</th>
            <th scope="col" className="text-end">{runName(a)}</th><th scope="col" className="text-end">{runName(b)}</th>
            <th scope="col" className="text-end">Difference</th><th scope="col">Status</th>
          </tr>
        </thead>
        <tbody>
          {pairs.map((p) => (
            <Fragment key={p.id}>
              <tr>
                <th scope="row" className="fw-normal">
                  <CButton color="link" size="sm" className="p-0 mono" aria-expanded={open === p.id} onClick={() => setOpen(open === p.id ? null : p.id)}>
                    {p.id}
                  </CButton>
                </th>
                <td>{p.kind}</td>
                <td className="text-end">{p.a ? score(p.a.score) : 'not run'}</td>
                <td className="text-end">{p.b ? score(p.b.score) : 'not run'}</td>
                <td className="text-end">{deltaText(p.delta)}</td>
                <td className="small">{p.a?.status ?? '–'} / {p.b?.status ?? '–'}</td>
              </tr>
              {open === p.id && (
                <tr>
                  <td colSpan={6}>
                    <div className="row g-3">
                      <div className="col-md-6"><div className="fw-semibold small mb-1">{runName(a)}</div><Checks task={p.a} /></div>
                      <div className="col-md-6"><div className="fw-semibold small mb-1">{runName(b)}</div><Checks task={p.b} /></div>
                    </div>
                  </td>
                </tr>
              )}
            </Fragment>
          ))}
        </tbody>
      </table>
    </div>
  )
}

function Comparison({ aId, bId }: { aId: string; bId: string }) {
  const a = useEvalRun(aId)
  const b = useEvalRun(bId)
  const pairs = useMemo(() => (a.data && b.data ? pairTasks(a.data, b.data) : []), [a.data, b.data])
  if (a.error || b.error) return <ErrorAlert error={a.error ?? b.error} />
  if (!a.data || !b.data) return <CenteredSpinner />
  const x = a.data
  const y = b.data
  const row = (label: string, f: (r: EvalRunSummary) => number | null, fmt: (v: number | null) => string, diff = true): [string, React.ReactNode] => [
    label,
    <span key={label}>{fmt(f(x))} → {fmt(f(y))}{diff && f(x) != null && f(y) != null ? ` · ${deltaText((f(y) as number) - (f(x) as number))}` : ''}</span>,
  ]
  return (
    <>
      <Section title={`Comparing ${runName(x)} (${x.labels.mode}) with ${runName(y)} (${y.labels.mode})`}>
        <KeyValue
          rows={[
            row('Mean score', (r) => r.mean_score, score),
            ...kindScores(x, y).map((k): [string, React.ReactNode] => [
              `Mean score, ${k.kind}`,
              <span key={k.kind}>{score(k.a)} → {score(k.b)}{k.a != null && k.b != null ? ` · ${deltaText(k.b - k.a)}` : ''}</span>,
            ]),
            row('Total tokens', (r) => r.total_tokens, num, false),
            row('LLM calls per task', (r) => r.mean_llm_calls, (v) => (v == null ? '–' : v.toFixed(1)), false),
            row('p50 time', (r) => r.p50_latency_ms, ms, false),
            row('p95 time', (r) => r.p95_latency_ms, ms, false),
            row('Answer failures', (r) => r.answer_failures, num, false),
            row('Judge failures', (r) => r.judge_failures, num, false),
          ]}
        />
      </Section>
      <Section title="Tasks" flush>
        <TaskRows pairs={pairs} a={x} b={y} />
      </Section>
    </>
  )
}

function RunFilters({ sets, taskSet, mode, setFilter }: { sets: string[]; taskSet: string; mode: string; setFilter: (k: string, v: string) => void }) {
  return (
    <FilterCard>
      <Field label="Task set" htmlFor="q-set" cols={{ sm: 6, lg: 3 }}>
        <CFormSelect id="q-set" value={taskSet} onChange={(e) => setFilter('task_set', e.target.value)}>
          <option value="">All</option>
          {sets.map((s) => <option key={s} value={s}>{s}</option>)}
        </CFormSelect>
      </Field>
      <Field label="Mode" htmlFor="q-mode" cols={{ sm: 6, lg: 2 }}>
        <CFormSelect id="q-mode" value={mode} onChange={(e) => setFilter('mode', e.target.value)}>
          <option value="">Both</option>
          <option value="das">das</option>
          <option value="single">single</option>
        </CFormSelect>
      </Field>
    </FilterCard>
  )
}

function RunsTable({ runs, picked, toggle, remove }: { runs: EvalRunSummary[]; picked: string[]; toggle: (id: string) => void; remove: (r: EvalRunSummary) => void }) {
  return (
    <DataTable
      rows={runs}
      rowKey={(r) => r.id}
      empty="No eval run is stored. Record one with das eval-answers --record, or load reports with das eval-runs import."
      columns={[
        {
          header: 'Compare',
          cell: (r) => <CFormCheck aria-label={`Select ${runName(r)} to compare`} checked={picked.includes(r.id)} onChange={() => toggle(r.id)} />,
        },
        { header: 'Recorded', cell: (r) => <RelTime iso={r.recorded_at} /> },
        { header: 'Task set', cell: (r) => <span className="mono">{r.labels.task_set}</span> },
        { header: 'Mode', cell: (r) => <StatusBadge status={r.labels.mode} tone={r.labels.mode === 'das' ? 'info' : 'secondary'} /> },
        { header: 'Note', cell: (r) => <span className="text-break">{r.labels.note ?? '–'}</span> },
        { header: 'Commit', cell: (r) => <span className="mono">{r.labels.commit ?? '–'}</span> },
        { header: 'Tasks', numeric: true, cell: (r) => num(r.tasks) },
        { header: 'Mean score', numeric: true, cell: (r) => score(r.mean_score) },
        { header: 'Tokens', numeric: true, cell: (r) => num(r.total_tokens) },
        { header: 'p50 / p95', numeric: true, cell: (r) => `${ms(r.p50_latency_ms)} / ${ms(r.p95_latency_ms)}` },
        {
          header: '',
          cell: (r) => <CButton size="sm" color="danger" variant="ghost" aria-label={`Delete ${runName(r)}`} onClick={() => remove(r)}>Delete</CButton>,
        },
      ]}
    />
  )
}

function EvalRuns() {
  const [params, setParams] = useSearchParams()
  const runs = useEvalRuns()
  const del = useDeleteEvalRun()
  const confirm = useConfirm()
  const [picked, setPicked] = useState<string[]>([])
  const all = runs.data?.runs ?? NO_RUNS
  const sets = taskSets(all)
  const taskSet = params.get('task_set') ?? ''
  const mode = params.get('mode') ?? ''
  const a = params.get('a')
  const b = params.get('b')
  const trendSet = taskSet || sets[0] || ''
  const shown = all.filter((r) => (!taskSet || r.labels.task_set === taskSet) && (!mode || r.labels.mode === mode))

  const update = (f: (n: URLSearchParams) => void) => setParams((p) => { const n = new URLSearchParams(p); f(n); return n }, { replace: true })
  const setFilter = (k: string, v: string) => update((n) => (v ? n.set(k, v) : n.delete(k)))
  const toggle = (id: string) => setPicked((p) => (p.includes(id) ? p.filter((x) => x !== id) : [...p, id].slice(-2)))
  const compare = () => update((n) => { n.set('a', picked[0]); n.set('b', picked[1]) })
  const remove = async (r: EvalRunSummary) => {
    const ok = await confirm({ title: 'Delete this eval run?', body: `${runName(r)} (${r.labels.task_set}, ${r.labels.mode}) is removed from the Gateway. The report file, if you kept one, is not touched.`, confirmLabel: 'Delete', danger: true })
    if (ok) del.mutate(r.id)
  }

  if (runs.error) return <ErrorAlert error={runs.error} />
  if (!runs.data) return <CenteredSpinner />
  return (
    <>
      <RunFilters sets={sets} taskSet={taskSet} mode={mode} setFilter={setFilter} />
      {trendSet && <SeriesChartCard title={`Mean score of ${trendSet}, by run`} chart={trend(all, trendSet)} format={(v) => v.toFixed(3)} empty="No run of this task set yet." />}
      <Section title="Runs" flush actions={<CButton size="sm" color="primary" disabled={picked.length !== 2} onClick={compare}>Compare the two selected</CButton>}>
        <RunsTable runs={shown} picked={picked} toggle={toggle} remove={(r) => void remove(r)} />
      </Section>
      {a && b && <Comparison aId={a} bId={b} />}
    </>
  )
}

// --------------------------------------------------------------------------- reviewer stats

const percent = (v: number) => `${(v * 100).toFixed(1)}%`
const count = (v: number) => v.toFixed(0)

function Metric({ name, range, title, label, format }: { name: string; range: string; title: string; label: (l: Record<string, string>) => string; format: (v: number) => string }) {
  const q = useMetricRange(name, range)
  const chart = useMemo(() => dailyChart(q.data, label), [q.data, label])
  if (q.error) return null // the tab explains a 503 once, above the charts
  if (!q.data) return <CenteredSpinner />
  return <SeriesChartCard title={title} chart={chart} format={format} />
}

const byCap = (l: Record<string, string>) => l.capability ?? 'all'
const byCapVerdict = (l: Record<string, string>) => `${l.capability ?? 'all'} ${l.verdict ?? ''}`.trim()
const byModel = (l: Record<string, string>) => l.model ?? 'all'

function ReviewerStats() {
  const [params, setParams] = useSearchParams()
  const range = RANGES.includes(params.get('range') as (typeof RANGES)[number]) ? (params.get('range') as string) : '7d'
  const probe = useMetricRange('review_verdicts', range)
  const unavailable = probe.error instanceof ApiError && probe.error.status === 503
  const setRange = (r: string) => setParams((p) => { const n = new URLSearchParams(p); n.set('range', r); return n }, { replace: true })
  return (
    <>
      <FilterCard>
        <Field label="Range" htmlFor="q-range" cols={{ sm: 6, lg: 2 }}>
          <CFormSelect id="q-range" value={range} onChange={(e) => setRange(e.target.value)}>
            <option value="7d">7 days</option>
            <option value="30d">30 days</option>
          </CFormSelect>
        </Field>
      </FilterCard>
      {unavailable ? (
        <CAlert color="info">
          Reviewer stats need Prometheus: <span className="mono">gateway.prometheus_url</span> is not set, or Prometheus did not answer.
          The eval runs do not need it.
        </CAlert>
      ) : probe.error ? (
        <ErrorAlert error={probe.error} />
      ) : (
        <>
          <p className="small text-body-secondary">
            One point per day, each counting the day before it. A Prometheus that keeps less than 30 days (15 is its default; the Compose one keeps 35) shows only part of the 30-day range.
          </p>
          <Metric name="review_verdicts" range={range} title="Verdicts by capability" label={byCapVerdict} format={count} />
          <Metric name="review_rework_ratio" range={range} title="Rework ratio by capability" label={byCap} format={percent} />
          <Metric name="review_fail_ratio" range={range} title="Fail ratio by capability" label={byCap} format={percent} />
          <Metric name="job_truncations" range={range} title="Truncated attempts by capability" label={byCap} format={count} />
          <Metric name="llm_fallbacks" range={range} title="Fallbacks by model" label={byModel} format={count} />
          <Metric name="llm_retries" range={range} title="Retries by model" label={byModel} format={count} />
        </>
      )}
    </>
  )
}

// --------------------------------------------------------------------------- page

export default function Quality() {
  const [params, setParams] = useSearchParams()
  const tab: Tab = params.get('tab') === 'reviewer' ? 'reviewer' : 'runs'
  const setTab = (t: Tab) => setParams(new URLSearchParams({ tab: t }), { replace: true })
  return (
    <>
      <PageHeader title="Quality" />
      <CNav variant="tabs" role="tablist" className="mb-3">
        {TABS.map((t) => (
          <CNavItem key={t.id} role="presentation">
            <CNavLink as="button" type="button" role="tab" aria-selected={tab === t.id} active={tab === t.id} onClick={() => setTab(t.id)}>
              {t.label}
            </CNavLink>
          </CNavItem>
        ))}
      </CNav>
      {tab === 'runs' ? <EvalRuns /> : <ReviewerStats />}
    </>
  )
}
