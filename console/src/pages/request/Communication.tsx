// How the agents of one Request worked together (plan Phase A, CM-1..4): the plan DAG, a swimlane of attempts and the
// messages between the Manager and its Workers, with an inspector for the selected Job. Loaded lazily by RequestDetail
// so the other pages do not carry it. Everything comes from `GET /v1/requests/{id}?detail=true`; live updates come
// from the Request's event stream, which refreshes that query.
import { CButton, CButtonGroup, CCol, CRow } from '@coreui/react'
import { useMemo, useRef, useState, type KeyboardEvent, type ReactNode } from 'react'
import type { JobState, JobView, RequestView } from '../../api/types'
import { callTime, handoffLabel, reviewBadge } from '../../lib/debug'
import {
  MANAGER_LANE, attemptBars, buildFlow, buildMessages, buildTimeline, type Bar, type FlowNode, type Message,
} from '../../lib/flow'
import { num } from '../../lib/format'
import { CopyButton, Section, StatusBadge } from '../../ui/parts'

export type CommTab = 'flow' | 'timeline' | 'messages'

const took = (ms: number): string => (ms < 1000 ? `${Math.round(ms)}ms` : ms < 60_000 ? `${(ms / 1000).toFixed(1)}s` : `${Math.floor(ms / 60_000)}m ${Math.round((ms % 60_000) / 1000)}s`)
const clock = (at: number): string => (Number.isFinite(at) ? new Date(at).toLocaleTimeString() : '–')

/** Enter or Space on a focusable SVG shape acts like a click. */
const activate = (fn: () => void) => (e: KeyboardEvent) => {
  if (e.key === 'Enter' || e.key === ' ') {
    e.preventDefault()
    fn()
  }
}

const stateClass = (s: JobState): string => `st-${s}`

// ---- Flow (DAG)

const NODE_W = 172
const NODE_H = 76
const COL_GAP = 72
const ROW_GAP = 22
const PAD = 16

const nodeX = (layer: number) => PAD + layer * (NODE_W + COL_GAP)
const nodeY = (row: number) => PAD + row * (NODE_H + ROW_GAP)

function DagNode({ n, selected, onSelect, x, y }: { n: FlowNode; selected: boolean; onSelect: (id: string) => void; x: number; y: number }) {
  const review = reviewBadge(n.job)  // das-trace-debug Req 9.1: an icon and a word, not colour alone
  const label = `Job ${n.id}, ${n.state}${n.capabilities.length ? `, ${n.capabilities.join(' ')}` : ''}${n.workerId ? `, worker ${n.workerId}` : ''}${review ? `, review ${review.text}` : ''}`
  // The button is the box alone, and the drawn words sit beside it: its name is the label, and axe checks that a
  // control's visible words are part of its name (das-quality Req 8), which words laid out on a card are not.
  return (
    <g className={`flow-node ${stateClass(n.state)}${selected ? ' selected' : ''}${n.current ? '' : ' replaced'}`} transform={`translate(${x},${y})`}>
      <g
        className="flow-hit"
        role="button"
        tabIndex={0}
        aria-label={label}
        aria-pressed={selected}
        onClick={() => onSelect(n.id)}
        onKeyDown={activate(() => onSelect(n.id))}
      >
        <rect width={NODE_W} height={NODE_H} rx={8} />
      </g>
      <g className="flow-words" aria-hidden="true">
        <text x={10} y={20} className="flow-id">{n.id}</text>
        <text x={NODE_W - 10} y={20} textAnchor="end" className="flow-state">{n.state}{n.attempt > 1 ? ` ⟳${n.attempt}` : ''}</text>
        <text x={10} y={38} className="flow-meta">{n.capabilities.join(', ') || (n.current ? '–' : 'replaced by replan')}</text>
        <text x={10} y={54} className="flow-meta">{n.workerId ?? 'no worker yet'}{n.generation > 0 ? ` · replan ${n.generation}` : ''}</text>
        {review && <text x={10} y={69} className={`flow-review tone-${review.tone}`}>review {review.text}</text>}
      </g>
    </g>
  )
}

const edge = (x1: number, y1: number, x2: number, y2: number) => {
  const mid = (x1 + x2) / 2
  return `M${x1},${y1} C${mid},${y1} ${mid},${y2} ${x2},${y2}`
}

type Pos = Map<string, { x: number; y: number }>

/** The dependency edges, each labelled with how the dependent Job was handed the result (das-trace-debug Req 9.3). */
function DagEdges({ edges, pos, jobs, selected }: { edges: { from: string; to: string }[]; pos: Pos; jobs: Map<string, JobView>; selected: string | null }) {
  return (
    <>
      {edges.map((e) => {
        const a = pos.get(e.from)
        const b = pos.get(e.to)
        if (!a || !b) return null
        const hot = selected === e.from || selected === e.to
        const handed = handoffLabel(e.from, jobs.get(e.to))
        const [x1, y1, x2, y2] = [a.x + NODE_W, a.y + NODE_H / 2, b.x, b.y + NODE_H / 2]
        return (
          <g key={`${e.from}>${e.to}`}>
            <path className={`flow-edge${hot ? ' hot' : ''}`} d={edge(x1, y1, x2, y2)} markerEnd="url(#flow-arrow)" />
            {handed && <text className="flow-edge-label" x={(x1 + x2) / 2} y={(y1 + y2) / 2 - 5} textAnchor="middle">{handed}</text>}
          </g>
        )
      })}
    </>
  )
}

export function FlowView({ view, selected, onSelect }: { view: RequestView; selected: string | null; onSelect: (id: string) => void }) {
  const flow = useMemo(() => buildFlow(view), [view])
  const jobs = useMemo(() => new Map(view.jobs.map((j) => [j.job_id, j])), [view.jobs])
  if (flow.nodes.length === 0 && flow.replaced.length === 0) return <p className="text-body-secondary mb-0">Not planned yet.</p>
  const pos = new Map(flow.nodes.map((n) => [n.id, { x: nodeX(n.layer), y: nodeY(n.row) }]))
  const finalX = nodeX(flow.layers)
  const showFinal = view.status === 'Completed' && flow.nodes.length > 0
  const sinks = flow.nodes.filter((n) => !flow.nodes.some((o) => o.dependsOn.includes(n.id)))
  const width = PAD * 2 + (flow.layers + (showFinal ? 1 : 0)) * (NODE_W + COL_GAP) - COL_GAP
  const height = PAD * 2 + Math.max(1, flow.rows) * (NODE_H + ROW_GAP) - ROW_GAP
  return (
    <div className="d-grid gap-3">
      <div className="flow-scroll">
        <svg className="flow-svg" width={width} height={height} role="group" aria-label="Plan graph">
          <defs>
            <marker id="flow-arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
              <path d="M0,0 L10,5 L0,10 z" className="flow-arrowhead" />
            </marker>
          </defs>
          <DagEdges edges={flow.edges} pos={pos} jobs={jobs} selected={selected} />
          {showFinal && sinks.map((s) => {
            const a = pos.get(s.id)
            return a ? <path key={`${s.id}>final`} className="flow-edge" d={edge(a.x + NODE_W, a.y + NODE_H / 2, finalX, PAD + NODE_H / 2)} markerEnd="url(#flow-arrow)" /> : null
          })}
          {flow.nodes.map((n) => {
            const p = pos.get(n.id)
            return p ? <DagNode key={n.id} n={n} x={p.x} y={p.y} selected={selected === n.id} onSelect={onSelect} /> : null
          })}
          {showFinal && (
            <g className="flow-node flow-final" transform={`translate(${finalX},${PAD})`}>
              <rect width={NODE_W} height={NODE_H} rx={8} />
              <text x={10} y={20} className="flow-id">Final answer</text>
              <text x={10} y={40} className="flow-meta">Summarizer (Manager)</text>
            </g>
          )}
        </svg>
      </div>
      <ReplacedStrip nodes={flow.replaced} selected={selected} onSelect={onSelect} />
      <Legend />
    </div>
  )
}

/** Jobs a replan replaced: no plan entry is left for them, so they sit in a row of their own. */
function ReplacedStrip({ nodes, selected, onSelect }: { nodes: FlowNode[]; selected: string | null; onSelect: (id: string) => void }) {
  if (nodes.length === 0) return null
  return (
    <div>
      <div className="eyebrow mb-2">Replaced by a replan ({nodes.length})</div>
      <div className="flow-scroll">
        <svg className="flow-svg" width={PAD * 2 + nodes.length * (NODE_W + 16) - 16} height={NODE_H + PAD * 2} role="group" aria-label="Jobs replaced by a replan">
          {nodes.map((n, i) => <DagNode key={n.id} n={n} x={PAD + i * (NODE_W + 16)} y={PAD} selected={selected === n.id} onSelect={onSelect} />)}
        </svg>
      </div>
    </div>
  )
}

function Legend() {
  const states: JobState[] = ['Waiting', 'Ready', 'Dispatched', 'Succeeded', 'Failed', 'TimedOut', 'Skipped', 'Cancelled']
  return (
    <div className="flow-legend small text-body-secondary d-flex flex-wrap gap-3" aria-hidden="true">
      {states.map((s) => <span key={s} className={stateClass(s)}><i />{s}</span>)}
      <span>⟳n = attempt n</span>
    </div>
  )
}

// ---- Timeline (swimlane)

const LANE_H = 34
const LABEL_W = 132
const BASE_W = 760
const AXIS_H = 22
const ZOOMS = [0.5, 1, 2, 4, 8]

/** `now` is when the view was fetched: a running attempt's bar ends there, and grows at each refresh. */
export function TimelineView({ view, selected, onSelect, now }: { view: RequestView; selected: string | null; onSelect: (id: string) => void; now: number }) {
  const tl = useMemo(() => buildTimeline(view, now), [view, now])
  const [zoom, setZoom] = useState(1)
  if (tl.bars.length === 0 && tl.markers.length === 0) return <p className="text-body-secondary mb-0">Nothing has run yet.</p>
  const span = tl.end - tl.start
  const plotW = BASE_W * ZOOMS[zoom]
  const x = (t: number) => LABEL_W + ((t - tl.start) / span) * plotW
  const width = LABEL_W + plotW + PAD
  const height = AXIS_H + tl.lanes.length * LANE_H + 4
  const laneY = (lane: string) => AXIS_H + tl.lanes.indexOf(lane) * LANE_H
  const ticks = Array.from({ length: 6 }, (_, i) => tl.start + (span * i) / 5)
  return (
    <div className="d-grid gap-2">
      <div className="d-flex align-items-center gap-2">
        <CButtonGroup size="sm" role="group" aria-label="Zoom">
          <CButton color="secondary" variant="outline" disabled={zoom === 0} onClick={() => setZoom((z) => z - 1)} aria-label="Zoom out">−</CButton>
          <CButton color="secondary" variant="outline" onClick={() => setZoom(1)} aria-label={`Reset zoom, now ${ZOOMS[zoom]} times`}><span aria-hidden="true">{ZOOMS[zoom]}×</span></CButton>
          <CButton color="secondary" variant="outline" disabled={zoom === ZOOMS.length - 1} onClick={() => setZoom((z) => z + 1)} aria-label="Zoom in">+</CButton>
        </CButtonGroup>
        <span className="small text-body-secondary">Total {took(span)} · scroll sideways to pan · a lighter bar is an attempt waiting for a Worker</span>
      </div>
      <div className="flow-scroll">
        <svg className="tl-svg" width={width} height={height} role="group" aria-label="Timeline by agent">
          {ticks.map((t) => (
            <g key={t}>
              <line className="tl-grid" x1={x(t)} x2={x(t)} y1={AXIS_H - 4} y2={height} />
              <text className="tl-tick" x={x(t)} y={12} textAnchor="middle">{took(t - tl.start)}</text>
            </g>
          ))}
          {tl.lanes.map((lane, i) => (
            <g key={lane}>
              {i % 2 === 1 && <rect className="tl-band" x={0} y={laneY(lane)} width={width} height={LANE_H} />}
              <text className="tl-lane" x={8} y={laneY(lane) + LANE_H / 2 + 4}>{lane}</text>
            </g>
          ))}
          {tl.markers.map((m) => (
            <g key={`${m.label}-${m.at}`} className={`tl-marker tone-${m.tone}`}>
              <line x1={x(m.at)} x2={x(m.at)} y1={laneY(MANAGER_LANE) + 4} y2={height} />
              <rect x={x(m.at) - 3} y={laneY(MANAGER_LANE) + 9} width={6} height={16} rx={2} />
              <text x={x(m.at) + 6} y={laneY(MANAGER_LANE) + 22}>{m.label}</text>
            </g>
          ))}
          <TimelineBars bars={tl.bars} x={x} laneY={laneY} now={now} selected={selected} onSelect={onSelect} />
        </svg>
      </div>
    </div>
  )
}

const NEXT_KEYS: Record<string, number> = { ArrowRight: 1, ArrowDown: 1, ArrowLeft: -1, ArrowUp: -1 }

/** The bars with one tab stop (das-quality Req 8.8): Tab reaches the Timeline once, the arrow keys move from bar to
 * bar, Home and End jump to the first and the last, Enter or Space opens the inspector. */
function TimelineBars({ bars, x, laneY, now, selected, onSelect }: { bars: Bar[]; x: (t: number) => number; laneY: (lane: string) => number; now: number; selected: string | null; onSelect: (id: string) => void }) {
  const [active, setActive] = useState(0)
  const group = useRef<SVGGElement>(null)
  const current = Math.min(active, bars.length - 1)
  const move = (e: KeyboardEvent) => {
    const next = e.key === 'Home' ? 0 : e.key === 'End' ? bars.length - 1 : NEXT_KEYS[e.key] === undefined ? null : current + NEXT_KEYS[e.key]
    if (next === null || next < 0 || next >= bars.length) return
    e.preventDefault()
    setActive(next)
    group.current?.querySelectorAll<SVGGElement>('.tl-bar')[next]?.focus()
  }
  return (
    <g ref={group} onKeyDown={move}>
      {bars.map((b, i) => (
        <TimelineBar key={`${b.jobId}#${b.attempt}`} b={b} x={x} y={laneY(b.lane)} now={now} selected={selected === b.jobId} onSelect={onSelect} tabStop={i === current} onFocus={() => setActive(i)} />
      ))}
    </g>
  )
}

function TimelineBar({ b, x, y, now, selected, onSelect, tabStop, onFocus }: { b: Bar; x: (t: number) => number; y: number; now: number; selected: boolean; onSelect: (id: string) => void; tabStop: boolean; onFocus: () => void }) {
  const end = b.end ?? now
  const x1 = x(b.start)
  const x2 = Math.max(x(end), x1 + 4)
  const xd = b.dispatchedAt !== null ? Math.min(x(b.dispatchedAt), x2) : x1
  const label = `Job ${b.jobId} attempt ${b.attempt} on ${b.lane}: ${b.end === null ? 'still running' : b.outcome}, ${took(end - b.start)}`
  return (
    <g
      className={`tl-bar ${stateClass(b.end === null ? 'Dispatched' : b.outcome)}${selected ? ' selected' : ''}`}
      role="button"
      tabIndex={tabStop ? 0 : -1}
      aria-label={label}
      aria-pressed={selected}
      onFocus={onFocus}
      onClick={() => onSelect(b.jobId)}
      onKeyDown={activate(() => onSelect(b.jobId))}
    >
      <title>{label}</title>
      {xd > x1 && <rect className="tl-wait" x={x1} y={y + 7} width={xd - x1} height={LANE_H - 14} rx={3} />}
      <rect x={xd} y={y + 6} width={Math.max(4, x2 - xd)} height={LANE_H - 12} rx={3} />
      <text x={xd + 5} y={y + LANE_H / 2 + 4}>{b.jobId}{b.attempt > 1 ? ` ⟳${b.attempt}` : ''}</text>
    </g>
  )
}

// ---- Messages

const preview = (s: string, n = 280) => (s.length > n ? `${s.slice(0, n)}…` : s)

function MessageItem({ m, selected, onSelect }: { m: Message; selected: boolean; onSelect: (id: string) => void }) {
  const fromManager = m.kind === 'dispatch'
  const who = fromManager ? `Manager → ${m.to}` : `${m.from} → Manager`
  let body: ReactNode
  if (m.kind === 'dispatch') {
    const deps = m.job.depends_on
    body = (
      <>
        <div className="small text-body-secondary mb-1">
          {m.job.capabilities.join(', ')}{deps.length ? ` · reads the output of ${deps.join(', ')}` : ''}
        </div>
        <div className="msg-text">{preview(m.job.instruction)}</div>
      </>
    )
  } else if (m.kind === 'result') {
    body = (
      <>
        <div className="small text-body-secondary mb-1">
          <StatusBadge status={m.result.status} /> {num(m.result.usage.input_tokens)} in / {num(m.result.usage.output_tokens)} out · {took(m.result.duration_ms)}
        </div>
        <div className="msg-text">{preview(m.result.content || m.result.error || '(empty)')}</div>
      </>
    )
  } else {
    body = <div className="msg-text text-danger">{m.error}</div>
  }
  return (
    <li className={`msg ${fromManager ? 'msg-out' : 'msg-in'}${selected ? ' selected' : ''}`}>
      <button type="button" className="msg-button" onClick={() => onSelect(m.jobId)} aria-pressed={selected}>
        <div className="d-flex flex-wrap gap-2 align-items-baseline mb-1">
          <b>{who}</b>
          <span className="mono small">{m.jobId}{m.attempt > 1 ? ` · attempt ${m.attempt}` : ''}</span>
          <span className="small text-body-secondary ms-auto">{clock(m.at)}</span>
        </div>
        {body}
      </button>
    </li>
  )
}

export function MessagesView({ view, selected, onSelect }: { view: RequestView; selected: string | null; onSelect: (id: string) => void }) {
  const messages = useMemo(() => buildMessages(view), [view])
  if (messages.length === 0) return <p className="text-body-secondary mb-0">No messages yet.</p>
  return (
    <ol className="msg-list" aria-label="Messages between agents">
      {messages.map((m, i) => <MessageItem key={`${m.kind}-${m.jobId}-${m.attempt}-${i}`} m={m} selected={selected === m.jobId} onSelect={onSelect} />)}
    </ol>
  )
}

// ---- Inspector

function AttemptList({ attempts, now }: { attempts: Bar[]; now: number }) {
  if (attempts.length === 0) return null
  return (
    <div>
      <div className="eyebrow mb-1">Attempts</div>
      <ul className="list-unstyled small mb-0">
        {attempts.map((a) => (
          <li key={a.attempt}>#{a.attempt} · {a.lane} · {a.end === null ? 'running' : a.outcome} · {took((a.end ?? now) - a.start)}</li>
        ))}
      </ul>
    </div>
  )
}

// das-trace-debug Req 9.1, 9.2: the verdicts, the brief, the handoff and the LLM calls. Every text from a model or the
// Request is shown as text, never as HTML.

function Reviews({ job }: { job: JobView }) {
  const reviews = [...(job.reviews ?? [])].sort((a, b) => a.attempt - b.attempt)
  if (reviews.length === 0) return null
  return (
    <div>
      <div className="eyebrow mb-1">Reviews</div>
      <ul className="list-unstyled small mb-0 d-grid gap-2">
        {reviews.map((r) => (
          <li key={r.attempt}>
            <div>
              #{r.attempt} · <StatusBadge status={r.verdict} tone={r.verdict === 'pass' ? 'success' : r.verdict === 'fail' ? 'danger' : r.verdict === 'rework' ? 'warning' : 'secondary'} />
              <span className="text-body-secondary"> → {r.effect}{r.model ? ` · ${r.model}` : ''}</span>
            </div>
            {r.feedback && <pre className="block mb-0">{r.feedback}</pre>}
          </li>
        ))}
      </ul>
    </div>
  )
}

function Brief({ job }: { job: JobView }) {
  const b = job.brief
  if (!b) return null
  const notes = [
    b.goal_cut ? `goal cut to ${num(Math.min(b.goal_chars, b.goal.length))} of ${num(b.goal_chars)} shown${b.request_text_sent ? ', the whole Request was sent for read_request' : ''}` : null,
    b.retry_after_truncation ? 'retry after a cut-off reply' : null,
  ].filter(Boolean)
  return (
    <div>
      <div className="eyebrow mb-1">Brief (attempt {num(job.attempt)})</div>
      <dl className="row mb-1 small">
        <dt className="col-5 fw-normal text-body-secondary">Role</dt><dd className="col-7">{b.role}</dd>
        <dt className="col-5 fw-normal text-body-secondary">Date</dt><dd className="col-7">{b.now}</dd>
        <dt className="col-5 fw-normal text-body-secondary">Goal sent</dt><dd className="col-7">{num(b.goal_chars)} characters</dd>
      </dl>
      {notes.length > 0 && <div className="small text-body-secondary mb-1">{notes.join(' · ')}</div>}
      <pre className="block">{b.goal}{b.goal.length < b.goal_chars ? ' …' : ''}</pre>
      {b.done_when && <><div className="small text-body-secondary">Done when</div><ul className="small mb-1">{b.done_when.map((d) => <li key={d}>{d}</li>)}</ul></>}
      {b.requirements && <><div className="small text-body-secondary">Requirements</div><ol className="small mb-1">{b.requirements.map((r) => <li key={r}>{r}</li>)}</ol></>}
      {b.review_feedback && <><div className="small text-body-secondary">Reviewer feedback sent</div><pre className="block">{b.review_feedback}</pre></>}
    </div>
  )
}

function Handoff({ job }: { job: JobView }) {
  const h = job.handoff
  if (!h) return null
  return (
    <div>
      <div className="eyebrow mb-1">Handoff</div>
      <table className="table table-sm small mb-1">
        <thead><tr><th scope="col">From</th><th scope="col">Shown</th><th scope="col" className="text-end">Bytes</th><th scope="col" className="text-end">Reads</th></tr></thead>
        <tbody>
          {h.deps.map((d) => (
            <tr key={d.job_id}>
              <td className="mono">{d.job_id}</td>
              <td>{d.shown === 'full' ? 'full' : `${d.shown} ✂`}</td>
              <td className="text-end">{num(d.shown_bytes)} / {num(d.bytes)}</td>
              <td className="text-end">{num(d.reads)}</td>
            </tr>
          ))}
        </tbody>
      </table>
      {h.request_reads > 0 && <div className="small text-body-secondary">read_request calls: {num(h.request_reads)}</div>}
    </div>
  )
}

function LlmCalls({ job }: { job: JobView }) {
  const calls = job.llm_calls ?? []
  const totals = job.llm_totals
  if (calls.length === 0) return null
  return (
    <div>
      <div className="eyebrow mb-1">LLM calls (attempt {num(job.attempt)})</div>
      <div className="table-responsive">
        <table className="table table-sm small mb-1">
          <thead>
            <tr>
              <th scope="col">Kind</th><th scope="col">Model</th><th scope="col" className="text-end">Tokens</th>
              <th scope="col" className="text-end">Cost</th><th scope="col" className="text-end">Time</th>
              <th scope="col" className="text-end">Retries</th><th scope="col" className="text-end">Tools</th>
            </tr>
          </thead>
          <tbody>
            {calls.map((c, i) => (
              <tr key={i}>
                <td>{c.kind}{c.outcome && c.outcome !== 'success' ? <span className="text-danger"> · {c.outcome}</span> : null}</td>
                <td className="text-break">{c.model ?? '–'}{c.fallback ? <span title="Fallback model"> (fallback)</span> : null}</td>
                <td className="text-end">{num(c.input_tokens)} / {num(c.output_tokens)}</td>
                <td className="text-end">{c.cost ?? '–'}</td>
                <td className="text-end">{callTime(c.duration_ms)}</td>
                <td className="text-end">{c.retries ?? '–'}</td>
                <td className="text-end">{c.tool_calls ?? '–'}</td>
              </tr>
            ))}
          </tbody>
          {totals && (
            <tfoot>
              <tr className="fw-semibold">
                <td colSpan={2}>Total, {num(totals.calls)} calls</td>
                <td className="text-end">{num(totals.input_tokens)} / {num(totals.output_tokens)}</td>
                <td className="text-end">{totals.cost ?? '–'}</td>
                <td className="text-end">{callTime(totals.duration_ms)}</td>
                <td colSpan={2} />
              </tr>
            </tfoot>
          )}
        </table>
      </div>
      {(job.llm_calls_dropped ?? 0) > 0 && <div className="small text-body-secondary">{num(job.llm_calls_dropped ?? 0)} more calls were not listed.</div>}
    </div>
  )
}

export function Inspector({ view, jobId, onSelect, now }: { view: RequestView; jobId: string | null; onSelect: (id: string) => void; now: number }) {
  const bars = useMemo(() => attemptBars(view.transitions), [view.transitions])
  if (!jobId) return <p className="text-body-secondary small mb-0">Select a Job in the graph, the timeline or the messages to see what it was asked and what it answered.</p>
  const job = view.jobs.find((j) => j.job_id === jobId)
  const attempts = bars.filter((b) => b.jobId === jobId)
  const readers = view.jobs.filter((j) => j.depends_on?.includes(jobId)).map((j) => j.job_id)
  const link = (id: string) => (
    <button key={id} type="button" className="id-button me-2" style={{ cursor: 'pointer' }} onClick={() => onSelect(id)}>{id}</button>
  )
  const res = job?.result ?? null
  const failure = res?.error ?? job?.reason ?? null
  return (
    <div className="d-grid gap-3 inspector">
      <div className="d-flex flex-wrap align-items-center gap-2">
        <span className="mono fw-semibold">{jobId}</span>
        {job ? <StatusBadge status={job.state} /> : <StatusBadge status="replaced" tone="secondary" />}
      </div>
      {!job && <p className="small text-body-secondary mb-0">A replan replaced this Job. The Gateway keeps only its transitions, not what it was asked or answered.</p>}
      {job && (
        <dl className="row mb-0 small">
          <dt className="col-5 fw-normal text-body-secondary">Capabilities</dt><dd className="col-7">{job.capabilities.join(', ') || '–'}</dd>
          <dt className="col-5 fw-normal text-body-secondary">Worker</dt><dd className="col-7 text-break">{job.worker_id ?? '–'}</dd>
          <dt className="col-5 fw-normal text-body-secondary">Attempt</dt><dd className="col-7">{num(job.attempt)}</dd>
          <dt className="col-5 fw-normal text-body-secondary">Reads from</dt><dd className="col-7">{job.depends_on.length ? job.depends_on.map(link) : '–'}</dd>
          <dt className="col-5 fw-normal text-body-secondary">Read by</dt><dd className="col-7">{readers.length ? readers.map(link) : '–'}</dd>
          {res && <><dt className="col-5 fw-normal text-body-secondary">Tokens</dt><dd className="col-7">{num(res.usage.input_tokens)} in / {num(res.usage.output_tokens)} out</dd></>}
          {res && <><dt className="col-5 fw-normal text-body-secondary">Took</dt><dd className="col-7">{took(res.duration_ms)}</dd></>}
        </dl>
      )}
      <AttemptList attempts={attempts} now={now} />
      {job && (
        <div>
          <div className="d-flex align-items-center"><div className="eyebrow me-auto">Instruction (Manager → Worker)</div><CopyButton text={job.instruction} label="Copy instruction" /></div>
          <pre className="block">{job.instruction}</pre>
        </div>
      )}
      {res && (
        <div>
          <div className="d-flex align-items-center"><div className="eyebrow me-auto">Result, attempt {res.attempt} ({res.status})</div><CopyButton text={res.content} label="Copy result" /></div>
          <pre className="block">{res.content || '(empty)'}</pre>
        </div>
      )}
      {job && !res && <div className="small text-body-secondary">No result yet.</div>}
      {failure && <div className="small text-danger">{failure}</div>}
      {job && <Reviews job={job} />}
      {job && <Brief job={job} />}
      {job && <Handoff job={job} />}
      {job && <LlmCalls job={job} />}
    </div>
  )
}

// ---- the tabs' body

export default function Communication({ view, tab, selected, onSelect, now }: { view: RequestView; tab: CommTab; selected: string | null; onSelect: (id: string) => void; now: number }) {
  const title = tab === 'flow' ? 'Plan graph' : tab === 'timeline' ? 'Timeline' : 'Messages'
  return (
    <CRow className="g-3">
      <CCol xl={8}>
        <Section title={title}>
          {tab === 'flow' && <FlowView view={view} selected={selected} onSelect={onSelect} />}
          {tab === 'timeline' && <TimelineView view={view} selected={selected} onSelect={onSelect} now={now} />}
          {tab === 'messages' && <MessagesView view={view} selected={selected} onSelect={onSelect} />}
        </Section>
      </CCol>
      <CCol xl={4}>
        <div className="inspector-sticky">
          <Section title="Inspector">
            <Inspector view={view} jobId={selected} onSelect={onSelect} now={now} />
          </Section>
        </div>
      </CCol>
    </CRow>
  )
}
