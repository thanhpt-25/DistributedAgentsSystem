# Design Document: DAS Console v2 Phase F, Quality and Finish

## Where the data comes from

```text
Manager ── review verdict ───────► das_review_verdicts_total{capability, verdict} ─► Prometheus       (F1)
Gateway ── GET /v1/admin/metrics?name=&range= ── query_range, step 1d ─────────────► Reviewer stats   (F1, F3)
das eval-answers --record ─┐
das eval-runs import ──────┴► POST /v1/admin/eval-runs ─► eval_run_put.lua ─► das:evalrun:*           (F2)
Gateway ── GET /v1/admin/eval-runs[/{id}] ─────────────────────────────────────────► Eval runs tab    (F2, F3)
Browser ── two GET /v1/requests/{id}?detail=true ── Job_Pairing ───────────────────► Compare view     (F4)
```

F5 and F6 change only the console and its tests; F7 only the chart and the kind suite. No transport message, event,
stored Job or Request field changes in any step.

### What differs from the plan and the analysis, and why

| Plan or analysis | Here | Why |
|---|---|---|
| `GET /v1/admin/eval-runs` with the scope `read` (plan section 6) | Operator-only routes, one to write and two to read | Q-F2 (2027-01-02) |
| "21 reports" in `docs/benchmarks/` to import | 19 Answer_Reports; the two files of `gemma-local/` are skipped | Those two are a Request view and a concurrency sample, not Answer_Reports |
| Eval run stored as one JSON document | A hash with the report kept as the bytes received | `cjson` in the script would rewrite the floats of the report (14 significant digits) |
| Quality stories QL-1, QL-2 and the comparison CM-8 in Phase E (plan 4.2, 4.7, 7.1) | Phase F | The plan's own section 8 puts them in F; corrected in F0 |

## F1: verdicts by Capability and range queries

The driver's `_review` already knows the Job; it passes `self._routing_cap(effect.job_id) or "none"` to
`metrics.review_verdict(verdict, capability)`. The catalog entry gets the labels `("capability", "verdict")`; the
capability values are free, as for `das_job_truncated_total`, so the number of series stays at Capabilities × 4.

`Prometheus.query` gains `query_range(name, seconds)`: `GET {url}/api/v1/query_range` with `start = now - seconds`,
`end = now` and `step = 86400`, `now` from the Gateway's clock (the same `Clock` the app already has). A new pure
`matrix_view(payload)` turns a `matrix` reply into `[{labels, values: [[iso, float|null]]}]`, with the same `NaN`
and infinity rule as `series_view`. `RANGES = {"7d": 604_800, "30d": 2_592_000}`.

New Named_Queries (each point counts the day before it):

| Name | PromQL |
|---|---|
| `review_verdicts` | `sum by (capability, verdict) (increase(das_review_verdicts_total[1d]))` |
| `review_rework_ratio` | `sum by (capability) (increase(das_review_verdicts_total{verdict="rework"}[1d])) / sum by (capability) (increase(das_review_verdicts_total[1d]))` |
| `review_fail_ratio` | the same with `verdict="fail"` |
| `job_truncations` | `sum by (capability) (increase(das_job_truncated_total[1d]))` |
| `llm_fallbacks` | `sum by (model) (increase(das_llm_fallbacks_total[1d]))` |
| `llm_retries` | `sum by (model) (increase(das_llm_retries_total[1d]))` |

A ratio over a day with no verdict is `NaN` in Prometheus and `null` in the answer, which the chart shows as a gap.
The four existing names keep their windows; with `range` they are evaluated at each daily step like the others.

## F2: eval runs

### Redis keys

| Key | Type | Content | Written by |
|---|---|---|---|
| `das:evalruns` | sorted set | member run id, score `recorded_at` in ms | `eval_run_put.lua` |
| `das:evalrun:{id}` | hash | `meta` (JSON from the Gateway), `report` (as serialized once), `at` (ms), `digest` | `eval_run_put.lua` |
| `das:evalruns:digests` | hash | field digest, value run id | `eval_run_put.lua` |

None of them has a TTL or a tenant twin, and `purge_request`, retention and `delete_request` never touch them.

### `eval_run_put.lua`

```text
KEYS[1] = das:evalruns   KEYS[2] = das:evalruns:digests   KEYS[3] = das:evalrun:{id}
ARGV[1] = id   ARGV[2] = digest   ARGV[3] = meta JSON   ARGV[4] = report   ARGV[5] = keep (200)
```

1. `HGET digests digest`: when it names a run that still exists, return `{"EXISTS", id, at}`.
2. `TIME` → `at` in ms. `HSET run meta, report, at, digest`; `ZADD runs at id`; `HSET digests digest id`.
3. While `ZCARD runs > keep`: take the lowest member, `HGET` its digest, `DEL` its hash, `HDEL` the digest, `ZREM` it.
4. Return `{"OK", id, at}`.

The script never decodes `report` (Req 3.7). It derives nothing from `meta` either: the Gateway builds `meta`, and the
trimmed runs are found through the sorted set. The removal of old runs uses the run's own `digest` field, so a digest
never points at a removed run. `das:evalrun:{id}` is passed in KEYS; the keys of removed runs are built in the script
from the prefix of `KEYS[3]`, as `purge_request` derives its per-Request keys (a single Redis, not Redis Cluster,
which DAS does not support).

### The route

`POST /v1/admin/eval-runs` reads the raw body and checks its size before parsing it, as `parse_body` of the config
routes does (128 KB for the report plus 4 KB of labels). It validates the body with a pydantic model of the
Answer_Report that accepts extra fields (older and newer reports differ: `by_kind` exists only since the hard set),
serializes the `report` member once with `json.dumps(..., ensure_ascii=False, separators=(",", ":"))` (Python keeps
every float as it was parsed), and computes `digest = sha256(report bytes + canonical labels)`. Those report bytes
are what the script stores and what the read route returns. `meta` holds the id, the labels and the summary totals
of Req 4.2, so the list never reads a report. Ids are `er_` and 16 random hexadecimal characters.

`GET /v1/admin/eval-runs`: `ZREVRANGE das:evalruns 0 199`, then one pipeline of `HMGET meta at` for those ids,
filtered in Python by `task_set` and `mode`, cut to `limit`. 200 small `meta` values are read at most.
`GET /v1/admin/eval-runs/{id}`: one `HMGET meta report at`; the report is sent as stored.

New modules: `das/gateway/evalruns.py` (routes and pure views), `das/ops/evalruns.py` (the pure validation, digest and
summary), the script in `das/state/lua/`, and `StateStore.put_eval_run`, `eval_runs`, `eval_run`.

### The commands

`--record` reuses the Gateway client of `das eval-answers` (`httpx`, the same timeouts). `das eval-runs import` lives
in `das/eval/runs_command.py`; a file is an Answer_Report when it parses and has `tasks` and `totals.mode`. The
docs give the import line for the 19 reports ordered by the date of the commit that added each file
(`git log --diff-filter=A --format=%cI -- FILE`), since the reports carry no run date and the Quality page orders
runs by `recorded_at`.

## F3: the Quality page

`src/pages/Quality.tsx`, lazy like the other Operator pages, behind `RequireOperator`, with
`src/pages/quality/EvalRuns.tsx` and `ReviewerStats.tsx`. Pure helpers in `src/lib/quality.ts`: the per-task join of
two reports by task id, the score deltas, and the reshaping of a range series into Chart.js datasets and into the table
alternative. The comparison of two runs is `#/quality?tab=runs&a=<id>&b=<id>`, so it can be shared. Charts use the
existing `@coreui/react-chartjs`. The mock gateway serves two reports copied from `docs/benchmarks/eval-hard/` and a
canned range answer for each new name.

## F4: the Compare view

`src/pages/Compare.tsx` with `src/lib/compare.ts`:

```ts
pairJobs(a: Job[], b: Job[]): { pairs: [Job, Job][]; onlyA: Job[]; onlyB: Job[] }
```

The key of a Job is its Capabilities sorted and joined; within a key, Jobs pair by their position in the plan (the
order the plan lists them, which is the planner's order), and the final Jobs pair first, whatever their Capabilities.
Replaced Jobs (a replan removed them) are never paired and are listed under each Request. The view reuses the
formatting of Request detail (durations, tokens, cost, the review badge of C5) and shows final results with the same
plain text component. Both Requests are fetched with the existing query hooks, so the cache of Request detail is
shared.

## F5: accessibility

`e2e/a11y.spec.ts` visits each Main_Page on the mock gateway, in both colour modes, and runs
`new AxeBuilder({ page }).withTags([...]).analyze()`, failing on `serious` and `critical`. The fixes are expected in
four places: the Sass variables of `theme.scss` (accent and badge contrast), a shared `StatusBadge` that always has a
label and an icon, a `ChartTable` component next to every chart (a visually hidden table plus a "Show as table"
toggle), and the focus style and `scroll-padding-top` for the sticky header. The Timeline gets a roving `tabIndex` on
its bars with arrow-key handlers.

## F6: performance

A generator in `src/test/fixtures.ts` builds a Request of 50 Jobs, shared by the component tests and the mock gateway.
`e2e/perf.spec.ts` navigates to it three times and measures from navigation start to the Flow graph's last node being
visible, with `performance.now()` in the page; the median must be under 1,000 ms. The Live feed's table body becomes a
virtual list (`useVirtualizer`, fixed row height, overscan 10); a component test renders 2,000 rows and counts the
row elements. `vite.config.ts` turns on `build.manifest`; `scripts/check-bundle.mjs` reads the manifest, sums the gzip
size (Node's `zlib`) of the entry chunk and its static imports for the Overview route, and compares it with
`console/bundle-budget.json`. CI runs it after `npm run build`.

## F7: the console in the chart

`templates/console.yaml` renders Deployment, Service and optional Ingress when `console.enabled`. The pod uses the
security context of `das.podSpec` in `_helpers.tpl`, which every role uses; nginx-unprivileged writes its rendered
config and temporary files, so `/etc/nginx/conf.d`, `/tmp` and `/var/cache/nginx` are `emptyDir` volumes and the root
file system stays read-only.
`DAS_GATEWAY_URL` is `http://{{ fullname }}-gateway:{{ gateway.service.port }}`. Probes: `GET /` on port 8080.
`validate.yaml` fails with a clear message when `console.enabled` and `console.resolver` is empty. The kind values set
`console.resolver: 10.96.0.10`, and the kind suite builds `deploy/docker/console.Dockerfile` as `das-console:local`.

```yaml
console:
  enabled: false
  replicas: 1
  resolver: ""            # required when enabled: the cluster DNS address (kind: 10.96.0.10)
  service: { type: ClusterIP, port: 8080 }
  ingress: { enabled: false, className: "", host: "", tlsSecretName: "" }
  resources: {}
```

## Open questions for Neo

- **F-D1. Deleting an Eval_Run.** Decided 2027-01-02 as recommended (Neo left the rest of Phase F to the thread):
  `DELETE /v1/admin/eval-runs/{id}` (Operator, audited) answers 204 or 404, through `eval_run_delete.lua`, which also
  removes the run's digest. Without it, a run recorded by mistake would stay until 200 newer runs push it out.
- **F-D2. Prometheus retention in Compose.** Decided 2027-01-02: 35 days. F1 sets `--storage.tsdb.retention.time=35d`
  on the Compose Prometheus, so the `30d` range is whole; the disk it uses roughly doubles. Helm users run their own
  Prometheus and are only told (Req 6.6).

## Risks

- **A new label on an existing metric.** A dashboard that sums by `verdict` keeps working; one that selects the old
  series by its exact label set sees a break at the upgrade (Req 1.3).
- **Eval content is model text.** The Judge's reasons are shown as plain text only, never in a log (Req 11.4), and a run
  is capped at 128 KB.
- **Theme contrast.** Fixing contrast changes colours on every page; only the Sass variables change, with screenshots.
- **A timing test in CI.** The 1 s check (Req 9.2) runs on a shared runner; the median of three loads and the mock
  gateway keep it steady, and a failure names the measured time.
- **Cluster DNS.** The resolver differs between clusters; it is required when the console is on, with kind as the
  example.
