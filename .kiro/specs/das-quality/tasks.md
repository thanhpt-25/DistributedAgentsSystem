# Implementation Plan: DAS Console v2 Phase F

## Tasks

- [x] 0. F0: this spec; the Phase F decisions and plan, and the stale parts of `docs/plans/admin-console-v2.md` and
      `console/README.md` corrected
- [x] 1. F1: verdicts by Capability and range queries (Req 1, 2); F-D2 decided 2027-01-02: 35 days in Compose
  - [x] 1.1 `capability` label on `das_review_verdicts_total` from `_routing_cap`; catalog and metric tests (Req 1.1,
        1.2)
  - [x] 1.2 `range` on `GET /v1/admin/metrics`, `query_range` with a step of one day, `matrix_view` (Req 2.1 to 2.3,
        2.6, 2.7)
  - [x] 1.3 The six new Named_Queries; contract tests with and without `range` (Req 2.4, 2.5, 2.8)
  - [x] 1.4 `docs/upgrading.md`, `docs/operations.md` (the admin routes are documented there); note in `das-trace-debug` Req 2.6 (Req 1.3, 1.4)
- [x] 2. F2: eval runs (Req 3, 4, 5); F-D1 decided 2027-01-02: a `DELETE` route
  - [x] 2.1 `eval_run_put.lua`: digest check, `TIME`, trim to 200; tests with fakeredis and real Redis (Req 3.5 to 3.7)
  - [x] 2.2 `das/ops/evalruns.py`: validation of the report and labels, digest, summary (Req 3.2 to 3.4, 4.2)
  - [x] 2.3 Routes `POST`, `GET`, `GET /{id}` in `das/gateway/evalruns.py`; `ROUTE_SCOPES`; contract tests; audit
        entry without the report (Req 3.1, 3.8, 3.9, 4.1, 4.3, 4.4)
  - [x] 2.4 `das eval-answers --record`, `--task-set`, `--commit`, `--note`, `--record-key` (Req 5.1 to 5.3)
  - [x] 2.5 `das eval-runs import`; test that the 19 reports of `docs/benchmarks/` parse and the 2 others are skipped
        (Req 5.4 to 5.6)
  - [x] 2.6 Tenant admin key refused on every route (Req 12.5); `docs/api.md`, `docs/operations.md` (Req 11.6)
- [ ] 3. F3: the Quality page (Req 6)
  - [ ] 3.1 `src/lib/quality.ts`: join of two reports by task id, deltas, series to datasets and tables, with tests
  - [ ] 3.2 Eval runs tab: list, filters, trend chart, comparison of two runs, task checks (Req 6.2, 6.3)
  - [ ] 3.3 Reviewer stats tab: range in the URL, six charts with tables, the `503` card (Req 6.4 to 6.6)
  - [ ] 3.4 Navigation for Operators; mock gateway with two real reports; component tests; one Playwright flow
        (Req 6.1, 6.7)
- [ ] 4. F4: the Compare view (Req 7)
  - [ ] 4.1 `src/lib/compare.ts` `pairJobs` with tests: same plan, a replan, a missing Job, different final Jobs
        (Req 7.3, 7.6)
  - [ ] 4.2 `#/compare`, "Compare with…" in Request detail, side-by-side view (Req 7.1, 7.2, 7.4, 7.5)
  - [ ] 4.3 Component tests and one Playwright flow (Req 7.6)
- [ ] 5. F5: accessibility (Req 8)
  - [ ] 5.1 `@axe-core/playwright` pinned; `e2e/a11y.spec.ts` on the Main_Pages and Compare, both colour modes
        (Req 8.1, 8.2)
  - [ ] 5.2 Contrast in `theme.scss`, `StatusBadge` with label and icon, screenshots in the PR (Req 8.3, 8.4)
  - [ ] 5.3 `ChartTable` for every chart; target sizes; focus visible under the sticky header (Req 8.5 to 8.7)
  - [ ] 5.4 Arrow keys on the Timeline; `console/README.md` section Accessibility (Req 8.8, 8.9)
- [ ] 6. F6: performance (Req 9)
  - [ ] 6.1 Fixture of 50 Jobs shared by the component tests and the mock gateway (Req 9.1)
  - [ ] 6.2 `e2e/perf.spec.ts`: Flow drawn under 1 s, median of three (Req 9.2)
  - [ ] 6.3 `@tanstack/react-virtual` in the Live feed; row-count test with 2,000 rows (Req 9.3)
  - [ ] 6.4 `build.manifest`, `scripts/check-bundle.mjs`, `bundle-budget.json`, CI step (Req 9.4)
- [ ] 7. F7: the console in the chart (Req 10)
  - [ ] 7.1 `console.*` values and schema; `templates/console.yaml`; the resolver check in `validate.yaml`
        (Req 10.1 to 10.4)
  - [ ] 7.2 Static chart tests; kind suite with `das-console:local` (Req 10.5)
  - [ ] 7.3 `deploy/helm/das/README.md`, `console/README.md` (Req 10.6)
- [ ] 8. Exit: the proof of Req 12 gathered in the last PR, and the plan's Phase F status updated
