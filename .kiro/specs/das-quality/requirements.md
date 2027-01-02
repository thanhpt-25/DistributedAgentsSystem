# Requirements Document: DAS Console v2 Phase F, Quality and Finish

## Introduction

Phase F of `docs/plans/admin-console-v2.md` finishes Console v2. It gives an Operator a Quality page (stories QL-1 and
QL-2: the results of `das eval-answers` over time, and the reviewer's verdicts, truncations and fallbacks by day) and a
view that compares two Requests side by side (CM-8). It brings the console to the non-functional requirements of
section 9 of the plan: WCAG 2.2 AA on the main pages, Request detail under 1 s with 50 Jobs, a virtualized Live feed.
And it adds the console to the Helm chart.

Decisions taken on 2027-01-02: Neo chose the full version of the Phase F analysis (Claude Doc "DAS: kế hoạch Phase F
của Console v2") with its five recommendations:

- **Q-F1**: eval results are stored in Redis through the Gateway (`das eval-answers --record`), not only opened as a
  local file, so the Quality page shows history and trends.
- **Q-F2**: the Quality page is for Operators only. The reviewer metrics are not split by tenant, and eval runs are
  platform work.
- **Q-F3**: the console gets two exact-pinned libraries, `@axe-core/playwright` (dev) and `@tanstack/react-virtual`.
- **Q-F4**: the open items of Phase B (filters TR-4 of `GET /v1/requests`, the Compose e2e across two Gateways) stay
  outside Phase F.
- **Q-F5**: the console is part of the existing `das` chart, behind `console.enabled` (off by default).

Phase F ships as PRs F0 to F7 (section 8 of the plan), each with the requirements it names:

- **F0**: this spec, and the stale parts of the plan and of `console/README.md` corrected.
- **F1**: the reviewer verdicts by Capability, and range queries of the metrics proxy (Req 1, 2).
- **F2**: stored eval runs: the Lua script, the routes and the commands (Req 3, 4, 5).
- **F3**: the Quality page (Req 6).
- **F4**: the comparison of two Requests (Req 7).
- **F5**: accessibility (Req 8).
- **F6**: performance (Req 9).
- **F7**: the console in the Helm chart (Req 10).

Req 11 (compatibility, access, untrusted content) holds for every step; Req 12 is the exit proof. F1 and F2 come before
F3; F4 to F7 depend only on F0.

## Glossary

- **Answer_Report**: the JSON report of one `das eval-answers` run (Phase 8, `das-agent-collaboration` Req 2.7, 2.8):
  `tasks` and `totals`.
- **Eval_Run**: one stored Answer_Report with its Run_Labels, an id given by the Gateway and the time it was recorded.
- **Run_Labels**: what the report itself does not say about a run: `task_set` (which eval set, such as `eval-hard`),
  `mode` (`das` or `single`), `commit` (optional) and `note` (optional).
- **Eval_Run_Summary**: an Eval_Run without its tasks: id, Run_Labels, `recorded_at`, size and the headline totals.
- **Named_Query**: one entry of `NAMED_QUERIES` in `das/gateway/fleet.py`: the only PromQL the Gateway runs for the
  console.
- **Job_Pairing**: the pure function that matches the Jobs of two Requests for the comparison (Req 7.3).
- **Main_Pages**: Overview, Requests, Request detail (its Summary, Flow, Timeline and Messages tabs), Agents, Live feed,
  Dead letters, Usage and Quality.

## Requirements

### Requirement 1: Reviewer verdicts by Capability (F1, QL-2)

1. THE metric `das_review_verdicts_total` SHALL get the label `capability`: the routing Capability of the reviewed Job,
   as the Manager labels `das_job_transitions_total` (`_routing_cap`), or `none` for a Job without one.
2. THE label `verdict` SHALL keep its values. No label SHALL carry a Job_ID, a tenant, a key fingerprint or feedback.
3. `docs/upgrading.md` SHALL say that the series without `capability` stop at the upgrade and new ones start, and that
   a query which sums by `verdict` keeps working.
4. This change of Phase C Req 2.6 ("the metric SHALL not change") SHALL be recorded in `das-trace-debug` as superseded
   by this requirement.

### Requirement 2: Range queries of the metrics proxy (F1, QL-2)

1. `GET /v1/admin/metrics` SHALL accept an optional `range`, `7d` or `30d`. With it, THE Gateway SHALL ask Prometheus
   `query_range` for the Named_Query from `now - range` to `now` with a step of one day, and answer
   `{name, range, series: [{labels, values: [[time, value], ...]}]}`, `time` as an ISO 8601 UTC string.
2. Without `range` THE answer SHALL not change (an instant query, `{name, series: [{labels, value}]}`).
3. Any other `range` SHALL be refused with `400 {"error": "invalid_query", "parameter": "range"}`.
4. THE Named_Queries SHALL gain, each counting per day: `review_verdicts` (by Capability and verdict),
   `review_rework_ratio` and `review_fail_ratio` (by Capability), `job_truncations` (by Capability), `llm_fallbacks`
   and `llm_retries` (by model). Every Named_Query SHALL be valid with and without `range`.
5. THE route SHALL still take no PromQL from the caller; an unknown name SHALL answer `400` as today.
6. A value that Prometheus gives as `NaN` or an infinity SHALL be `null`, as in the instant answer.
7. WHERE `gateway.prometheus_url` is unset or Prometheus does not answer, THE route SHALL answer
   `503 metrics_unavailable`, as today.
8. THE route SHALL stay Operator-only, and `ROUTE_SCOPES` SHALL keep its row.

### Requirement 3: Recording an eval run (F2, QL-1)

1. `POST /v1/admin/eval-runs` (Operator) SHALL take `{report, labels}` and answer `201 {id, recorded_at}`.
2. `report` SHALL be an Answer_Report: `tasks` a non-empty list of objects with `id` and `kind`, `totals` an object
   whose `mode` is `das` or `single`. Any other body SHALL be refused with `422 invalid_document` naming the path of
   the first problem, never a value from the body.
3. `labels.task_set` SHALL match `[a-z0-9][a-z0-9._-]{0,63}`; `labels.mode` SHALL equal `report.totals.mode`;
   `labels.commit`, when given, 7 to 40 hexadecimal characters; `labels.note`, when given, at most 200 characters.
   The Gateway SHALL ignore any other label.
4. A report over 128 KB as stored (UTF-8) SHALL be refused with `413 report_too_large`. (The largest report in
   `docs/benchmarks/` today is 47 KB.)
5. THE Gateway SHALL store the run with one script call that also sets `recorded_at` from Redis `TIME`, and SHALL keep
   at most 200 Eval_Runs: the same call SHALL remove the oldest ones beyond 200.
6. THE same report and labels recorded twice SHALL be stored once: the second call SHALL answer
   `200 {id, recorded_at}` of the stored run. An import run twice therefore adds nothing.
7. THE script SHALL store the report as the Gateway hands it over and never decode it, so scores and reasons read
   back exactly as recorded.
8. Eval_Runs SHALL not belong to a tenant: no tenant twin, no retention with Requests. A key that is not an
   Operator's SHALL get `403`, as on every Operator route.
9. THE write SHALL be recorded by the `AuditMiddleware` like other admin writes, without the report.
10. `DELETE /v1/admin/eval-runs/{id}` (Operator) SHALL remove an Eval_Run and its digest, answering `204`, or `404`
    when there is none (F-D1, decided 2027-01-02).

### Requirement 4: Reading eval runs (F2, QL-1)

1. `GET /v1/admin/eval-runs` (Operator) SHALL list Eval_Run_Summaries, newest first, with `?limit=` 1 to 200 (default
   50) and the optional filters `?task_set=` and `?mode=`.
2. An Eval_Run_Summary SHALL carry `id`, `labels`, `recorded_at`, `bytes` and from the totals `tasks`, `graded`,
   `answer_failures`, `judge_failures`, `mean_score`, `mean_score_by_kind`, `total_tokens`, `mean_llm_calls`,
   `p50_latency_ms` and `p95_latency_ms`; a total missing from an older report SHALL be `null`.
3. `GET /v1/admin/eval-runs/{id}` (Operator) SHALL answer the summary with the whole `report`, or
   `404 {"error": "not_found"}`.
4. Both routes SHALL be in `ROUTE_SCOPES` as `OPERATOR`, and have contract tests.

### Requirement 5: Commands (F2, QL-1)

1. `das eval-answers` SHALL gain `--record`. With it, after printing the Answer_Report on stdout exactly as today, THE
   command SHALL send it to `POST /v1/admin/eval-runs` of `--gateway` with the labels `--task-set` (default: the file
   name of `--dataset` without extension), the mode of the run, `--commit` and `--note` (both optional).
2. THE key for recording SHALL come from `--record-key` or `DAS_EVAL_RECORD_KEY`, else the key of the run; it SHALL
   never be printed. `--record` SHALL need `--gateway` in both modes.
3. A record that fails SHALL print the reason on stderr and make the exit code 4 when the Gateway cannot be reached and
   2 when it refused the run, whatever the score. The report on stdout SHALL be printed first either way.
4. `das eval-runs import FILE... --gateway URL` (key from `--key` or `DAS_EVAL_RECORD_KEY`) SHALL record each
   Answer_Report file in the order given, with `task_set` defaulting to the name of the file's directory, `mode` from
   the report and `note` the file name. A file that is not an Answer_Report SHALL be skipped with a line on stderr.
5. THE import SHALL exit 0 when every Answer_Report was stored or already there, 1 when a file was skipped, 2 when the
   Gateway refused a run, and 4 when it cannot be reached.
6. THE 19 Answer_Reports in `docs/benchmarks/eval-baseline/` and `docs/benchmarks/eval-hard/` SHALL import; the two
   files of `docs/benchmarks/gemma-local/` are other reports and are skipped.

### Requirement 6: The Quality page (F3, QL-1, QL-2)

1. THE console SHALL have a page Quality (`#/quality`), in the navigation for Operators only, with two tabs, Eval runs
   and Reviewer stats; the tab and its filters SHALL live in the URL.
2. THE Eval runs tab SHALL list the Eval_Run_Summaries (recorded, task set, mode, commit, note, tasks, mean score,
   tokens, p50 and p95 time), filtered by task set and mode, and chart `mean_score` over the runs of one task set, one
   line per mode.
3. Choosing two runs SHALL open a comparison: mean score by kind, tokens, LLM calls, p50 and p95, answer and judge
   failures; then one row per task id with both scores, their difference and both statuses; opening a task SHALL show
   each check's score and reason. A task in one run only SHALL be listed as such.
4. THE Reviewer stats tab SHALL chart per day, for `7d` or `30d` (in the URL): verdicts by Capability, rework and fail
   ratios by Capability, truncations by Capability, fallbacks and retries by model.
5. Every chart SHALL have a table of the same numbers that a screen reader can reach (Req 8.5).
6. WHEN the metrics proxy answers `503`, THE tab SHALL say that `gateway.prometheus_url` is not set or Prometheus did
   not answer, and the Eval runs tab SHALL still work. THE tab SHALL say that a Prometheus keeping less than 30 days
   shows only part of the `30d` range (the Compose one keeps 35 days since F1, F-D2).
7. THE console rules SHALL hold: no HTML rendered from a reason, a note or an error; `test_console_static.py` green;
   the coverage thresholds kept; the mock gateway extended with two real Answer_Reports; one new Playwright flow.

### Requirement 7: Comparing two Requests (F4, CM-8)

1. THE console SHALL have a view `#/compare?a=<id>&b=<id>`, opened from Request detail with "Compare with…" (a
   Request id typed or picked from the recent ones).
2. THE view SHALL be built in the browser from two calls of `GET /v1/requests/{id}?detail=true`; no route is added, and
   a Request the caller may not see SHALL show as not found, as Request detail does.
3. Job_Pairing SHALL pair the Jobs of the two current plans by their sorted Capabilities, and among Jobs with the same
   Capabilities by their order in the plan; the final Jobs SHALL pair with each other. A Job without a partner, and a
   Job a replan replaced, SHALL be listed apart. Job ids are never compared: they differ between runs.
4. THE view SHALL show for both Requests status, Jobs, replans, tokens, estimated cost and duration, and for each pair
   state, attempts, duration, last verdict and reworks, LLM calls and their models, tokens and cost; and the two final
   results side by side as plain text.
5. A difference SHALL be marked with text or an icon, not colour alone.
6. Job_Pairing SHALL be pure and unit-tested; the view SHALL have component tests and one new Playwright flow.

### Requirement 8: Accessibility (F5)

1. `@axe-core/playwright` SHALL be added as an exact-pinned dev dependency (Q-F3).
2. THE Playwright suite SHALL run axe with the tags `wcag2a`, `wcag2aa`, `wcag21aa` and `wcag22aa` on every Main_Page,
   and on the Compare view, in the light and the dark colour mode. A violation of impact `serious` or `critical` SHALL
   fail the run.
3. Text SHALL have a contrast of at least 4.5:1, and status badges, focus rings and chart marks at least 3:1. Colours
   SHALL change only through the Sass variables of `src/theme.scss`, and the PR SHALL show the pages before and after.
4. No state SHALL be shown by colour alone: every status badge and chart series SHALL have text, an icon or a pattern.
5. Every Chart.js chart SHALL have a table alternative (Req 6.5 and the existing Overview and Usage charts).
6. Interactive targets SHALL be at least 24 by 24 CSS pixels (WCAG 2.2 SC 2.5.8), inline links excepted.
7. THE focus SHALL be visible and not hidden by the sticky header (SC 2.4.7, 2.4.11).
8. THE Timeline SHALL be usable with the keyboard: the arrow keys move between bars, Enter opens the inspector, as Tab
   and Enter already do on the Flow graph.
9. `console/README.md` SHALL say what axe checks and what was checked by hand.

### Requirement 9: Performance (F6)

1. THE mock gateway and the component tests SHALL have a Request fixture of 50 Jobs with a replan and retries.
2. A Playwright test SHALL open that Request and SHALL see the Flow tab drawn within 1 s of navigation (the median of
   three loads), as section 9 of the plan asks.
3. THE Live feed SHALL render its rows with `@tanstack/react-virtual` (Q-F3): with 2,000 rows kept, the page SHALL hold
   at most 100 row elements, and the updates SHALL stay batched every 250 ms.
4. CI SHALL fail when the gzip size of the initial JavaScript of the Overview grows more than 5 % over the budget kept
   in the repository; raising the budget is a reviewed change of that file. No library SHALL be added for this.
5. No page SHALL change what it shows because of this requirement.

### Requirement 10: The console in the Helm chart (F7)

1. THE `das` chart SHALL get `console.enabled`, default `false`, in `values.yaml` and `values.schema.json` (Q-F5).
2. WHERE it is true, THE chart SHALL render a Deployment of the image `<repository>-console` with the chart's tag,
   running as a non-root user with the security context of the other roles, a Service on port 8080, and an Ingress only
   when `console.ingress.enabled` is true.
3. `DAS_GATEWAY_URL` SHALL point to the chart's Gateway Service, and `DAS_RESOLVER` SHALL come from
   `console.resolver`, which SHALL be required when the console is enabled (`validate.yaml` fails without it).
4. THE probes SHALL ask nginx for a static path, so an outage of the Gateway does not restart the console.
5. THE static chart tests SHALL cover the console on and off and the required resolver; the kind suite SHALL install the
   chart with `console.enabled=true` (image `das-console:local`) and check that the console serves its page and proxies
   `/healthz` to the Gateway.
6. `deploy/helm/das/README.md` and `console/README.md` SHALL describe the values; the README SHALL no longer say that
   there is no chart for the console.

### Requirement 11: Compatibility, access and untrusted content (all steps)

1. No Job, Job_Result, dispatch, plan or event SHALL change: `tests/fixtures/phase3_baseline/codec_corpus.jsonl` SHALL
   stay byte-identical.
2. THE contract baseline SHALL change only by additions.
3. Every new route SHALL be in `ROUTE_SCOPES` as `OPERATOR`; `test_console_static.py` SHALL stay green, so every path
   the console calls is a Gateway route.
4. THE content of an Eval_Run (the Judge's reasons, errors, notes) is model or operator text: THE console SHALL never
   render it as HTML, and no log line, span or metric SHALL carry it; a log line about a run SHALL carry its id and size
   only.
5. A rollback to the version before Phase F SHALL lose nothing but the Eval_Run keys, which an earlier version never
   reads, and the `capability` label.
6. `docs/operations.md` SHALL say where Eval_Runs live, that Request retention and purge do not touch them, and how many
   are kept.

### Requirement 12: Proof and docs (exit)

1. THE 19 Answer_Reports of Req 5.6 SHALL import, and any two of them SHALL be comparable on the Quality page (the
   Playwright flow of Req 6.7 uses two of them).
2. axe SHALL report no `serious` or `critical` violation on the Main_Pages (Req 8.2).
3. Request detail with 50 Jobs SHALL draw within 1 s in the test of Req 9.2.
4. `helm install` with `console.enabled=true` SHALL run on kind (Req 10.5).
5. A unit test through the real Gateway app (fakeredis) SHALL show that a tenant admin key gets `403` on every
   eval-runs route and on the new metric names.
6. `docs/api.md`, `docs/operations.md`, `docs/upgrading.md`, `deploy/helm/das/README.md` and `console/README.md` SHALL
   describe the routes, the range parameter and names, the commands, the label change and the chart values.
