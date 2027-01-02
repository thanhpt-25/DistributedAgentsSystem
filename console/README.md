# DAS Console

A browser UI for tracking and operating a DAS deployment, built with **React 19, TypeScript, Vite and
[CoreUI for React](https://coreui.io/react/)**. It adds no Gateway endpoint and no server-side state: everything it shows
comes from the Gateway's existing API.

```bash
# run it next to the stack (builds the image, serves on http://localhost:8088)
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.console.yml up -d --build

# or develop against a Gateway on localhost:8080 (DAS_GATEWAY_URL overrides)
cd console && npm install && npm run dev
```

Sign in with an API key. The console probes what the key may do and shows only those pages:

| Key | Sees |
|---|---|
| Admin key / Operator | everything, across tenants (a tenant picker appears), plus drain and undrain |
| Tenant key with `admin` scope | its own tenant's requests, agents, dead letters, usage |
| Tenant key with `read` scope | requests, agents, usage |

| Page | What it does | Endpoints |
|---|---|---|
| Overview | health, fleet, queue pressure, dead letters, 7-day failure rate, tokens and cost; for admins the newest live events, for Operators capability pressure | `/healthz`, `/v1/agents`, `/v1/requests`, `/v1/admin/dlq`, `/v1/(admin/)usage`, `/v1/admin/events`, `/v1/admin/capabilities` |
| Requests | filter by status and time, page through, open one by id, submit a request (priority, budget, idempotency key) | `/v1/requests` |
| Request detail | Jobs, transitions, tokens, cost, budget, webhook, final result, replay history, cancel, live event tail; why a failed request failed; how its agents worked together (tabs below) | `/v1/requests/{id}?detail=true`, `/cancel`, `/events` (SSE) |
| Agents | registry with load bars (in flight / concurrency) and late heartbeats in red, worker capability coverage, drain and undrain | `/v1/agents`, `/v1/admin/agents/{id}/(un)drain` |
| Agent detail | identity, load, capability cards; for an Operator the newest Job results with 1 h / 24 h error rate and p95, the concurrency limit of a Worker (change it or return to the configured one) and a soft restart with its progress | `/v1/agents/{id}`, `/v1/admin/agents/{id}/jobs`, `/controls`, `/concurrency`, `/restart` |
| Capabilities (Operator) | per capability: card, workers by status, load, queue depth, Jobs/min, p95, error rate (the last three from Prometheus, when the Gateway has `gateway.prometheus_url`); pause and resume, with who paused it, when and why (the Overview warns while one is paused) | `/v1/admin/capabilities`, `/v1/admin/capabilities/{c}/pause`, `/resume`, `/v1/admin/metrics` |
| Worker pools (Operator) | per Worker Deployment on Kubernetes: size asked for, running, ready, KEDA or not, limit, phase, members; change the size or the limit, rolling restart. Without `das controller` it says what to use instead | `/v1/admin/pools`, `/v1/admin/pools/{name}`, `/restart` |
| Live feed (admin) | every Request's events as they happen, filtered by event, capability, state or text, pausable; keeps the newest 2,000 | `/v1/admin/events` (SSE) |
| Compare (from Request detail) | two Requests side by side, for two runs of the same prompt: totals, Jobs paired by their Capabilities and their order in the plan (the final Jobs with each other), what differs said in words, Jobs without a partner or replaced by a replan, and both final results as plain text | `/v1/requests/{id}?detail=true` (twice) |
| Dead letters | inspect, replay, discard | `/v1/admin/dlq` |
| Usage & cost | per-day charts, per-tenant and per-model tables, CSV export | `/v1/usage`, `/v1/admin/usage` |
| Quality (Operator) | Eval runs: the stored `das eval-answers` reports, filtered by task set and mode, with a trend of the mean score; pick two to compare the totals, each kind and each task down to the Judge's checks; delete a run. Reviewer stats: 7 or 30 days of verdicts, rework and fail ratios, truncations, fallbacks and retries, one point per day, each chart with a table of its numbers (needs `gateway.prometheus_url`) | `/v1/admin/eval-runs`, `/v1/admin/eval-runs/{id}`, `/v1/admin/metrics?range=` |
| Audit log (admin) | stored admin changes and refused admin calls: who (key fingerprint, Operator or not), what, target, status; filters in the URL, load more | `/v1/admin/audit` |
| Configuration (Operator) | the Config_Store of one scope as a form generated from the schema: each field's mode (hot or restart), the value agents run and its source, fields an agent's environment sets read-only, a diff before saving (with `If-Match`), history with rollback, and the agents still on an older version | `/v1/admin/config/*` |
| Tenants & keys (admin) | tenants (an Operator creates them and edits the settings of those the console created), keys with their state, issue, rotate and revoke; a new key is shown once in a dialog and never kept | `/v1/admin/tenants`, `/v1/admin/keys` |

### How the agents worked together (Request detail tabs)

Built in the browser from `GET /v1/requests/{id}?detail=true` alone (`src/lib/flow.ts`, pure and unit-tested); the
Request's event stream refreshes it, so a running Request updates live. The tab and the selected Job live in the URL
(`#/requests/<id>?tab=flow&job=j2`), and the three views load lazily (`src/pages/request/`).

| Tab | Shows |
|---|---|
| Flow | the plan as a graph from `depends_on`, coloured by Job state, with capability, Worker and attempt; Jobs added by a replan are marked, and Jobs a replan replaced are drawn apart, faded |
| Timeline | one lane for the Manager (plan, replans, how the Request ended) and one per Worker; a bar per attempt from `transitions[].at`, lighter while it waits for a Worker; zoom, and scroll to pan |
| Messages | the Manager's instruction to each Worker and the answer that came back, in time order |

The inspector beside each tab shows the selected Job: instruction, result, tokens, duration, error, every attempt,
and the Jobs it reads from and that read it. Since Console v2 Phase C (spec `das-trace-debug`) it also shows the
reviewer's verdicts with their feedback, the brief the Worker got, the handoff (how each dependency result was shown
and how often it was read) and a table of the attempt's LLM calls with their totals. On the Flow tab a reviewed Job
carries its last verdict and the number of reworks, and an edge says whether the dependency went `full`, as a
`summary ✂` or as a `head ✂`. A `job.reviewed` event refreshes the open Request like any other event. The Summary tab
links the Request's trace when the Gateway returns `trace_url` (Operators only), and shows an Operator the commands
that filter the logs by `request_id` on Compose and Kubernetes. The brief, the handoff and the LLM calls are those of
the current attempt, and earlier answers are not kept: only the current one is.

## How it is built

- **CoreUI** supplies the sidebar, header, cards, tables, modals, toasts, form controls and the light/dark/auto colour
  mode. `src/theme.scss` overrides its Sass variables (warm paper, ink, one vermilion accent) so it does not look like the
  stock template; charts use `@coreui/react-chartjs` and follow the theme.
- **TanStack Query** owns server state: caching, polling (every 5 s on live pages) and invalidation after a mutation. No page
  runs its own timer.
- **Filters live in the URL** (`#/requests?status=Failed`), so a view can be shared.
- **Same origin.** `deploy/config/console.nginx.conf` serves the build and proxies `/v1` and `/healthz` to the Gateway, so no
  CORS is needed. SSE needs `proxy_buffering off`. nginx also sends the Content-Security-Policy; the page loads no inline script.
- **The image** (`deploy/docker/console.Dockerfile`) pins both base images by digest, runs as the non-root `nginx` user and
  listens on 8080. The nginx config is a template: `DAS_GATEWAY_URL` (default `http://gateway:8080`) and `DAS_RESOLVER`
  (default `127.0.0.11`, Docker's DNS) point it at the Gateway, so the same image runs outside Compose (on Kubernetes, set
  the Service URL and the cluster DNS address). The `das` chart runs it with `console.enabled=true` and `console.resolver`
  (see `deploy/helm/das/README.md`, section The admin console).
- **The key lives in `sessionStorage`**: gone when the tab closes, never in a cookie. The Gateway rejecting it (401 or 403)
  signs you out; an outage does not, and the live feed backs off from 2 s to 30 s while the Gateway is away.
- **Gateway strings are never HTML.** React escapes them, and a test forbids `dangerouslySetInnerHTML`.

```
src/api/      client (fetch, ApiError), events (SSE over fetch), hooks (React Query), types
src/auth/     sign-in, capability probe, tenant scope
src/layout/   CoreUI shell: sidebar, header, colour-mode switch
src/pages/    one file per page; request/ holds the lazily loaded Flow, Timeline and Messages views
src/ui/       providers (theme, toasts, confirm), badges, stat cards, tables, chart card
src/lib/      pure helpers (formatting, usage maths, the request flow model), unit-tested
```

## Checks

```bash
npm run typecheck       # tsc, strict
npm test                # Vitest: the pure logic, and every page in jsdom against a stubbed Gateway
npm run test:coverage   # the same, with a coverage floor (statements and lines 85%, functions 80%, branches 70%)
npm run build           # typecheck + production bundle in dist/
npm run check:bundle    # after build: the Overview's initial JavaScript, gzipped, within 5 % of bundle-budget.json
npm run e2e:install     # once: the Chromium that Playwright drives
npm run e2e             # 22 browser flows, the axe checks (e2e/a11y.spec.ts) and the 50-Job timing (e2e/perf.spec.ts) against dist/ and e2e/mock-gateway.mjs (run `npm run build` first)
uv run pytest tests/unit/test_console_static.py   # API paths exist in ROUTE_SCOPES, pins, Dockerfile, nginx
```

The component tests (`src/**/*.test.tsx`) render a page inside the app's real providers and answer `fetch` from a table of
routes (`src/test/gateway.tsx`); an unlisted call answers 404. The browser tests (`e2e/`) cover the critical flows end to end:
sign-in, the live feed, the plan graph, timeline and messages of a request, submit, cancel, drain, replay, the Audit log, a configuration change, issuing and revoking a key, a read-only key, a Gateway
outage during a reload, the colour mode, the Quality page and the Compare view.

## Performance

- **A large Request:** `src/test/big-request.mjs` builds a Request of 50 Jobs with a replan and retries; the mock gateway
  serves it as `r-big` and the component tests use it too. `e2e/perf.spec.ts` loads its Flow tab three times and fails
  when the median time from navigation to the last Job drawn is 1 s or more.
- **Live feed:** the table draws only the rows in view (`@tanstack/react-virtual`, rows of fixed height, 10 more above
  and below); with 2,000 events kept the page holds a few dozen rows. Events still arrive in batches every 250 ms.
- **Bundle budget:** `bundle-budget.json` holds the gzip size of the Overview's initial JavaScript (the entry chunk and
  what it imports statically, from `dist/.vite/manifest.json`). CI fails past 5 % over it. To accept a larger bundle,
  run `node scripts/check-bundle.mjs --write` after `npm run build` and commit the new file for review.

## Accessibility

The console aims at WCAG 2.2 AA (das-quality Req 8).

- **What axe checks:** `e2e/a11y.spec.ts` runs axe (`@axe-core/playwright`, tags `wcag2a`, `wcag2aa`, `wcag21a`,
  `wcag21aa`, `wcag22aa`) on the Overview, Requests, each tab of Request detail, Agents, Live feed, Dead letters, Usage,
  both tabs of Quality and the Compare view, in the light and the dark colour mode. A `serious` or `critical` violation
  fails CI.
- **Colours:** the accents in `src/theme.scss` keep white text on them and themselves as text on the paper at 4.5:1 or
  more; the dark mode uses lighter shades for links and coloured text. Colours change only there.
- **Not by colour alone:** every status badge has its word and a shape (✓ ● ! ✕ –); chart series differ by dash pattern
  as well as colour; the Compare view writes "Same" or "Differs: …".
- **Charts:** every chart has "Show the numbers as a table" under it, with a caption for screen readers.
- **Keyboard and targets:** a visible focus ring on every control, kept clear of the sticky header
  (`scroll-padding-top`); buttons, checkboxes and close buttons are 24 by 24 CSS pixels at least. The Flow graph takes
  Tab and Enter; the Timeline is one tab stop, the arrow keys move between bars, Home and End jump to the ends, Enter
  opens the inspector.
- **Checked by hand, not by axe:** the contrast of chart marks on the canvas and of the SVG text in the Flow graph and
  the Timeline (axe does not read them), keyboard paths through the Flow graph and the Timeline, and the focus order
  of the dialogs.

Not covered, because the Gateway has no endpoint for it yet: Redis or RabbitMQ internals. Use the observability stack (Grafana, Prometheus, Jaeger; linked in the sidebar) for metric history.
