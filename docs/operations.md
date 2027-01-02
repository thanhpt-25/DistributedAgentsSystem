# Operations

Running DAS: observability, ops endpoints, the Admin API, draining, Kubernetes, scaling and multi-host setups. Back to the [README](../README.md).

## Observability stack (Prometheus, Grafana, Jaeger)

The `observability` profile adds Prometheus, Grafana, and Jaeger. It is off by default, so the [Quick start](../README.md#quick-start-docker-compose) stack is unchanged without it.

Set these in `deploy/.env` first:

| Variable | Purpose |
|---|---|
| `GRAFANA_ADMIN_USER`, `GRAFANA_ADMIN_PASSWORD` | Grafana admin login. Both are required: if either is unset or empty, Grafana exits with a message naming the missing variable instead of starting with `admin/admin`. Anonymous access and sign-up are disabled. |
| `DAS__TRACING__ENABLED` | `true` makes every agent send traces to Jaeger (OTLP gRPC, `http://jaeger:4317`, set by Compose). Default `false`. If the profile is not running, agents only log a warning. |

Start and stop the profile:

```bash
# Start (or add to) the stack with the observability services
docker compose -f deploy/docker-compose.yml --profile observability up -d --build

# Stop only the observability services, leaving the agents running
docker compose -f deploy/docker-compose.yml --profile observability stop prometheus grafana jaeger

# Stop and remove everything, observability services included
docker compose -f deploy/docker-compose.yml --profile observability down
```

Every published port binds to `127.0.0.1` only:

| Service | Address | Notes |
|---|---|---|
| Prometheus | http://127.0.0.1:9090 | Scrapes `/metrics` on the Ops_Port of the Gateway and of every Manager and Worker replica (found by DNS, so `--scale` needs no config change), every 15 s, and keeps 35 days |
| Grafana | http://127.0.0.1:3000 | Log in with `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD`. The Prometheus data source and the `DAS Overview` dashboard are provisioned |
| Jaeger (trace backend) | http://127.0.0.1:16686 | UI and query API. OTLP ports 4317/4318 are reachable only on the `das` Compose network |

**Trace links.** `GET /v1/requests/{id}` carries the Request's `trace_id` and `trace_sampled` (the sampled flag of its
trace context; an unsampled trace is in no trace backend). Set `gateway.trace_url` (`DAS__GATEWAY__TRACE_URL`) to a URL
with `{trace_id}` in it, for example `http://127.0.0.1:16686/trace/{trace_id}` for the Jaeger above, and the view also
carries `trace_url`, which the console shows as "Open trace". Only Operators get it, and only for a sampled trace,
because Jaeger holds every tenant's traces. It needs a Gateway restart, like `gateway.prometheus_url`.

**Debugging one Request.** The Console's Request page (Console v2 Phase C) shows, per Job, the reviewer's verdicts and
how many reworks they caused, the brief the current attempt was sent, how each dependency result was handed to it (in
full, as its summary, or cut) and its LLM calls with their tokens, time and cost; `GET /v1/requests/{id}?detail=true`
returns the same ([API](api.md)). The verdicts also arrive live as `job.reviewed` events. The handoff and the Worker's
LLM calls come only from Workers with `worker.report_debug` on (the default). Logs are not stored by DAS: the Summary
tab gives an Operator the commands that filter the Compose or Kubernetes logs by the Request's `request_id`, for
example:

```bash
docker compose -f deploy/docker-compose.yml logs --no-color --no-log-prefix | grep -F REQUEST_ID
kubectl logs -l app.kubernetes.io/name=das --all-containers --prefix --tail=-1 --max-log-requests=50 | grep -F REQUEST_ID
```

## Ops_Port endpoints (metrics, liveness, readiness)

Every agent (Gateway, Manager, Worker) serves an internal HTTP Ops_Port on `health_port` (default 8081). None of these endpoints needs an API key. The Gateway keeps its public API and `/healthz` on `http_port` (8080), which answers 404 for the paths below.

| Endpoint | Answer |
|---|---|
| `GET /metrics` | Prometheus text format 0.0.4. Returns 404 when `metrics.enabled` is `false` |
| `GET /livez` | 200 or 503, JSON `{"status": "pass"\|"fail", "checks": {...}}`. Fails only when a critical loop has ended or the event loop is stalled, never because a dependency is down. Use it as the restart probe |
| `GET /readyz` | 200 or 503, JSON with `status`, per-condition `checks`, and the `failed` names. Checks `startup` and each dependency connection; Managers and Workers also check `registered_available`, `not_draining`, and `not_shutting_down`. Use it to route traffic |
| `GET /healthz` | v1 behavior, unchanged (on `http_port` for the Gateway) |

The Ops_Port is not published to the host in Compose; Prometheus reaches it on the `das` network. To look at it by hand (the images have no curl):

```bash
docker compose -f deploy/docker-compose.yml exec manager \
  python -c "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8081/readyz').read().decode())"
```

Client API metrics (on the Gateway, except the last):

| Metric | Type | Labels and meaning |
|---|---|---|
| `das_client_rejections_total` | counter | `reason`: `rate_limited`, `quota_exceeded`, `too_many_streams`, `budget_above_limit`, `idempotency_key_reused`, `forbidden`, `tenant_quota_exceeded`, `priority_above_limit` |
| `das_idempotent_replays_total` | counter | Submits answered from an idempotency record (not counted as new Requests) |
| `das_sse_streams` | gauge | Event streams open on this Gateway replica |
| `das_webhook_deliveries_total` | counter | `outcome`: `delivered`, `retry`, `failed` |
| `das_budget_exceeded_total` | counter | On the Manager. `kind`: `tokens`, `cost`, `unenforceable` |

## Admin API

The Admin_API lives under `/v1/admin` on the Gateway. It is disabled until you set `DAS__ADMIN_API_KEYS` in `deploy/.env` (comma-separated; each key 16 to 256 printable ASCII characters, at most 32 keys, none equal to a `DAS_GATEWAY_API_KEYS` entry). Send an admin key in the same `X-API-Key` header. An admin key also works on every normal `/v1` endpoint.

| Status | Body | Meaning |
|---|---|---|
| 401 | `unauthorized` | Missing or unknown key |
| 403 | `forbidden` | The key lacks what the route needs; the body names it: `"scope": "admin"` on the dead-letter routes, `"scope": "operator"` on drain, undrain and `/v1/admin/usage` (see [Scopes](tenancy.md#scopes)) |
| 403 | `admin_disabled` | No admin key is configured |

Every admin call is written to an audit log line with a key fingerprint, never the key itself. Admin changes (any
method but `GET`/`HEAD`) and refused admin calls (401, 403) are also stored in the Redis stream `das:audit`, with a
per-tenant twin `das:tenant:{t}:audit`, for `gateway.audit_retention_days` (default 90, 1-3650), and can be searched
with `GET /v1/admin/audit` (below) or on the console's Audit log page. Storing is best effort: if Redis does not answer
within 0.5 s the call still succeeds and the Gateway logs `audit store failed`.

```bash
ADMIN_KEY=change-me-admin-key-0123456789

# Dead letters: filter by status (Pending, Replayed, Discarded), reason
# (retries_exhausted, delivery_limit, malformed), request_id, capability;
# limit 1-100 (default 20); follow next_cursor with cursor=...
curl -s "$GW/v1/admin/dlq?status=Pending&limit=20" -H "X-API-Key: $ADMIN_KEY"
curl -s $GW/v1/admin/dlq/DEAD_LETTER_ID -H "X-API-Key: $ADMIN_KEY"

# Replay a dead-lettered Job: 202 {dead_letter_id, request_id, job_id, attempt}
curl -s -X POST $GW/v1/admin/dlq/DEAD_LETTER_ID/replay -H "X-API-Key: $ADMIN_KEY"

# Discard it: 200 {"status": "Discarded", ...} (repeating it is also 200)
curl -s -X POST $GW/v1/admin/dlq/DEAD_LETTER_ID/discard -H "X-API-Key: $ADMIN_KEY"

# Drain / undrain a Manager or Worker: 202 {agent_id, status}
curl -s -X POST $GW/v1/admin/agents/AGENT_ID/drain -H "X-API-Key: $ADMIN_KEY" \
  -H 'Content-Type: application/json' -d '{"release_leases": false}'
curl -s -X POST $GW/v1/admin/agents/AGENT_ID/undrain -H "X-API-Key: $ADMIN_KEY"

# One agent with its capability cards (any key that may see agent ids: an Operator or the default tenant)
curl -s $GW/v1/agents/AGENT_ID -H "X-API-Key: $ADMIN_KEY"

# Operator: the agent's newest Job results (never their content) and 1 h / 24 h statistics;
# limit 1-200 (default 50). Statistics cover the newest 500 results kept per agent (7 days).
curl -s "$GW/v1/admin/agents/AGENT_ID/jobs?limit=50" -H "X-API-Key: $ADMIN_KEY"

# Operator: every advertised Capability with its card, workers by status, load and queue depth
curl -s $GW/v1/admin/capabilities -H "X-API-Key: $ADMIN_KEY"

# Operator: a named Prometheus query (needs gateway.prometheus_url): queue_depth,
# capability_jobs_per_minute, capability_p95_seconds, capability_error_ratio, and per day
# review_verdicts, review_rework_ratio, review_fail_ratio, job_truncations, llm_fallbacks, llm_retries.
# With range=7d or 30d the answer has one point per day ({name, range, series: [{labels, values}]}).
curl -s "$GW/v1/admin/metrics?name=capability_p95_seconds" -H "X-API-Key: $ADMIN_KEY"
curl -s "$GW/v1/admin/metrics?name=review_rework_ratio&range=30d" -H "X-API-Key: $ADMIN_KEY"

# Operator, fleet controls: how many Jobs a Worker runs at once (null: back to its configured limit),
# a soft restart (202), and pausing a Capability
curl -s $GW/v1/admin/agents/AGENT_ID/controls -H "X-API-Key: $ADMIN_KEY"
curl -s -X PUT $GW/v1/admin/agents/AGENT_ID/concurrency -H "X-API-Key: $ADMIN_KEY" \
  -H 'Content-Type: application/json' -d '{"concurrency_limit": 8}'
curl -s -X POST $GW/v1/admin/agents/AGENT_ID/restart -H "X-API-Key: $ADMIN_KEY" \
  -H 'Content-Type: application/json' -d '{"timeout_seconds": 300}'
curl -s -X POST $GW/v1/admin/capabilities/research/pause -H "X-API-Key: $ADMIN_KEY" \
  -H 'Content-Type: application/json' -d '{"note": "provider quota"}'
curl -s -X POST $GW/v1/admin/capabilities/research/resume -H "X-API-Key: $ADMIN_KEY"

# Operator, Worker pools (Kubernetes, with controller.enabled in the chart): their size and limit, and a rolling
# restart (202). If-Match carries the version that GET returned; null returns a field to the Helm values
curl -s $GW/v1/admin/pools -H "X-API-Key: $ADMIN_KEY"
curl -s -X PUT $GW/v1/admin/pools/research -H "X-API-Key: $ADMIN_KEY" -H 'If-Match: "0"' \
  -H 'Content-Type: application/json' -d '{"replicas": 4, "concurrency_limit": 8}'
curl -s -X POST $GW/v1/admin/pools/research/restart -H "X-API-Key: $ADMIN_KEY"

# Operator, Eval_Runs for the console's Quality page: record an Answer_Report of `das eval-answers` (or use
# `das eval-answers --record` / `das eval-runs import`), list them newest first (limit 1-200, task_set=, mode=),
# read one with its report, delete one (204)
curl -s -X POST $GW/v1/admin/eval-runs -H "X-API-Key: $ADMIN_KEY" -H 'Content-Type: application/json' \
  -d "{\"report\": $(cat report.json), \"labels\": {\"task_set\": \"eval-hard\", \"commit\": \"abc1234\"}}"
curl -s "$GW/v1/admin/eval-runs?task_set=eval-hard" -H "X-API-Key: $ADMIN_KEY"
curl -s $GW/v1/admin/eval-runs/EVAL_RUN_ID -H "X-API-Key: $ADMIN_KEY"
curl -s -X DELETE $GW/v1/admin/eval-runs/EVAL_RUN_ID -H "X-API-Key: $ADMIN_KEY"

# Live feed (SSE): every Request's events. An Operator reads all tenants, or one with tenant=;
# a key with the admin Scope reads its own tenant. backlog 0-500 (default 100) newest events first.
curl -N "$GW/v1/admin/events?backlog=20" -H "X-API-Key: $ADMIN_KEY"

# Audit log: stored admin changes and refusals, newest first. An Operator reads all tenants, or one with tenant=;
# a key with the admin Scope reads its own tenant. Filters: action (substring), status (2xx, 4xx, 5xx or a code),
# fingerprint, target, since/until (RFC 3339); limit 1-200 (default 50); follow next_cursor with cursor=...
curl -s "$GW/v1/admin/audit?status=4xx&since=2026-12-01T00:00:00Z" -H "X-API-Key: $ADMIN_KEY"
```

Config_Store (Operator; see [Config_Store](configuration.md#config_store-settings-in-redis)):

```bash
curl -s $GW/v1/admin/config/schema -H "X-API-Key: $ADMIN_KEY"            # storable fields and their mode
curl -s $GW/v1/admin/config/role:worker -H "X-API-Key: $ADMIN_KEY"        # active document; ETag: "<version>"
curl -s -X PUT $GW/v1/admin/config/role:worker -H "X-API-Key: $ADMIN_KEY" -H 'If-Match: "3"' \
  -H 'Content-Type: application/json' -d '{"document": {"limits": {"max_attempts": 4}}, "note": "fewer retries"}'
curl -s $GW/v1/admin/config/role:worker/history -H "X-API-Key: $ADMIN_KEY"
curl -s -X POST $GW/v1/admin/config/role:worker/rollback -H "X-API-Key: $ADMIN_KEY" \
  -H 'Content-Type: application/json' -d '{"version": 2}'
curl -s $GW/v1/admin/agents/AGENT_ID/config -H "X-API-Key: $ADMIN_KEY"   # effective values and their source
curl -s $GW/v1/admin/config/agents -H "X-API-Key: $ADMIN_KEY"            # every agent's report, with seen_seconds_ago
```

A `PUT` without `If-Match` is `428 precondition_required`; a stale one `409 {"error": "version_conflict", "current"}`;
a document with a field that cannot be stored or is out of range `422 {"error": "invalid_document", "errors": [{"field",
"reason"}]}`, validated against every role the scope reaches. Each write is in the Audit log. The console's Configuration page
(Operators) and Tenants & keys page (admins) do the same through these endpoints.

Tenants and keys created at run time (`/v1/admin/tenants`, `/v1/admin/keys`, Console v2 Phase D3) are described in
[Tenants and keys created at run time](tenancy.md#tenants-and-keys-created-at-run-time). To cut a leaked key off,
revoke it by fingerprint; every Gateway refuses it within 5 seconds.

An Audit log item is `{id, at, action, target, http_status, error_code, key_fingerprint, tenant, operator}`. One call
reads at most 2,000 stored entries, so a narrow filter can return a short (even empty) page with a `next_cursor`; keep
following it until it is null.

Fleet controls (Console v2 Phase E1) are desired state in Redis that each agent applies within one heartbeat interval:

- **Concurrency** belongs to an agent id. Lowering it never cancels a Job: the Worker pulls nothing new until fewer
  than the limit run. A Worker that starts again under the same id (a Helm pod) keeps it; one that draws a new id (the
  default on Compose) starts with `worker.concurrency_limit`.
- **Restart** drains the agent, waits until nothing is in flight or `timeout_seconds` (1-3600, default 300) passes, and
  exits with code 0. A Manager hands its Requests to another Manager. Something must start the process again: the
  Compose files' `restart: unless-stopped` and a Kubernetes Deployment do; a bare `das run` stays stopped. Undrain the
  agent while it waits to cancel.
- **Pause** stops Managers from dispatching new Jobs that require the Capability. They wait, without the
  `limits.capability_wait` timeout, until it is resumed. Jobs already dispatched finish. During a rolling upgrade a
  Manager older than Phase E ignores the pause.

- **Worker pools** (Phase E2) are the Worker Deployments of the Helm chart, and `das controller` applies their size; see
  [Kubernetes](#kubernetes-helm-chart). On Compose no controller runs: the list is empty, a change answers 409
  `controller_unavailable`, and the three controls above still work.

- **Eval_Runs** (Phase F) are the reports of `das eval-answers` kept for the Quality page: `das:evalruns` (ids by the
  time they were recorded), `das:evalrun:{id}` (labels, summary and the report as sent) and `das:evalruns:digests`.
  They belong to no tenant, have no TTL, and Request retention and purge never touch them; the Gateway keeps the
  newest 200 and refuses a report over 128 KB. The same report with the same labels is stored once, so an import can
  be run again. `das eval-runs import docs/benchmarks/eval-baseline/*.json docs/benchmarks/eval-hard/*.json --gateway
  $GW` (key from `--key` or `DAS_EVAL_RECORD_KEY`) loads the published reports; give them in the order of their
  commits, `git log --diff-filter=A --format=%cI -- FILE`, since a report carries no run date.

The Live feed reads `das:events:global` (and its per-tenant twins `das:tenant:{t}:events`), which the same Lua scripts
that write a Request's own event stream append to, each trimmed to about 10,000 events. A frame's data is
`{event_id, request_id, tenant, type, capabilities, data}`; `capabilities` is set on `job.transition`. Like the
per-Request stream it never carries a prompt, an instruction or a result, takes a `max_streams` slot of the key and a
slot of the replica's `events.max_connections`, resumes after `Last-Event-ID` while that event is still kept, and sends
`: keepalive` comments while idle. It does not end on its own.

Admin errors:

| Status | Body | Meaning |
|---|---|---|
| 400 | `invalid_query` (with `parameter`) | Bad DLQ filter, limit, or cursor; an unknown metric `name` or a `range` other than `7d` and `30d`; a Live feed or Audit log `tenant` from a key that is not an Operator, or a `backlog` outside 0-500; a bad Audit log filter, `limit` or `cursor`; an Eval_Run list `limit` outside 1-200 or a `mode` other than `das` and `single` |
| 400 | `invalid_request` (with `parameter`) | Drain body is not a JSON object, or `release_leases` is not a boolean |
| 404 | `not_found` | Unknown dead letter, agent or Eval_Run ID; pausing a Capability no Worker advertises |
| 413 | `report_too_large` | Eval_Runs: the report is over 128 KB |
| 422 | `invalid_document` (with `path`) | Eval_Runs: the body is not an Answer_Report with valid labels; `path` names the first problem, such as `labels.task_set` |
| 409 | replay rule code (with `current_state`) | Replay refused: `record_not_pending`, `not_replayable`, `request_gone`, `request_state`, `job_state`, `stale_attempt`, or `lease_held` |
| 409 | `budget_exceeded` | Replay refused: the Request failed by its budget (`budget_exceeded` or `budget_unenforceable`), so a replay would spend it again. Nothing was changed |
| 409 | `record_not_pending` | Discard on a replayed record |
| 400 | `invalid_request` (with `parameter`) | Fleet controls: `concurrency_limit` outside 1-100, `timeout_seconds` outside 1-3600, or a `note` over 500 characters |
| 400 | `invalid_request` (with `parameter`) | Worker pools: a size outside 1 to `controller.maxReplicas`, `min_replicas` over `max_replicas`, or an unknown field |
| 409 | `controller_unavailable` | Worker pools: no `das controller` reports to this Redis. Nothing was changed |
| 409 | `pool_mode` (with `mode`) | Worker pools: `replicas` for a pool that KEDA scales, or bounds for one it does not |
| 409 | `version_conflict` (with `current`) | Worker pools: someone changed the pool since the version in `If-Match`. Read it again |
| 428 | `precondition_required` | Worker pools: `PUT` without `If-Match` |
| 409 | `agent_state` (with `status`) | Drain/undrain/restart on an Unavailable agent or on a Gateway; concurrency on an agent that is not a Worker |
| 504 | `agent_timeout` | The agent did not confirm within 5 s. Nothing was changed or resent |
| 503 | `service_unavailable` | Redis or the control transport is unavailable |
| 503 | `metrics_unavailable` | `GET /v1/admin/metrics`: `gateway.prometheus_url` is not set, or Prometheus did not answer within 3 s |

## Draining agents (CLI)

Drain a Manager or Worker before maintenance. A draining Worker stops taking new Jobs, returns unstarted ones to the queue, and finishes the Jobs it is running. A draining Manager stops taking new Requests and keeps driving the ones it holds; with `--release-leases` it releases them so another Manager takes over. `/readyz` reports `not_draining` failing, and `GET /v1/agents` shows the agent as `Draining` with its in-flight count and a `drained` flag. Draining does not survive a restart: a restarted agent registers as Available.

The CLI reads the admin key from `DAS_ADMIN_API_KEY`; it never prints it. Get agent IDs from `GET /v1/agents`.

```bash
export DAS_ADMIN_API_KEY=change-me-admin-key-0123456789

uv run das drain http://localhost:8080 AGENT_ID                      # returns once the agent confirms
uv run das drain http://localhost:8080 AGENT_ID --release-leases     # Manager only
uv run das drain http://localhost:8080 AGENT_ID --wait --timeout 600 # poll every 2 s until drained
uv run das undrain http://localhost:8080 AGENT_ID                    # back to Available
```

`--timeout` is 1 to 86400 seconds (default 600) and only applies with `--wait`. The command exits 0 when the Gateway answers 202 (and, with `--wait`, once the agent reports drained). It exits 1 on any other HTTP status (the message names the status and error code), on a network error, or when `--wait` times out, and exits 2 when `DAS_ADMIN_API_KEY` is not set.

## Kubernetes (Helm chart)

Docker Compose stays a supported way to run DAS. The chart in `deploy/helm/das/` runs the same three roles on Kubernetes: Gateway, Manager and Worker Deployments, one Worker Deployment per Capability set, optional KEDA autoscaling of Workers, a `preStop` drain so a pod finishes its Jobs before it stops, and a `values.schema.json` that rejects unknown or mistyped values. Redis and RabbitMQ are prerequisites, not part of the chart, and every secret comes from a Secret that already exists.

```bash
helm install das deploy/helm/das -f my-values.yaml
```

With `controller.enabled` the chart also runs `das controller`, which lets an Operator change the size of a Worker pool while Requests run:

- A smaller size drains the Workers that leave first, waits for their Jobs (up to `controller.drainTimeout`, default 600 s), and only then lowers the replica count, so Kubernetes stops the drained ones.
- A rolling restart restarts one member at a time and waits until it is back. If one does not come back within `controller.drainTimeout` plus 2 minutes, the restart stops there with the phase `failed`; the next size change or restart replaces it.
- With `keda.enabled` an Operator changes KEDA's bounds, not the replica count.
- Several replicas elect one leader by a lease in Redis. When it dies another continues within about 20 s; while none runs, Jobs are not affected and the last size stays.
- Its ServiceAccount can read and scale exactly the Deployments of `workers` (with KEDA: read and patch their ScaledObjects) and nothing else: no Secrets, no pods, no other Deployment.

The chart's own [README](../deploy/helm/das/README.md) covers the prerequisites, the Secret keys, the values, tenants, the grace period rule, KEDA, draining and how to test it. CI renders the chart for two values files with `helm lint`, `helm template` and `kubeconform -strict`, and the `k8s` job installs it on a throwaway kind cluster. If you protect a branch, the required status checks are the job names of the workflow: `Fast_Job`, `Client_Job (Python 3.10)`, `Client_Job (Python 3.11)`, `Client_Job (Python 3.12)`, `Client_Job (Python 3.13)`, `Console_Job`, `Integration_Job`, `E2E_Job` and `Kind_Job`. `Load_Job` runs only on a manual run that names a commit to compare with, so it is not a required check.

## Scaling

Add capacity without restarting other agents:

```bash
docker compose -f deploy/docker-compose.yml up -d --no-recreate --scale manager=3 --scale worker-research=2
```

New agents register within one heartbeat. Scaling down sends SIGTERM: agents finish in-flight work, deregister, and exit. If a Manager dies, another takes over its Requests after the lease expires (`limits.lease_duration`, default 30 s).

To add a new Capability, add a worker service with a different `DAS__WORKER__CAPABILITIES`, and add the matching `das.jobs.<capability>` queue and binding to `deploy/rabbitmq/definitions.json`.

## Running across multiple hosts

Nothing in the code assumes Compose service names. To run a role on another machine, point `DAS__RABBITMQ__URL` and `DAS__REDIS__URL` at the shared infrastructure and set `DAS__GRPC__ADVERTISE_HOST` to an address the other agents can reach.
