# Client API

Submitting and following Requests over HTTP, and the Python client. Back to the [README](../README.md).

## Using the API

Every `/v1` call needs an `X-API-Key` header with one of the keys from `DAS_GATEWAY_API_KEYS`.

```bash
KEY=change-me-api-key
GW=http://localhost:8080

# Submit a prompt: 202 {"request_id": "..."}
curl -s -X POST $GW/v1/requests -H "X-API-Key: $KEY" \
  -H 'Content-Type: application/json' \
  -d '{"prompt": "Research the CAP theorem and summarize the trade-offs"}'

# Check progress
curl -s $GW/v1/requests/REQUEST_ID -H "X-API-Key: $KEY"

# The same, with each Job's instruction, attempt, Worker, Job_Result, the reviewer's verdicts (`reviews`), the brief
# its current attempt was sent (`brief`), how its dependency results were handed to it (`handoff`), and its LLM calls
# with their tokens and cost (`llm_calls`, `llm_totals`, `llm_calls_dropped`)
curl -s "$GW/v1/requests/REQUEST_ID?detail=true" -H "X-API-Key: $KEY"

# Cancel: 202 {"status": "Cancelled"}
curl -s -X POST $GW/v1/requests/REQUEST_ID/cancel -H "X-API-Key: $KEY"

# List registered agents and their Capabilities
curl -s $GW/v1/agents -H "X-API-Key: $KEY"

# Health (no key needed): 200 healthy, 503 unhealthy
curl -s $GW/healthz
```

The query response contains:

- `status`: `Pending`, `Running`, `Completed`, `Failed`, or `Cancelled`
- `jobs`: `[{job_id, state}]` in plan order (`Waiting`, `Ready`, `Dispatched`, `Succeeded`, `Failed`, `Skipped`, `Cancelled`)
- `transitions`: every recorded state change, oldest first
- `final_result` (only when `Completed`): `summary`, per-Job reports (worker, token usage), and `failures`
- `error` when the Request failed
- `budget`: `null`, or for a Request with a [budget](#budgets) `{limits, used, exceeded}`: `limits` holds the limits that are set (`max_total_tokens`, `max_cost` as canonical decimal text, so `"0.50"` reads back as `"0.5"`), `used` holds `total_tokens` and `cost` (`null` when the cost cannot be priced), and `exceeded` is `true` once a limit was reached or cannot be enforced
- `webhook`: `null` until the Request has a [webhook](#webhooks) delivery, then `{state, attempts, last_status}`
- `trace_id` and `trace_sampled`: the Request's trace (`null` and `false` without a stored trace context), and `trace_url`, the link to it, which only an Operator gets, for a sampled trace, when the Gateway sets `gateway.trace_url` (see [Trace links](operations.md#observability-stack-prometheus-grafana-jaeger))

With `?detail=true`, each entry of `jobs` also holds what the Job was asked and answered, and (Console v2 Phase C) how it was reviewed, briefed, handed its dependencies and which LLM calls it made. Each is `null` or empty where nothing was stored, for example for a Request written before Phase C:

- `instruction`, `capabilities`, `depends_on`, `attempt`, `worker_id`, `reason`, and `result` (the Job_Result of the current attempt)
- `reviews`: the reviewer's verdict on each attempt, oldest first: `attempt`, `verdict` (`pass`, `rework`, `fail` or `error`), its `effect` (`succeeded`, `rework` or `failed`), `feedback` and `at`; an Operator also sees the review's `model`
- `brief`: the brief of the current attempt: `role`, `now`, `goal` (the first 2,000 characters), `goal_chars`, `goal_cut`, `request_text_sent`, `done_when`, `requirements`, `review_feedback` (on a rework) and `retry_after_truncation`
- `handoff`: how the current attempt was handed its dependency results: `deps` (per dependency `job_id`, `bytes`, `shown` as `full`, `summary` or `head`, `shown_bytes` and `reads` of `read_result`) and `request_reads`
- `llm_calls`: the current attempt's LLM calls, the Worker's first (`kind` `completion`, `tool_round` or `correction`, `model`, `fallback`, `duration_ms`, `input_tokens`, `output_tokens`, `retries`, `outcome`, `tool_calls`, `cost`), then the Manager's `review` and `answer` calls (tokens and cost only); `llm_totals` adds them up (`cost` is `null` unless every call has a price), and `llm_calls_dropped` counts the calls a Worker did not send because there were more than 32

Errors are flat JSON objects:

| Status | Body | Meaning |
|---|---|---|
| 400 | `empty_prompt`, `prompt_too_long` (with `max_length`), `invalid_body`, `invalid_request` (with `parameter`), `budget_above_limit` (with `parameter` and `limit`) | Bad submission; see [Idempotent submits](#idempotent-submits) and [Budgets](#budgets) |
| 401 | `unauthorized` | Missing or unknown API key |
| 404 | `not_found` | Unknown Request ID |
| 409 | `request_terminal` (with current `status`) | Cancel on a finished Request |
| 422 | `idempotency_key_reused` | The `Idempotency-Key` was used before with a different prompt or budget |
| 429 | `rate_limited` (with a `Retry-After` header), `quota_exceeded` (with `limit`), `too_many_streams` | A per-key limit was reached; see [Rate limits and quotas](#rate-limits-and-quotas) |
| 503 | `service_unavailable`, `too_many_streams` | Redis unreachable, or this Gateway replica already serves `events.max_connections` event streams |

### Idempotent submits

Send an `Idempotency-Key` header with a submit, so that retrying it cannot create a second Request. The key is 1 to 128 printable ASCII characters (no spaces).

```bash
curl -s -X POST $GW/v1/requests -H "X-API-Key: $KEY" \
  -H 'Idempotency-Key: order-1042' -H 'Content-Type: application/json' \
  -d '{"prompt": "Summarize the CAP theorem"}'
```

- The first call answers `202` with the new `request_id`.
- The same key with the same prompt and budget answers `200` with the same `request_id` and the header `Idempotent-Replayed: true`. No Request is created, and a replay is answered even when the key's quota is full.
- The same key with a different prompt or budget answers `422 {"error": "idempotency_key_reused"}`. `max_cost` is compared by value, so `"1.50"` and `"1.5"` are the same budget.
- A key that is not 1 to 128 printable ASCII characters answers `400 {"error": "invalid_request", "parameter": "Idempotency-Key"}`.
- Keys belong to the API key that sent them and are remembered for `client_limits.idempotency_ttl` seconds (default 86400). They stay **per API key, not per tenant**: two keys of one tenant never share an `Idempotency-Key`, and a **rotated key starts with no idempotency records** (a new key value has a new fingerprint), so a retry sent with the new key after a rotation creates a new Request. See [Rotating a key](tenancy.md#rotating-a-key).
- Without the header, every submit creates a new Request, as before.

### Budgets

Add a `budget` to a submit to cap what one Request may spend:

```bash
curl -s -X POST $GW/v1/requests -H "X-API-Key: $KEY" -H 'Content-Type: application/json' \
  -d '{"prompt": "Research the CAP theorem", "budget": {"max_total_tokens": 20000, "max_cost": "0.50"}}'
```

- `max_total_tokens` is a JSON integer of at least 1. `max_cost` is a number greater than 0 with at most 6 decimal places, in the currency of the [Price_Table](configuration.md#price_table); send it as a string such as `"0.50"` so no float rounding applies. Set either or both.
- **`max_cost` needs a Price_Table** (`pricing` in the config). Without one, a Request with a `max_cost` fails before planning with `error: "budget_unenforceable"`, and its `budget.exceeded` already reads `true`. The same error ends a Request whose Job used a provider or model that is not in the Price_Table.
- A key can have a `default_budget` (see [Client API settings](configuration.md#client-api-settings)). It applies to submits that send no budget, and it is a cap: a submit may ask for less, never more.
- Bad input answers `400 {"error": "invalid_request", "parameter": "budget.max_cost"}`; the parameter is `budget`, `budget.max_total_tokens`, `budget.max_cost`, or `budget.<name>` for an unknown field. A value above the cap answers `400 {"error": "budget_above_limit", "parameter": "budget.max_total_tokens", "limit": 1000}`.
- **What happens at the limit:** once usage reaches a limit, the Manager dispatches nothing more. Jobs that are already running finish, so usage can end slightly above the limit. Jobs that have not started are `Skipped` with reason `budget_exceeded`, no summary is written, and the Request ends `Failed` with `error: "budget_exceeded"`. A budget-stopped Request cannot be replayed (see the 409 under [Admin API](operations.md#admin-api)).
- `final_result` is only returned for a `Completed` Request, so a budget-stopped Request has none. `jobs` and `transitions` show which Jobs succeeded and which were skipped.

### Rate limits and quotas

Every `/v1` call, including opening an event stream and reading the OpenAPI document, takes one token from a per-API-key bucket. The bucket holds `burst` tokens and refills at `rate` tokens per second. It is kept in Redis, so the limit holds across every Gateway replica. `/healthz` and the Ops_Port are never limited.

- An empty bucket answers `429 {"error": "rate_limited"}` with a `Retry-After` header in whole seconds (at least 1). This check comes before everything else, so a limited call is not validated or counted.
- A key may have at most `max_active_requests` Requests that are not yet finished. One more answers `429 {"error": "quota_exceeded", "limit": 100}` (the number is the key's limit). A Request leaves the count when it becomes `Completed`, `Failed`, or `Cancelled`.
- A key may hold at most `max_streams` event streams open. One more answers `429 {"error": "too_many_streams"}`.
- Set `rate`, `max_active_requests`, or `max_streams` to `0` to turn that limit off. Different keys can have different settings: see [Client API settings](configuration.md#client-api-settings).
- Every rejection is counted in `das_client_rejections_total{reason}`, with `reason` one of `rate_limited`, `quota_exceeded`, `too_many_streams`, `budget_above_limit`, `idempotency_key_reused`, `forbidden` (a key without the Scope or role its route needs), `tenant_quota_exceeded` (the tenant's own limit on unfinished Requests, answered `429` with `"limit_scope": "tenant"`), or `priority_above_limit` (a `priority` above the tenant's `max_priority`, answered `400` with the limit).

### Event streams

`GET /v1/requests/{id}/events` streams a Request's progress as Server-Sent Events (`text/event-stream`). It takes the same `X-API-Key` and counts against the same rate limit.

```bash
curl -N -H "X-API-Key: $KEY" $GW/v1/requests/REQUEST_ID/events
```

A stream of a Request that was then cancelled looks like this (the `snapshot` data is shortened):

```text
event: snapshot
id: 1794402379676-0
data: {"request_id":"REQUEST_ID","status":"Pending","jobs":[],"transitions":[],...,"budget":null,"webhook":null,"event_id":"1794402379676-0"}

event: request.cancelled
id: 1794402380695-0
data: {"request_id":"REQUEST_ID","event_id":"1794402380695-0","type":"request.cancelled","data":{"status":"Cancelled","error":null,"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}
```

- The first frame is always a `snapshot`: the same body as `GET /v1/requests/{id}`, without `final_result`, plus `event_id`, the id of the newest event it reflects (`null` if there is none yet).
- The snapshot, like `GET /v1/requests/{id}`, carries `trace_id` (`null` without a stored trace context), `trace_sampled`, and `trace_url` (`null` unless the caller is an Operator, the trace was sampled and the Gateway sets `gateway.trace_url`; see [Trace links](operations.md#observability-stack-prometheus-grafana-jaeger)).
- Every later frame is one event, in order: `event:` is its type, `id:` its event id, and `data:` the object `{request_id, event_id, type, data}`.
- The types are `request.created`, `request.planned` (Job ids, Capabilities, and dependencies; never instructions), `job.transition`, `job.reviewed` (the reviewer's verdict on one attempt: `job_id`, `attempt`, `verdict` and its `effect`, `succeeded`, `rework` or `failed`; it comes before the `job.transition` it causes and never carries the feedback), `request.reopened` (a Replay reopened a failed Request), `request.replanned` (only with `limits.max_replans` above 0: the Manager replaced the Jobs that failed with a new plan instead of failing the Request; it carries `replans`, `failed_jobs`, and `new_jobs`), and the terminal `request.completed`, `request.failed`, and `request.cancelled`. A terminal event carries `status`, `error`, the token `usage`, and `budget` when the Request has one. Events never contain the prompt, Job instructions, or results.
- **Resuming:** without `Last-Event-ID` the stream sends the snapshot and then only newer events. With `Last-Event-ID: <event id>` (a browser `EventSource` sends it on reconnect) it sends the snapshot and then every event after that id. If the id is not valid, or is older than the oldest event kept (the newest `events.max_len` are kept), the snapshot has `"resync": true` and the stream continues after the snapshot's own id: rebuild your state from the snapshot.
- A `: keepalive` comment is sent after `events.keepalive` seconds of silence.
- The stream ends after the terminal event. A Request that is already finished gets its snapshot, and any events after `Last-Event-ID`, and then the stream closes.
- A key may hold `max_streams` streams open (`429 too_many_streams` beyond it), and one Gateway replica serves at most `events.max_connections` (`503 too_many_streams`). A closed stream frees its slot.
- Admins and Operators can also follow every Request at once with the Live feed, `GET /v1/admin/events` (see [Admin API](operations.md#admin-api)).

### Webhooks

A webhook posts a Request's terminal event to a URL when the Request ends. Webhooks are configured **per API key by the operator**, not per request: see `webhook_url` and `webhook_secret_name` in [Client API settings](configuration.md#client-api-settings). Requests created with a key that has no webhook have none.

A delivery is a `POST` of the event, with these headers:

```text
Content-Type: application/json
DAS-Webhook-Id: REQUEST_ID:1794402431264-0
DAS-Webhook-Timestamp: 1794402432
DAS-Webhook-Signature: v1=4885fcdc346945f01951464f5031295785efb9f62ae3d2a0cfc0ad6f4e6d35d8
```

and a body in canonical JSON (keys sorted, no spaces):

```json
{"data":{"error":null,"status":"Cancelled","usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}},"event_id":"1794402431264-0","request_id":"REQUEST_ID","type":"request.cancelled"}
```

**Verify every delivery.** `DAS-Webhook-Signature` is `v1=` followed by the hex HMAC-SHA256, keyed with your webhook secret, of the text `{timestamp}.{raw body}`, where `timestamp` is the `DAS-Webhook-Timestamp` header. Compare it in constant time, and reject a timestamp more than 5 minutes from your clock. With the Python [client package](#python-client):

```python
from das_client import InvalidSignature, verify_webhook

def handle(body: bytes, headers: dict[str, str]) -> int:
    try:
        event = verify_webhook(body, headers, SECRET)  # raises InvalidSignature
    except InvalidSignature:
        return 401
    if already_processed(headers["DAS-Webhook-Id"]):  # delivery is at-least-once: dedupe on this id
        return 200
    process(event)
    return 200
```

- **Delivery is at-least-once.** The same delivery can arrive more than once, for example when a Gateway replica stops after sending but before recording the result. Receivers must dedupe on `DAS-Webhook-Id` (`<request_id>:<event_id>`).
- Any `2xx` answer is a success. Any other answer (a redirect is not followed), a timeout (`webhook.timeout`), or a connection error is retried. The wait before retry `n` is `base_backoff * 2^(n-1)`, at most `max_backoff`, with up to 20% jitter. After `max_attempts` attempts in all, the delivery is `failed`. The answer's body is read up to 64 KiB and ignored.
- `webhook` in `GET /v1/requests/{id}` shows `state` (`pending`, `delivered`, or `failed`), `attempts`, and `last_status`: the HTTP status of the last attempt, `timeout`, `connect_error`, or `secret_missing`. If the secret is removed from the Gateway's config after the Request was created, the delivery fails with `secret_missing` and nothing is sent.
- A `webhook_url` must be `https`, unless `client_limits.allow_insecure_webhooks` is `true`.
- Each attempt is counted in `das_webhook_deliveries_total{outcome}`, with `outcome` one of `delivered`, `retry`, or `failed`.

### Quality data (Operators)

Two Operator routes serve the console's Quality page, and scripts can use them too (see [Admin API](operations.md#admin-api)):

- `POST`, `GET /v1/admin/eval-runs` and `GET`, `DELETE /v1/admin/eval-runs/{id}` store and read the reports of
  `das eval-answers` (at most 200 runs of 128 KB each; recorded with `das eval-answers --record` or loaded with
  `das eval-runs import`).
- `GET /v1/admin/metrics?name=<name>&range=7d|30d` answers one point per day for the named queries, among them
  `review_verdicts`, `review_rework_ratio`, `review_fail_ratio`, `job_truncations`, `llm_fallbacks` and `llm_retries`;
  it needs `gateway.prometheus_url`.

A tenant admin key gets `403` on both.

### OpenAPI

`GET /v1/openapi.json` returns the OpenAPI 3.1 document of the client API, error responses included. It needs an API key like any other `/v1` call. The admin routes are not in it, and `/docs`, `/redoc`, and `/openapi.json` are not served.

## Python client

`clients/python` holds `das-client`, a small library for this API: Python 3.10 to 3.13, with `httpx` as its only dependency. It is not published to PyPI; install it from the repository:

```bash
pip install ./clients/python
```

```python
from das_client import Budget, DasClient

with DasClient("http://localhost:8080", "change-me-api-key") as client:
    submitted = client.submit("Research the CAP theorem", budget=Budget(max_total_tokens=20000))
    print(submitted.request_id, submitted.replayed)
    view = client.wait(submitted.request_id, timeout=300)  # streams events; polls if the stream fails
    print(view.status, view.final_result)
```

`AsyncDasClient` has the same methods as coroutines, and `events` as an async iterator:

```python
import asyncio

from das_client import AsyncDasClient

async def main() -> None:
    async with AsyncDasClient("http://localhost:8080", "change-me-api-key") as client:
        submitted = await client.submit("Research the CAP theorem")
        async for event in client.events(submitted.request_id):
            print(event.type, event.data)  # the snapshot first, then each event, ending at the terminal one

asyncio.run(main())
```

- The methods are `submit`, `get`, `cancel`, `list_requests`, `events`, and `wait`, plus `verify_webhook` for receivers.
- `submit` without an `idempotency_key` makes a random one and reuses it for every retry of that call, so a retried submit cannot create two Requests.
- Connection errors, `503`, and `429` are retried up to `max_retries` times (default 3), waiting 0.5 s doubling to 8 s with jitter, and at least the `Retry-After` of a `429`.
- `events` resumes with `Last-Event-ID` after a broken stream and stops after the terminal event. `wait` returns the final view, polling every second if streaming keeps failing.
- Errors derive from `DasError`: `AuthError` (401, 403), `NotFound` (404), `Conflict` (409), `IdempotencyKeyReused` (422), `InvalidRequest` and `BudgetAboveLimit` (400, with `.parameter`), `RateLimited` (with `.retry_after`) and `QuotaExceeded` (with `.limit`) after the retries, `ServiceUnavailable` (503) and `TransportFailure` (cannot connect), `WaitTimeout`, and `InvalidSignature` from `verify_webhook`.
- Responses are read leniently: a field the server adds later does not break an older client.
