# Configuration reference

Every agent setting, the retention policy, the price table and the CLI exit codes. Back to the [README](../README.md).

Each agent runs `das run --config <file>`. The YAML file sets the role and tuning; samples live in `deploy/config/`.

Any field can be overridden by an environment variable: `DAS__` plus the field path in upper case, joined by `__`. Precedence is environment, then the Config_Store in Redis (below), then file, then default.

```bash
DAS__LIMITS__MAX_ATTEMPTS=5                     # limits.max_attempts
DAS__WORKER__CAPABILITIES=research,summarize    # lists are comma-separated
DAS__REDIS__URL=redis://redis-host:6379/0
```

Credentials are never accepted in the YAML file. Provide API keys and LLM credentials (`DAS__API_KEYS`, `DAS__LLM__API_KEY`, `DAS__LLM__AWS_*`) and the Phase 7 secrets (`DAS__REDIS__PASSWORD`, `DAS__REDIS__SENTINEL_PASSWORD`, `DAS__HTTP__TOKEN`, `DAS__HTTP_BROKER__TOKEN`, `DAS__KAFKA__SASL_PASSWORD`, `DAS__KAFKA__SSL_KEY_PASSWORD`) through the environment, or through a secrets file of `NAME=VALUE` lines referenced by `secrets_file:` or `DAS__SECRETS_FILE`. Credentials are redacted from logs.

Key settings:

| Field | Role | Purpose |
|---|---|---|
| `role` | all | `gateway`, `manager`, or `worker` |
| `http_port` | gateway | HTTP API port (default 8080) |
| `health_port` | all | Ops_Port: `/metrics`, `/livez`, `/readyz` (default 8081; on the Gateway it must differ from `http_port`). Managers and Workers also serve `/healthz` here |
| `transports.jobs`, `transports.control` | all | Transport adapters by name (`rabbitmq`, `grpc`) |
| `rabbitmq.url`, `redis.url` | all | Infrastructure addresses |
| `grpc.bind`, `grpc.advertise_host`, `grpc.advertise_port` | all | gRPC listener and the address other agents use |
| `llm.provider`, `llm.model`, `llm.base_url` | manager, worker | `openai`, `anthropic`, `bedrock`, or `ollama` |
| `worker.capabilities`, `worker.concurrency_limit` | worker | What the Worker does, and how many Jobs at once |
| `limits.max_attempts`, `base_backoff`, `max_backoff` | manager | Job retry policy |
| `limits.lease_duration` | manager | Failover speed |
| `limits.job_timeout`, `max_jobs`, `max_prompt_length` | various | Bounds on work |
| `limits.startup_timeout`, `startup_retry_interval` | all | How long to wait for dependencies at startup |
| `metrics.enabled`, `metrics.queue_sample_interval` | all | Turn `/metrics` on or off (default on); how often queue depth is sampled (default 15 s) |
| `tracing.enabled`, `otlp_endpoint`, `otlp_protocol`, `sample_ratio` | all | OpenTelemetry export (default off; `grpc` or `http/protobuf`; ratio 0 to 1). `tracing.otlp_headers` is a credential: environment or secrets file only |
| `admin_api_keys` | gateway | Admin_API keys (`DAS__ADMIN_API_KEYS`, credential: environment or secrets file only) |
| `client_limits`, `events`, `webhook` | gateway | Per-key rate limits, quotas, budgets, and webhook targets; event streams; the webhook sender. See [Client API settings](#client-api-settings) |
| `webhook_secrets` | gateway | Webhook signing secrets by name (`DAS__WEBHOOK_SECRETS__<NAME>`, credential: environment or secrets file only) |
| `retention.*` | manager | Retention_Policy, see below |
| `pricing.*` | gateway, manager, worker | Price_Table, see below |
| `worker.handoff_bytes` | worker | A dependency result longer than this many bytes (default 6144) is handed to a Job as its summary, which the Job can expand with `read_result` |
| `worker.report_debug` | worker | Send the Handoff_Report and the LLM_Call_Summaries of each Job with its Job_Result, for the Console's Job detail (default on, `hot`). Upgrade every Manager before turning it on; see [Upgrading to Console v2 Phase C](upgrading.md#upgrading-to-console-v2-phase-c) |
| `gateway.trace_url` | gateway | The URL of a Request's trace, with `{trace_id}` in it once, for example `http://127.0.0.1:16686/trace/{trace_id}`; unset gives no Trace_Link. Only Operators get the link |

If you change `limits.max_attempts`, set the `das-jobs` policy `delivery-limit` in `deploy/rabbitmq/definitions.json` to `max_attempts - 1`.

### Client API settings

The Gateway reads these from its config. `deploy/config/gateway.yaml` lists every one with its default (a test keeps that file equal to the defaults), so it is the place to start. They can also be set as environment variables in the usual form, for example `DAS__CLIENT_LIMITS__DEFAULT__RATE=0`. Limits are per API key and shared by every Gateway replica.

| Field | Default | Meaning |
|---|---|---|
| `client_limits.default.rate` | 60 | Requests per second per API key; `0` turns the rate limit off |
| `client_limits.default.burst` | 120 | How many requests may arrive at once before the rate applies |
| `client_limits.default.max_active_requests` | 100 | Unfinished Requests per key; `0` turns the quota off |
| `client_limits.default.max_streams` | 10 | Open event streams per key; `0` turns the cap off |
| `client_limits.default.default_budget` | none | A budget (`max_total_tokens`, `max_cost`) applied to submits that send none, and a cap on what a submit may ask for |
| `client_limits.default.webhook_url` | none | Where terminal events are posted (`https`, unless `allow_insecure_webhooks`) |
| `client_limits.default.webhook_secret_name` | none | The name of the webhook secret that signs them |
| `client_limits.overrides` | none | Per-key settings, matched by Key_Fingerprint; see below |
| `client_limits.idempotency_ttl` | 86400 | Seconds an `Idempotency-Key` is remembered (60 to 604800) |
| `client_limits.allow_insecure_webhooks` | false | Allow `http://` webhook URLs, for testing only |
| `events.max_len` | 1000 | Events kept per Request (100 to 100000); the oldest are dropped beyond it |
| `events.max_connections` | 500 | Event streams one Gateway replica serves at once (`503` beyond it) |
| `events.keepalive` | 15 | Seconds of silence before a `: keepalive` comment is sent (up to 300) |
| `webhook.workers` | 2 | Delivery workers per Gateway replica; `0` turns the sender off on that replica |
| `webhook.timeout` | 10 | Seconds to wait for the receiver's answer |
| `webhook.base_backoff` | 30 | Seconds before the first retry; it doubles each attempt |
| `webhook.max_backoff` | 3600 | The longest wait between attempts (at least `base_backoff`) |
| `webhook.max_attempts` | 8 | Attempts in all before a delivery is `failed` |

To give one API key its own settings, add an entry to `client_limits.overrides` with the key's fingerprint: the first 8 hex characters of `sha256(api_key)`. Fields an entry leaves out are inherited from `client_limits.default`. A fingerprint that matches no configured key, or that is listed twice, stops the Gateway from starting.

```bash
printf %s "$KEY" | shasum -a 256 | cut -c1-8    # Linux: sha256sum; for the placeholder key change-me-api-key this is 484857e0
```

```yaml
client_limits:
  default:
    rate: 30.0
    max_active_requests: 20
    default_budget:
      max_total_tokens: 200000
  overrides:
    - fingerprint: "484857e0"  # the key change-me-api-key
      rate: 600.0
      burst: 1200
      webhook_url: https://hooks.example.com/das
      webhook_secret_name: partner
```

```yaml
events:
  max_connections: 200
webhook:
  workers: 4
  max_attempts: 5
```

A webhook secret is set as `DAS__WEBHOOK_SECRETS__PARTNER` for `webhook_secret_name: partner` (the name is lower-cased). It must be at least 16 characters and comes only from the environment or the secrets file, never from YAML. **Never leave it set but empty:** an empty or short value stops the Gateway from starting. In Docker Compose, `deploy/.env.example` keeps the line commented out and the `gateway` service passes the name through.

### Retention_Policy

By default nothing is deleted. With `retention.enabled: true`, each Manager runs a sweeper that deletes expired data from Redis. Several Managers can sweep at once; each item is deleted and counted (`das_retention_deleted_total{kind}`) once. Requests that are still Pending or Running, and dead letters still `Pending`, are never deleted.

```yaml
# deploy/config/manager.yaml
retention:
  enabled: true
  terminal_request_ttl: 604800   # seconds after a Request finishes before it and all its keys are deleted (1 h to 365 d, default 7 d)
  inbox_ttl: 3600                # seconds after finishing before its inbox stream is deleted (1 min to 7 d, default 1 h)
  dlq_record_ttl: 2592000        # seconds after a dead letter is Replayed or Discarded before it is deleted (1 h to 365 d, default 30 d)
  sweep_interval: 60             # seconds between sweeps (10 to 3600)
  batch_size: 500                # items per kind per sweep (1 to 10000)
```

A deleted Request answers 404 on `GET /v1/requests/{id}`. If Redis fails during a sweep, the sweep stops, keeps the data, and retries at the next interval.

### Price_Table

An optional Price_Table turns token usage into an estimated cost. With it, the Gateway adds `estimated_cost` (total, currency, `complete`, `unpriced_models`, and per-model amounts) to every Request query; without it, `estimated_cost` is `null`. Managers and Workers use it for the `das_llm_estimated_cost_total` metric, so put the same table in every agent's config.

```yaml
pricing:
  currency: USD                  # ISO 4217 code, default USD
  models:                        # 0 to 200 entries; provider/model pairs must be unique
    - provider: openai
      model: gpt-4o-mini
      input_per_million: "0.15"  # price per 1,000,000 tokens, 0 to 1000000, at most 6 decimal places
      output_per_million: "0.60"
    - provider: anthropic
      model: claude-3-5-haiku-latest
      input_per_million: "0.80"
      output_per_million: "4.00"
```

Write prices as quoted strings. They are read as exact decimals; an unquoted YAML number goes through a float first. Provider and model must match the Usage_Record exactly (case-sensitive). Models with no entry are listed in `unpriced_models` and set `complete` to `false`; an empty `models` list makes every model unpriced. An invalid table stops the agent with exit code 2 before it connects to anything.

### Config_Store (settings in Redis)

Operators can change a set of tuning fields at run time without editing files: the Config_Store keeps versioned
documents in Redis for the scopes `global` and `role:gateway|manager|worker`, and every agent layers them onto its file
at start, `role:{role}` over `global`, with the environment still winning:

    env > role:{role} > global > file > default

Only an allowlist of fields can be stored (`GET /v1/admin/config/schema` returns it with each field's mode): `limits`
tuning, `planner`, `review`, `brief`, `worker.handoff_bytes`, `worker.report_debug` and `capability_descriptions`, the
non-secret `llm` model
and sampling settings, `tools`, `pricing`, `retention`, `client_limits`, `events`, `webhook`, `usage` and two `gateway`
fields. The role, addresses, transports, ports, keys, secrets, tenants, metrics, tracing, the sandbox and a Worker's
capabilities never come from Redis. A `hot` field reaches running agents within one heartbeat (they listen on
`das:config:changed` and check again every `limits.heartbeat_interval`): a Manager uses it for Requests it starts
after the change, a Worker for the next Job, the Gateway for the next call. A `restart` field applies when the agent
restarts; until then `GET /v1/admin/agents/{id}/config` lists it under `pending_restart`. A stored
`client_limits.overrides` entry may name any fingerprint, such as a key created through `/v1/admin/keys` or one only
another Gateway holds; an override in the file must still match a key in that file.

```bash
# Seed role:worker from the sample file (fields that cannot be stored are listed and skipped)
das config import --config deploy/config/worker.yaml --scope role:worker --from deploy/config/worker.yaml
das config export --config deploy/config/worker.yaml --scope role:worker
```

Each change is a new version (100 are kept per scope); a rollback stores an old document as a new version, and an
empty document `{}` clears a scope. With an empty Config_Store agents behave exactly as before. An agent that cannot
reach Redis within 5 s at start, or cannot validate a stored version against its own file and env, runs on env and
file and logs a warning. See [Admin API](operations.md#admin-api) for the endpoints.

### Exit codes

| Code | Meaning |
|---|---|
| 0 | Clean shutdown |
| 1 | Unexpected error |
| 2 | Invalid configuration (every bad field is logged) |
| 3 | Transport adapter not installed or incomplete |
| 4 | Dependency (Redis, RabbitMQ, ...) unreachable after `startup_timeout` |
| 5 | Agent registration failed |
| 130 | Interrupted during startup |
