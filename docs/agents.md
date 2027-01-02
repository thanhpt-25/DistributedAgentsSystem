# Agent features (Phases 6 to 8)

Smarter agents, scale and resilience, and agents that work together, with the measured results. Back to the [README](../README.md).

## Smarter agents (Phase 6)

Phase 6 lets a Job return JSON that matches a schema, lets operators pick a model per Capability and a fallback, lets a Request try a new plan after a failure, measures the Planner, and lets a Worker use tools and (carefully) run code. Every feature is **off unless you configure it**; see [Upgrading to Phase 6](#upgrading-to-phase-6) and the [settings table](#phase-6-settings).

### Structured output

A planned Job may carry `output_schema`, a JSON Schema object (at most 16 KiB serialized, nested at most 16 levels). The Planner is told it may add one; a plan with an invalid schema is rejected with the check `invalid_output_schema`. A Job without `output_schema` is dispatched and run exactly as before.

```json
{"jobs": [
  {"job_id": "find", "instruction": "List three facts about the Moon.", "capabilities": ["research"],
   "output_schema": {"type": "object", "properties": {"facts": {"type": "array", "items": {"type": "string"}, "minItems": 3}},
                     "required": ["facts"], "additionalProperties": false}},
  {"job_id": "write", "instruction": "Write one paragraph from the facts.", "capabilities": ["summarize"], "depends_on": ["find"]}
]}
```

The Worker parses the completion as JSON (one Markdown code fence around it is accepted) and validates it against the schema. If it does not match, the Worker makes **one** corrective completion in the same attempt, naming the first violation's JSON path and message (never the rejected content); the tokens of both completions are in the Job_Result usage. If that is still wrong the Job fails with `output_schema_violation: <path>: <message>` and follows the normal retry and dead-letter rules. A valid result is stored as canonical JSON (sorted keys, no extra whitespace). A completion over 256 KiB is a violation without being parsed.

### Models by Capability and the fallback

`llm.capability_models` maps a Capability to a model name: a Worker runs a Job with the model of the Capability it was routed by, else `llm.model`. `llm.fallback_model` is a safety net: when a completion fails with a **permanent** provider error, the LLMProvider makes exactly one further completion with the fallback. An authentication or authorization error (HTTP 401 or 403) does **not** trigger it, because no other model will be let in either. The Planner and Summarizer use `llm.model` and the fallback, never a Capability model. The Job_Result header `x-llm-model` and the usage records name the model that really answered, so cost estimates use its price. `das_llm_fallbacks_total{provider, model}` counts each use, `model` being the one that failed. An empty model name is a configuration error naming the field.

```yaml
llm:
  provider: anthropic
  model: claude-sonnet-5-5
  capability_models:
    summarize: claude-haiku-5-5
  fallback_model: claude-opus-5-5
```

### Replanning

`limits.max_replans` (0 to 3) is **off by default**. Above 0, when every Job of a Request is terminal and at least one Failed or was Skipped, the Manager asks the Planner for a new plan instead of finishing the Request. The new plan keeps every Succeeded Job unchanged and replaces the rest (fresh Job ids); it is written atomically under the lease and the Request stays Running. A `request.replanned` event carries `replans`, `failed_jobs` and `new_jobs`, and the Request view has `replans` (0 when never replanned). A budget still bounds the whole Request, replanning tokens included, and a budget stop is never replanned. If replanning itself fails, the Request fails with its original error. Replaying the dead letter of a replaced Job is refused.

```yaml
limits:
  max_replans: 1
```

### Plan evaluation

`das eval-plans` runs the real Planner, with the configured provider, over a JSON Lines dataset (`--dataset`) and prints a JSON report (per-line results and the valid ratio, expectation ratio, mean attempts and total tokens).

```bash
das eval-plans --config deploy/config/manager.yaml --dataset plans.jsonl --min-pass 0.9
```

A dataset line is a JSON object with `prompt`, `capabilities` (what the Planner is offered) and an optional `expect` (`min_jobs`, `max_jobs`, `require_capabilities`, `forbid_capabilities`, `require_output_schema`):

```jsonl
{"prompt": "Research the Moon and summarize it", "capabilities": ["research", "summarize"], "expect": {"min_jobs": 2, "require_capabilities": ["summarize"]}}
{"prompt": "Say hello", "capabilities": ["chat"], "expect": {"max_jobs": 1}}
```

Exit code **0** when both ratios reach `--min-pass` (default 0, so a run without a threshold never fails on quality), **1** when either falls short, and **2** for a dataset line or configuration that cannot be used (the line number is named; no LLM call has been made). Logs go to stderr, the report alone to stdout.

### Tools

A Worker can let the model call tools. Nothing is enabled by default. Each enabled tool is advertised as a Capability, `tool-calculator`, `tool-http-fetch` or `tool-current-time`; a Job that requires such Capabilities is offered **exactly** those tools, and a Job that requires none runs as before. The Worker loops: complete, run each requested tool, append the results, complete again, until the model answers in text. A Job may use `tools.max_rounds` rounds of tools and is then asked once more; a model that still asks for tools fails the Job with `tool_rounds_exceeded`. The tokens of every round are in the usage; the Job timeout and a cancel stop the loop, also during a tool call. A tool's error, refusal or timeout goes back to the model as the result text, never as a failure of the Job, cut to `tools.max_result_bytes`. Tool names and result sizes are logged, never arguments or results. `das_tool_calls_total{tool, outcome}` counts calls (`ok`, `error`, `timeout`). The LLM provider must support tools (all four do); a Worker that enables a tool with one that does not exits with code 2.

- `calculator`: arithmetic through a safe parser (numbers, `+ - * / // % **`, parentheses, a few math functions), never `eval`, with limits on length, nesting, exponent and result size.
- `http_fetch`: `GET` only, `https` only (`http` only with `allow_http`), only the hosts in `allowed_hosts` (at least one is required to enable it), the default port, no credentials in the URL, **no redirects**, a timeout and a size cap. It refuses a host that resolves to a private, loopback, link-local or reserved address, however it is written, and it connects to the address it checked, so a changing DNS answer cannot redirect it.
- `current_time`: the current UTC time from the Worker's clock.

```yaml
tools:
  enabled: [calculator, current_time, http_fetch]
  max_rounds: 4
  http_fetch:
    allowed_hosts: [docs.example.com]
```

### Code execution

> **Warning.** A Code_Worker runs code written by a language model, which a prompt can steer. The sandbox makes this safer, not safe. It is **off by default**; enable it only on a **dedicated host** you can afford to lose, and read [docs/security/code-execution.md](security/code-execution.md) first (threat model, every limit, what the sandbox does not protect against, and how to run one).

A Worker with `sandbox.enabled: true` advertises `code-execution`; a Job that requires it is offered one tool, `run_python`, through the tool loop above. Each run is a throwaway container with no network, a read-only root, a small scratch directory, all capabilities dropped, no privilege gain, a non-root user, and memory, CPU, process, time and output limits that have ceilings no configuration can raise (timeout 60 s, 1 GiB, 2 CPUs, 256 processes, 64 KiB of output). The code goes in on stdin: no mount, nothing on the host disk, never logged. The container is always removed. At start-up the Worker asks the container runtime and exits with code 4 naming it if it does not answer. **Never mount the container runtime's socket** into any container: the repository's Compose files and Helm chart do not, and a test fails if they ever do. `das_sandbox_runs_total{outcome}` counts runs (`ok`, `error`, `timeout`, `killed`).

```yaml
worker:
  capabilities: [llm]
sandbox:
  enabled: true
  container_cli: docker
  image: python:3.12-slim
  oci_runtime: runsc
  timeout: 10
  memory_mb: 256
```

### Phase 6 settings

| Field | Default | Range | Purpose |
|---|---|---|---|
| `llm.capability_models` | none | Capability to non-empty model name | Model per Capability |
| `llm.fallback_model` | none | a non-empty model name | One more try after a permanent error |
| `limits.max_replans` | 0 | 0 to 3 | Replans per Request; 0 is off |
| `tools.enabled` | none | calculator, http_fetch, current_time | Tools the Worker offers |
| `tools.max_rounds` | 4 | 1 to 10 | Rounds of tool use per Job |
| `tools.max_result_bytes` | 16384 | 256 to 262144 | Bytes of a tool result the model sees |
| `tools.http_fetch.allowed_hosts` | none | up to 50 host names; at least 1 to enable `http_fetch` | Hosts it may fetch from |
| `tools.http_fetch.allow_http` | false | true or false | Also allow plain `http` |
| `tools.http_fetch.timeout` | 10 | 1 to 60 | Seconds per fetch |
| `tools.http_fetch.max_bytes` | 1048576 | 1024 to 10485760 | Bytes of a response read |
| `sandbox.enabled` | false | true or false | Make this Worker a Code_Worker |
| `sandbox.container_cli` | docker | docker or podman | Container runtime CLI |
| `sandbox.image` | python:3.12-slim | a plain image reference | Image a run starts from |
| `sandbox.oci_runtime` | none | a plain runtime name such as runsc | Alternative OCI runtime |
| `sandbox.timeout` | 10 | 1 to 60 | Seconds before a run is killed |
| `sandbox.memory_mb` | 256 | 64 to 1024 | Memory of a run, no swap |
| `sandbox.cpus` | 1 | 0.1 to 2 | CPUs of a run |
| `sandbox.pids` | 64 | 16 to 256 | Processes of a run |
| `sandbox.output_bytes` | 16384 | 256 to 65536 | Bytes of output kept |

### Upgrading to Phase 6

With none of the new configuration set, nothing changes: every response, message and metric of Phase 5 is the same, apart from one additive field, `replans` (0), in the Request view, and the additions to the OpenAPI document and the metrics catalog. A message without `output_schema` is encoded byte for byte as before, and the contract baseline changed only by additions. Upgrade Gateways, Managers and Workers in any order; turn features on one at a time. A Worker that lists `code-execution` without `sandbox.enabled` does not start.

## Scale and resilience (Phase 7)

Phase 7 lets Redis survive the loss of its master, adds two more Transports (HTTP and Kafka), and adds a load test so you can see what a stack takes. Every feature is **off unless you configure it**; see [Upgrading to Phase 7](#upgrading-to-phase-7), the [settings table](#phase-7-settings) and what is [not in Phase 7](#not-in-phase-7).

### Redis Sentinel

All durable state is in Redis, so Redis was the one thing whose loss stopped everything. With Redis Sentinel (one master, replicas, and at least three Sentinels) a Failover costs a few seconds instead of the platform. Point every role at the Sentinels instead of a URL:

```yaml
redis:
  mode: sentinel
  sentinels: [sentinel-1:26379, sentinel-2:26379, sentinel-3:26379]
  master_name: mymaster
  db: 0
```

- `mode` is `standalone` (the default: only `url`, behaviour as before) or `sentinel`. In `sentinel` mode `sentinels` (1 to 10 `host:port`) and `master_name` are required, `url` is refused, and a field that belongs to the other mode is refused, each with an error that names it. `mode: cluster` is refused, with the reason: the State_Store scripts update keys in different slots at once, so Redis Cluster cannot run them.
- The passwords are secrets, accepted only from the environment or the secrets file, never YAML: `DAS__REDIS__PASSWORD` and `DAS__REDIS__SENTINEL_PASSWORD`. `sentinel_tls: true` talks TLS to the Sentinels.
- Every role (Gateway, Manager, Worker) builds its Redis client through one function in `das/state/redisclient.py`; nothing else creates one.
- When the master changes, a command that failed with a connection error or a `READONLY` error is retried up to 3 times after 0.2, 0.5 and 1 second. A retried script is safe: every script is keyed by the Lease epoch, so a repeat answers `LEASE_LOST`, `REQUEST_TERMINAL` or the same result. A Lease that expired during the Failover is lost, a live one is kept, and no Job_Result is applied twice (a property test with a fake Redis that fails at a chosen call checks this).
- The health check reports Redis unhealthy while no master is reachable and healthy again once Sentinel names one. The metrics `das_redis_failovers_total` (the client switched master) and `das_redis_retries_total{reason}` (`connection` or `readonly`) count what happened.
- **The key layout did not change**, so there is nothing to migrate: tenant, index and Request keys stay in one Redis, and a stack can move between `standalone` and `sentinel` with its data.

To try it, `docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.sentinel.yml --profile sentinel up -d` starts one master, one replica and three Sentinels and points every agent at them; stop `redis` and the replica is promoted in a few seconds. The Helm chart takes `redis.mode: sentinel` with `redis.sentinels` and `redis.masterName` (see `deploy/helm/das/README.md`).

### HTTP transport

Where AMQP is not allowed, agents can exchange Jobs and results over plain HTTPS. The Gateway serves an HTTP broker on its Ops_Port, keeping its queues in the Redis the stack already has (streams with a consumer group); Managers and Workers use the `http` Transport against it. Control messages still use gRPC.

```yaml
transports:
  jobs: http
  control: grpc
http:
  url: http://gateway.internal:8081
  poll_wait: 20
```

On the Gateway:

```yaml
http_broker:
  enabled: true
  visibility_timeout: 30
```

- One shared token protects the broker, a secret like the others: `DAS__HTTP_BROKER__TOKEN` on the Gateway and `DAS__HTTP__TOKEN` on the agents, 16 to 256 characters, never in YAML. The broker is off unless `http_broker.enabled` is true and then requires the token; only a Gateway can serve it. Put TLS in front of the Ops_Port when it crosses a network you do not trust.
- `publish` returns only after Redis has the Message; a subscriber long-polls (`http.poll_wait` seconds) and takes at most as many Messages as it has free slots; a Message not acknowledged within `visibility_timeout` seconds is delivered again, and past `max_attempts - 1` returns a Job goes to the dead-letter destinations with the same headers the other Transports write. A Message is at most 1 MiB and a batch at most 100.
- A Manager or Worker whose transports are `http` and `grpc` needs no `rabbitmq` section. `docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.http-transport.yml up -d` runs the stack that way, with RabbitMQ not started; it needs `DAS_HTTP_BROKER_TOKEN` in `deploy/.env`.

### Kafka transport

The `kafka` Transport (`aiokafka`) carries the same codec bytes and headers as the others. Each destination is a topic named as the RabbitMQ queue with characters Kafka does not allow replaced (`das.jobs.<capability>`, `das.results`, `das.dlq`), created on first use when `kafka.auto_create_topics` is true.

```yaml
transports:
  jobs: kafka
  control: grpc
kafka:
  bootstrap_servers: [kafka-1:9092, kafka-2:9092]
  security_protocol: SASL_SSL
  sasl_mechanism: SCRAM-SHA-512
  sasl_username: das
  ssl_cafile: /etc/das/kafka-ca.pem
  partitions: 6
  replication_factor: 3
```

- Credentials are secrets, from the environment or the secrets file only: `DAS__KAFKA__SASL_PASSWORD` and `DAS__KAFKA__SSL_KEY_PASSWORD`. A SASL protocol requires its username and password; credentials or TLS files beside a protocol that would not use them are refused rather than ignored, and a certificate needs its key.
- `publish` uses an idempotent producer with `acks=all` and returns when the broker has the record. A consumer group per destination commits an offset only after `acknowledge`, and only up to the lowest Message still in flight, so an acknowledgement out of order never carries an unfinished Message past the commit point; a rebalance commits what was acknowledged and never what was not.
- Kafka has no requeue or dead letter, so the adapter makes them: a requeue goes to `<topic>.retry` with a delay stamp (`kafka.retry_delay` seconds) and the original is committed; a reject, or a Job past its delivery limit, goes to `das.dlq` with the standard headers. High priority goes to `<topic>.high`, which is read first. `request_reply` uses a per-process reply topic.
- Authentication is plain SASL (PLAIN or SCRAM) and TLS; the shared transport tests run against an in-memory cluster and, in the integration suite, against a real single-node Kafka (KRaft) under Docker.

### Load testing

`das loadtest` drives a running stack through its client API and writes a Capacity_Report; `das loadtest-compare` says whether a change made it slower.

```bash
das loadtest --gateway http://localhost:8080 --key "$KEY" --profile ramp --transport rabbitmq --out report.json --setting managers=2 --setting workers=2
das loadtest-compare base.json report.json --max-regression 0.1
```

- A Load_Profile is a list of steps (Requests per second for some seconds) and a prompt mix. Built in: `smoke` (2 per second for 10 seconds), `steady` (10 for 60) and `ramp` (2, 5, 10, 20 and 40 per second, 30 seconds each); `--profile` also takes the path of a YAML file with `steps`, or `rate` and `duration`, and optional `prompts`.
- The run is open loop: arrival times are fixed in advance, so a slow stack is offered the same load as a fast one, and each send records how late it was. Each Request is polled to a terminal state (`--poll-interval` 0.5 seconds, `--request-timeout` 120).
- The report holds throughput, the error rate, the percentiles 50, 90 and 99 of the submit time and of the total time of the Requests that completed, and the **saturation point**: the highest rate at which every step up to it kept the error rate at most `--max-error-rate` (0.01) and the p99 of the total time at most `--max-p99-ms` (10000). It also holds the machine, the DAS version, the transport and the settings you gave with `--setting KEY=VALUE` (managers, workers, the stub's latency), so a number never travels without its context; `--transport` is required.
- The API key comes from `--key` or `DAS_LOADTEST_KEY` and is never printed or written. Exit codes: 0, 2 for a profile, key or option that cannot be used, 4 when the Gateway cannot be reached. `das loadtest-compare` exits 1 when throughput fell or the p99 rose by more than `--max-regression` (a ratio, default 0.1), 0 when not, 2 for reports it cannot compare (different profiles).
- The Gateway's default per-key rate limit (60 requests per second) would measure itself: raise or turn off `client_limits` for the key a load test uses. The end-to-end stub LLM takes `STUB_LATENCY_MS` and `STUB_FAILURE_RATE`, so a run measures DAS and not a provider.

**One reference run, on one machine, not a guarantee** (details and the raw reports are in [`docs/capacity/README.md`](capacity/README.md)): 2 Managers and 2 Workers in Docker Compose on a 10-CPU, 16 GiB Apple silicon laptop, a stub LLM answering in 50 ms, the `ramp` profile. On RabbitMQ all 2310 Requests completed and the stack kept inside its limits up to **20 Requests per second**, queueing beyond that. On the HTTP transport it kept inside them up to **10**, and above that many submits timed out; why has not been investigated. A real LLM takes seconds, so your numbers will be lower.

### Phase 7 settings

| Field | Default | Range | Purpose |
|---|---|---|---|
| `redis.mode` | standalone | standalone or sentinel | One Redis by `url`, or the master Sentinel names |
| `redis.sentinels` | none | 1 to 10 host:port, with `sentinel` | The Sentinels to ask |
| `redis.master_name` | none | letters, digits, dots, hyphens, underscores, up to 64, with `sentinel` | The master the Sentinels monitor |
| `redis.db` | 0 | 0 to 15 | Database, with `sentinel` |
| `redis.password` | none | a secret, environment only | Redis password |
| `redis.sentinel_password` | none | a secret, environment only | Sentinel password |
| `redis.sentinel_tls` | false | true or false | TLS to the Sentinels |
| `http.url` | required | an http or https URL | Where the HTTP broker is (the Gateway's Ops_Port) |
| `http.token` | none | a secret of 16 to 256 characters, environment only | Token sent to the broker; required with an `http` transport |
| `http.poll_wait` | 20 | 1 to 30 | Seconds one long poll waits for a Message |
| `http_broker.enabled` | false | true or false, Gateway only | Serve the HTTP broker on the Ops_Port |
| `http_broker.token` | none | a secret of 16 to 256 characters, environment only | Token the broker requires; required when enabled |
| `http_broker.visibility_timeout` | 30 | 5 to 600 | Seconds before an unacknowledged Message is delivered again |
| `kafka.bootstrap_servers` | required | 1 to 10 host:port | The brokers to connect to |
| `kafka.security_protocol` | PLAINTEXT | PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL | How to talk to the brokers |
| `kafka.sasl_mechanism` | PLAIN | PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512 | With a SASL protocol |
| `kafka.sasl_username` | none | a non-empty name, with a SASL protocol | SASL user |
| `kafka.sasl_password` | none | a secret, environment only, with a SASL protocol | SASL password |
| `kafka.ssl_cafile` | none | a file path, with SSL or SASL_SSL | CA that signed the brokers |
| `kafka.ssl_certfile` | none | a file path, with `ssl_keyfile` | Client certificate (mutual TLS) |
| `kafka.ssl_keyfile` | none | a file path, with `ssl_certfile` | Client key |
| `kafka.ssl_key_password` | none | a secret, environment only | Password of the client key |
| `kafka.partitions` | 3 | 1 to 100 | Partitions of a topic the adapter creates |
| `kafka.replication_factor` | 1 | 1 to 5 | Replicas of a topic the adapter creates |
| `kafka.auto_create_topics` | true | true or false | Create topics on first use |
| `kafka.retry_delay` | 1 | 0 to 60 | Seconds a requeued Message waits in the retry topic |

`redis.url` stays what it was; it is now optional in the schema only because a `sentinel` configuration has none (`standalone` still requires it). The secrets are listed under [Configuration](configuration.md) with the others and are redacted from logs.

### Upgrading to Phase 7

With none of the new configuration set, nothing changes: every response, message, key and metric of Phase 6 is the same, apart from the two new metrics, and the codec bytes are identical. The packages that define what is sent and stored (the codec, the models, the Lua scripts, the key layout, the planner, the Manager and the Worker) are byte for byte what they were, and the contract baseline changed only by additions. Upgrade Gateways, Managers and Workers in any order; turn features on one at a time. `das.manager` and `das.worker` import no client library (not `aiokafka`, not Redis or its Sentinel client): that is enforced by the import contract.

### Not in Phase 7

- **Redis Cluster.** The State_Store scripts update keys in different slots at once; Sentinel gives availability, not sharding.
- **Multi-region.** One Redis (with its replicas) and one broker; nothing replicates between regions.
- **Exactly-once delivery.** Every Transport is at-least-once with idempotent handling: a Message may be delivered again, and the reducer discards the duplicate.

## Agents that work together (Phase 8, in progress)

Phase 8 improves how agents cooperate, and starts by measuring. The spec is `.kiro/specs/das-agent-collaboration/`; P0 (measure first), P1 (what agents are told), P2 (review) and the long-input fixes (Req 19) are in.

### Answer evaluation

`das eval-answers` runs a task set and grades every answer with an LLM judge (the provider in `--config`). `--mode das` submits each prompt to a running Gateway and grades the Request's `final_result.summary`; `--mode single` sends each prompt as one direct completion to the same provider, for a baseline without DAS. Tasks run one at a time.

```bash
DAS_EVAL_KEY=... das eval-answers --config deploy/config/manager.yaml --dataset tests/eval/answers.jsonl --mode das --gateway http://127.0.0.1:8080
das eval-answers --config deploy/config/manager.yaml --dataset tests/eval/answers.jsonl --mode single --only analysis-amdahl --min-score 0.7
```

`--record` stores the report on the Gateway for the console's Quality page once it is printed, with an Operator key from `--record-key` or `DAS_EVAL_RECORD_KEY` (else the run's own key) and the labels `--task-set` (default: the dataset's file name), `--commit` and `--note`. A report that cannot be recorded exits 2 (refused) or 4 (Gateway unreachable), whatever the score. Reports already on disk are recorded with `das eval-runs import FILE... --gateway URL`; see [Eval_Runs](operations.md#admin-api).

```bash
DAS_EVAL_RECORD_KEY=... das eval-answers --config deploy/config/manager.yaml --dataset tests/eval/answers.jsonl --mode single --gateway http://127.0.0.1:8080 --record --commit "$(git rev-parse --short HEAD)"
```

The checked-in set, `tests/eval/answers.jsonl`, has 41 tasks: simple controls, multi-part tasks (research, code review, memo), analysis with checkable facts, and time-aware tasks. A line has `id`, `kind` (`simple`, `multi`, `analysis`, `time`), `prompt`, `capabilities`, a `rubric` of weighted checks and optional `must_include` / `must_not_include` strings; `{today}` and `{year}` in a check or string are replaced with the run's date:

```jsonl
{"id": "time-today", "kind": "time", "prompt": "What is today's date? Answer in ISO 8601 format (YYYY-MM-DD).", "capabilities": ["research"], "rubric": [{"id": "date", "check": "Gives {today}", "weight": 4}, {"id": "format", "check": "Uses YYYY-MM-DD", "weight": 1}], "must_include": ["{today}"]}
```

A task's score is the weighted mean of the judge's per-check scores (0 to 1) and the string checks (weight 1 each). The judge's reply must be JSON that matches a schema; it is asked once more, then counted as a judge failure and left unscored. A task with no answer scores 0. The JSON report on stdout has each task's score, checks, tokens, LLM calls and latency, and totals: `mean_score` (overall and by kind), p50 and p95 `latency_ms`, `total_tokens`, `mean_tokens`, `mean_llm_calls`, judge failures and the judge's own tokens. In `--mode das` the LLM calls are a lower bound (planning, dispatched Job attempts and the summarize call; planner retries and tool turns are not visible in the Request view).

The hard set, `tests/eval/hard.jsonl` (24 tasks), adds the kinds `long` (one 60 to 150 KB input, questions answered in far-apart places), `fanout` (10 to 20 independent parts, one check each), `compute` (exact numbers over provided data) and `synth` (a long input and one cross-cutting deliverable); a rubric may have up to 20 checks. `uv run python tests/eval/gen_hard.py` writes it and its inputs in `tests/eval/fixtures/` from a fixed seed and computes the ground truth. A prompt may name a file next to the dataset as `{file:fixtures/name.txt}`: both modes get the prompt with the file inlined as `<file name="...">...</file>`, the judge gets it with the placeholder, and a path outside the dataset's directory is a dataset error. The totals' `by_kind` gives each kind's score, failures, mean tokens, mean LLM calls and p50/p95 latency. Raise the Gateway's and the Manager's `limits.max_prompt_length` to run it through DAS.

Exit code **0** when `mean_score` reaches `--min-score` (default 0), **1** when it falls short or nothing was graded, **2** for a dataset, option, key or configuration that cannot be used, **4** when the Gateway cannot be reached. The API key comes from `--key` or `DAS_EVAL_KEY` and is never printed. An LLM judge can be wrong: spot-check grades by hand before trusting a difference.

### What agents are told (P1)

- **Job brief.** A Job dispatch carries the Request's goal (whole up to `brief.full_goal_chars`, default 32,000 characters; past it the start, with the whole prompt in `request_text` for the Worker's `read_request(offset, length)` tool), a one-line outline of the plan, the Job's role (its routing Capability) and today's UTC date; the Worker shows them before the instruction. The Planner and the Summarizer are told the date too. Each field is optional on the wire and left out when unset.
- **Truncation.** A reply that stops at the output token limit fails the attempt as `output_truncated` and is retried like any failed attempt; `das_job_truncated_total{capability}` counts them.
- **One writer.** The Planner may mark one Job, a sink of the plan, `"final": true`. When it succeeds its result is the answer and the Summarizer is not called.
- **Easy routing.** With `planner.triage` (default on) the Planner may reply `{"mode": "single", "capability": ...}` for a one-step request that needs a Worker, or `{"mode": "direct"}` for one it can answer in one reply. A direct request gets one plain completion on the Manager (operation `answer`, with today's date) as its result, with no Worker and no Summarizer; under review a rework repeats that call with the feedback. `planner.triage_fast` (default on) sends a prompt under 300 characters straight to that call, skipping the planning call.
- **Long inputs.** The reviewer reads the Request whole up to `review.max_request_chars` (default 400,000 characters; past it, it is told where the cut is and not to fail a claim on the unseen part). With `planner.triage_excerpt: true` (default off: measured, it made the planner split long documents it could have answered directly) the planning call for a prompt over 12,000 characters sees only its first and last 4,000 characters and its length; a direct answer and every Job still get all of it. On a Code_Worker, `run_python` code can read the whole request (or the Job's goal) as the read-only file `/scratch/request.txt`, passed on stdin with the code, never mounted.
- **Capability cards.** `worker.capability_descriptions` maps a Capability to one line (at most 200 characters); the planning prompt shows it next to the name.

### Phase 8 evaluation results

Every number below comes from `das eval-answers` with the model `cx/gpt-6-luna` behind an OpenAI-compatible endpoint on the test machine, the same model as the judge, review mode `final` unless noted, and **one run per setting**. Differences of a few hundredths are within the noise of one run and an LLM judge; read the per-task reports before trusting one. The raw reports and the full write-ups are in [`docs/benchmarks/eval-baseline/`](benchmarks/eval-baseline/) (the 41-task set) and [`docs/benchmarks/eval-hard/`](benchmarks/eval-hard/) (the 24-task hard set).

The 41-task set (`simple` 10, `multi` 16, `analysis` 10, `time` 5). P0 and P1 were only run on the 12-task subset below.

| | P2 | F-fixes | R1 | R1 + `triage_fast` | C1-C3 + `triage_fast` | single, no date | single, with date |
|---|---|---|---|---|---|---|---|
| **Mean score** | 0.922 | 0.945 | 0.953 | **0.976** | 0.968 | 0.914 | 0.974 |
| `simple` | 0.951 | 0.927 | 0.951 | 0.966 | 0.951 | 0.961 | 0.946 |
| `multi` | 0.894 | 0.955 | 0.929 | 0.974 | 0.968 | 0.987 | 0.988 |
| `analysis` | 0.986 | 0.919 | 0.986 | 0.977 | 0.986 | 0.986 | 0.986 |
| `time` | 0.829 | 1.00 | 0.967 | 1.00 | 0.967 | 0.443 | 0.967 |
| Tokens per task | 3,037 | 3,352 | 3,500 | 1,908 | 1,776 | 355 | 359 |
| LLM calls per task | 2.85 | 2.12 | 2.24 | 1.56 | 1.59 | 1.0 | 1.0 |
| Latency p50 / p95 | 19.2 s / 50.5 s | 10.1 s / 52.6 s | 12.1 s / 54.6 s | 8.1 s / 57.7 s | 8.1 s / 46.6 s | 5.6 s / 16.3 s | 6.4 s / 16.8 s |

The 12-task subset, phase by phase (`simple` 3, `multi` 4, `analysis` 3, `time` 2):

| | P0 | P1 | P2, review off | P2, review final | P2, review all | single, no date |
|---|---|---|---|---|---|---|
| **Mean score** | 0.857 | **0.983** | 0.916 | 0.977 | 0.965 | 0.875 |
| `multi` | 0.916 | 0.948 | 0.790 | 0.931 | 0.894 | 0.969 |
| `time` | 0.310 | 1.00 | 0.917 | 1.00 | 1.00 | 0.310 |
| Tokens per task | 1,848 | 2,045 | 2,157 | 3,289 | 2,989 | 365 |
| LLM calls per task | 3.5 | 2.67 | 2.5 | 2.92 | 2.58 | 1.0 |
| Latency p50 / p95 | 16.2 s / 45.5 s | 10.1 s / 36.4 s | 5.1 s / 39.5 s | 13.1 s / 70.8 s | 9.1 s / 59.7 s | 5.4 s / 28.4 s |

`simple` and `analysis` scored 1.00 in every column. After the F-fixes the same subset scored 0.990.

The hard set, by kind (6 tasks each): score, then tokens and LLM calls per task, then p50 / p95 latency.

| Kind | DAS before C1-C3 | DAS after C1-C3 | DAS now | single |
|---|---|---|---|---|
| `long` | 0.758 · 60,865 · 1.0 · 24 s / 34 s | **0.983** · 111,627 · 3.5 · 28 s / 52 s | **0.983** · 64,040 · 1.0 · 12 s / 22 s | 0.938 · 19,019 · 1.0 · 3 s / 9 s |
| `fanout` | 0.993 · 6,983 · 2.17 · 32 s / 64 s | **1.00** · 7,959 · 3.17 · 32 s / 84 s | (not rerun) | 0.981 · 1,151 · 1.0 · 13 s / 24 s |
| `compute` | **0.943** · 14,086 · 2.17 · 38 s / 167 s | 0.790 · 12,389 · 2.17 · 32 s / 56 s | 0.807 · 17,370 · 2.67 · 38 s / 60 s | 0.760 · 2,241 · 1.0 · 13 s / 38 s |
| `synth` | 0.807 · 119,177 · 4.5 · 66 s / 95 s | 0.765 · 197,050 · 4.0 · 46 s / 105 s | **0.990** · 232,245 · 4.17 · 46 s / 101 s | 0.921 · 27,114 · 1.0 · 8 s / 21 s |
| **All 24** | 0.875 · 50,278 · 2.46 · 38 s / 95 s | 0.885 · 82,256 · 3.21 · 38 s / 84 s | **0.945** · 80,404 | 0.900 · 12,381 · 1.0 · 11 s / 24 s |

"DAS now" is after the request file for sandboxed code and the new defaults (`triage_fast` on, `triage_excerpt` off); only `long`, `compute` and `synth` were rerun, and its "All 24" takes `fanout` from the run before. Judge failures: none in any run. Answer failures: none, except one in "DAS now" (`compute-loan`, triaged to the calculator Worker, which ran out of tool rounds).

Where DAS wins and where it loses, on these runs:

- **Wins: dates.** Telling every step today's date (P1) took `time` from 0.31 to 1.00; a single call without the date stays at 0.44.
- **Wins: many independent parts.** `fanout` is 1.00 against 0.98 for a single call, and `multi` closed most of its gap once Jobs got the goal and one writer (0.894 to 0.97).
- **Wins: exact computation on data.** `compute` runs code in the sandboxed Code_Worker, which now reads the request as a file: 0.81 against 0.76 for a single call (0.94 in the first run, before one routing miss).
- **Wins: long inputs and synthesis, after Req 19.** The reviewer and every Job read the whole request: `long` 0.76 to 0.98 and `synth` 0.81 to 0.99, both above a single call (0.94 and 0.92).
- **Loses: cost and latency.** DAS spends 5x to 10x the tokens of one call and is slower at p50 on every set; `triage_fast` (now on by default) halves the gap on short prompts.
- **Lost, then fixed: showing the planner an excerpt.** With `planner.triage_excerpt` on, the planner could not see that a long document with one question is answerable directly: `long` cost 1.7x the tokens and 2.3x the p50 for the same score. It is now off by default.
- **Open: tool routing.** One `compute` task went to the calculator Worker instead of the Code_Worker and ran out of tool rounds; preferring `code-execution` for multi-step arithmetic is the next fix.

## Running on a local model: measured, and where you can help

We ran the Compose stack against a real local model (`gemma4:e4b` in host Ollama), with one request and with three at once. **One machine, one run per setting, not a guarantee**; the full report, raw data and reproduction steps are in [`docs/benchmarks/gemma-local.md`](benchmarks/gemma-local.md).

| Run | Result |
|---|---|
| 1 request, multi-part prompt (research, code review, memo) | planned into 3 Jobs, `Completed` in **248 s**, 0 failures |
| 3 requests at once | all `Completed` in **805 s**, 0 failures, 0 retries: about the same as three in a row (744 s) |

The Gateway accepted each submit in 25 to 28 ms; the single local model was the bottleneck, so extra Managers and Workers would not have helped. The output was correct, apart from a memo header with an invented date (nothing passes the current date to the model).

Open questions this raised, each small enough to try in an afternoon: why concurrency gave no speedup (`OLLAMA_NUM_PARALLEL`, or a hosted provider); a cap on concurrent LLM calls; giving agents the current date; the HTTP transport's ceiling above 10 requests per second; how much plans vary between identical prompts. The [report](benchmarks/gemma-local.md#where-you-can-help) lists them with context. If a number does not reproduce on your machine, open an issue with your hardware, model and the `--out` JSON.
