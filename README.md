# Distributed Agent System (DAS)

DAS turns a natural-language prompt into a plan of Jobs, runs those Jobs on Worker agents spread across machines, and returns a summarized Final_Result.

- **Gateway**: HTTP API for submitting, querying, and cancelling Requests.
- **Manager**: claims a Request (via a Redis lease), asks an LLM for a Job plan (a DAG), dispatches Jobs, retries failures, and summarizes results. Run several for failover.
- **Worker**: declares Capabilities (e.g. `research`, `code-review`), consumes matching Jobs, and calls an LLM to do the work.

Infrastructure: RabbitMQ (job queues), Redis (state and agent registry), gRPC (control messages such as cancel). LLM providers: OpenAI, Anthropic, AWS Bedrock, or Ollama.

## Quick start (Docker Compose)

Requires Docker with Compose v2.30+ (the stack uses `post_start` hooks).

```bash
cp deploy/.env.example deploy/.env
# edit deploy/.env: RabbitMQ password, DAS_GATEWAY_API_KEYS, LLM provider/model/key
docker compose -f deploy/docker-compose.yml up -d --build
```

This starts RabbitMQ, Redis, one Gateway on port 8080, two Managers, and two Workers (`research,summarize` and `code-review`).

To use a local model instead of a hosted provider, set the Ollama lines in `deploy/.env`, then:

```bash
docker compose -f deploy/docker-compose.yml --profile ollama up -d
docker compose -f deploy/docker-compose.yml exec ollama ollama pull llama3.2
```

A measured run with a local Gemma model, and how to reproduce it, is in [`docs/benchmarks/gemma-local.md`](docs/benchmarks/gemma-local.md).

Stop everything with `docker compose -f deploy/docker-compose.yml down` (add `-v` to delete data).

## First request

Every `/v1` call needs an `X-API-Key` header with one of the keys from `DAS_GATEWAY_API_KEYS`.

```bash
KEY=change-me-api-key
GW=http://localhost:8080

# Submit a prompt: 202 {"request_id": "..."}
curl -s -X POST $GW/v1/requests -H "X-API-Key: $KEY" \
  -H 'Content-Type: application/json' \
  -d '{"prompt": "Research the CAP theorem and summarize the trade-offs"}'

# Check progress: status, Jobs, and final_result once Completed
curl -s $GW/v1/requests/REQUEST_ID -H "X-API-Key: $KEY"
```

The full API (errors, idempotent submits, budgets, rate limits, event streams, webhooks, OpenAPI) and the Python client `das-client` are in [docs/api.md](docs/api.md).

## How it works

```
client ──HTTP──▶ Gateway ──▶ Redis (Requests, leases, registry)
                                 ▲
                   Manager ──────┘  plan (LLM) ─▶ Jobs ─▶ RabbitMQ / HTTP / Kafka ─▶ Workers (LLM, tools, sandbox)
                      ▲                                                                  │
                      └──────────────────────────── Job_Results ◀────────────────────────┘
```

- **Redis is the source of truth; queues only deliver.** Every state change is an atomic Lua script guarded by the owning Manager's lease, so any Manager can take over a Request when another dies.
- **At-least-once delivery, idempotent handling.** Results are keyed by Job and attempt; duplicates and stale attempts are discarded.
- **Capability routing.** Each Capability has its own queue; a Worker only pulls Jobs it can do.
- **Pluggable transports and LLM providers.** Managers and Workers talk to the network only through a transport interface (RabbitMQ by default, or HTTP or Kafka) and to models only through a provider wrapper with retries and timeouts.
- **Multi-tenant.** API keys belong to tenants with Scopes, quotas, priority and usage reports.

## Features

| Area | What you get | Docs |
|---|---|---|
| Client API | Idempotency keys, budgets, rate limits and quotas, SSE event streams, signed webhooks, Python client | [api.md](docs/api.md) |
| Tenancy | Tenants and Scopes, request priority, usage reports | [tenancy.md](docs/tenancy.md) |
| Operations | Prometheus, Grafana and Jaeger, Ops_Port endpoints, Admin API (dead letters, drain), Helm chart, scaling, multiple hosts | [operations.md](docs/operations.md) |
| Smarter agents (Phase 6) | Structured output, a model per Capability with a fallback, replanning, plan evaluation, tools, sandboxed code execution | [agents.md](docs/agents.md#smarter-agents-phase-6) |
| Scale and resilience (Phase 7) | Redis Sentinel, HTTP and Kafka transports, load tests and a reference capacity run | [agents.md](docs/agents.md#scale-and-resilience-phase-7) |
| Agents that work together (Phase 8) | `das eval-answers`, job briefs with goal and date, one writer, triage, review, long-input handling | [agents.md](docs/agents.md#agents-that-work-together-phase-8-in-progress) |
| Configuration | Every setting with its default, env overrides, retention, price table, exit codes | [configuration.md](docs/configuration.md) |
| Upgrading | From v1 through Phase 5 (Phase 6 and 7 notes sit with those features) | [upgrading.md](docs/upgrading.md) |

## Results so far

Measured with `das eval-answers` (an LLM judge, one run per setting, so differences of a few hundredths are noise):

| Task set | DAS now | One direct completion |
|---|---|---|
| 41 everyday tasks (mean score) | **0.976** (with `triage_fast`) | 0.914 without the date, 0.974 with it |
| 24 hard tasks: long inputs, fan-out, computation, synthesis | **0.945** | 0.900 |

DAS wins on date-aware answers, many independent parts, exact computation in the sandbox, and long inputs with synthesis. It costs 5x to 10x the tokens of one call and is slower at p50. The full tables, what each phase changed, and a measured run on a local Gemma model are in [agents.md](docs/agents.md#phase-8-evaluation-results); raw reports are under [docs/benchmarks/](docs/benchmarks/).

## Documentation

- [docs/api.md](docs/api.md): the HTTP API and the Python client
- [docs/tenancy.md](docs/tenancy.md): tenants, Scopes, priority, usage reports
- [docs/operations.md](docs/operations.md): observability, ops endpoints, Admin API, draining, Kubernetes, scaling, multiple hosts
- [docs/configuration.md](docs/configuration.md): configuration reference
- [docs/agents.md](docs/agents.md): Phases 6 to 8 and the evaluation results
- [docs/upgrading.md](docs/upgrading.md): upgrade notes
- [docs/development.md](docs/development.md): local setup, test suites, CI
- [deploy/helm/das/README.md](deploy/helm/das/README.md): the Helm chart
- [docs/security/code-execution.md](docs/security/code-execution.md): the code execution sandbox's threat model
- [docs/capacity/README.md](docs/capacity/README.md): the load test reference run

## Contributing

Python 3.12 with [uv](https://docs.astral.sh/uv/):

```bash
uv sync
uv run pytest -m "not integration"   # integration and e2e tests need Docker
```

The exact commands CI runs, the test suites and the CI jobs are in [docs/development.md](docs/development.md).
