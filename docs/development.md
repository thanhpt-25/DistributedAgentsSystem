# Development and CI

Setting up, running the test suites, and what CI runs. Back to the [README](../README.md).

## Development

Requirements:

- Python 3.12 and [uv](https://docs.astral.sh/uv/) 0.13.6, the same version CI uses. Regenerate `uv.lock` with this version when you add a dependency, otherwise `uv sync --locked` fails on CI.
- Python 3.10 to 3.13 for the client package's own tests (uv installs the interpreter on demand).
- Docker, running, for the integration suite, the e2e suite, and the repeat-run check.
- Docker Compose 2.30 or later for the e2e suite.

The lint, type, and import checks and the fast test suite do not need Docker.

The commands below are the exact commands CI runs, in the same order. Run them from the repository root.

Install dependencies from the lock file (fails if `uv.lock` is missing or out of date with `pyproject.toml`, and never rewrites it):

```bash
uv sync --locked
```

Lint (ruff):

```bash
uv run ruff check
```

Type check (mypy, package `das/`):

```bash
uv run mypy
```

Import contracts (Manager and Worker must not import broker, RPC, or Redis clients):

```bash
uv run lint-imports
```

Fast suite (unit, property, and contract tests, no Docker). The contract tests run the Python client package against the real Gateway app in-process:

```bash
uv run pytest tests/unit tests/property tests/contract
```

Client package suite (`clients/python`, Python 3.10 to 3.13, no Docker). The client is not a uv workspace member: the server's lock is Python 3.12 only, and a member would pin the client to it. So its own tests run in an isolated environment, on the interpreter named by `UV_PYTHON` (CI sets it from its Python matrix; locally, run `UV_PYTHON=3.10 uv run ...`, or add `--python 3.10`):

```bash
uv run --isolated --no-project --with-editable clients/python --with pytest==9.1.1 --with pytest-asyncio==1.4.0 --with respx==0.23.1 pytest clients/python/tests -c clients/python/pyproject.toml --rootdir clients/python
```

Integration suite (RabbitMQ and gRPC through testcontainers, needs Docker):

```bash
uv run pytest tests/integration --ignore=tests/integration/e2e --ignore=tests/integration/k8s
```

Kubernetes suite (the Helm chart on a throwaway kind cluster; opt-in with `DAS_K8S_E2E=1`, needs Docker, `kind`, `kubectl`, `helm` and the three images built as `das-<role>:local`, about 4 min once they exist):

```bash
uv run pytest tests/integration/k8s
```

E2E suite (full Compose stacks with a fake LLM, needs Docker and Compose 2.30+, about 4 min once the images are built; the first run also builds the three `das-*` images, about 2.5 min):

```bash
uv run pytest tests/integration/e2e
```

The suite brings up three Compose projects, one after the other, each torn down with `down -v` before the next: `das-e2e` (the platform), `das-e2e-obs` (the observability stack) and `das-e2e-client` (the client API: two Gateways, two Managers, two Workers and a webhook sink, about 70 s). The ports they publish are chosen free for each run, so nothing in them is fixed. The client API stack checks the shared Rate_Limit bucket, event latency, webhook retries with signatures, a budget stop, `das-client` against the real stack, and a stream that survives killing the Manager that owns the Request. `DAS_E2E_CLIENT_OVERRIDE_EXTRA` names one more Compose file to layer on top of that stack, for trying a deliberately broken variant.

Repeat-run check (runs `test_reconnect_restores_subscriptions` 20 times in one pytest session against one RabbitMQ container, needs Docker; exits non-zero if any of the 20 runs fails):

```bash
uv run pytest "tests/integration/test_rabbitmq_broker.py::test_reconnect_restores_subscriptions" --count 20 -v
```

Load comparison (what the manual `Load_Job` runs; needs Docker and about five minutes a run). First the reference load run in a worktree of the commit to compare with, with its report moved beside this checkout:

```bash
uv run python -m tests.integration.e2e.reference_run --out before.json
```

Then the same run on the commit under test, and the comparison of the two reports:

```bash
uv run python -m tests.integration.e2e.reference_run --out after.json
```

```bash
uv run das loadtest-compare before.json after.json
```

Integration and e2e tests skip when Docker is unavailable. On a machine with Docker, a plain `pytest` runs them too. Set `DAS_REQUIRE_DOCKER=1` to turn those Docker-related skips into failures, so a missing Docker cannot pass silently; CI sets it for the integration and e2e jobs. Without the variable, tests skip as before.

To reproduce a fast-suite failure from CI with the same Hypothesis seed, see [Reproducing a Hypothesis failure](#reproducing-a-hypothesis-failure).

Run an agent locally:

```bash
uv run das run --config path/to/config.yaml
```

### Generated gRPC code

`das/transport/proto/` holds code generated from `das.proto` (`das_pb2.py`, `das_pb2.pyi`, `das_pb2_grpc.py`). It is excluded from both ruff and mypy; do not edit it by hand. After changing `das.proto`, regenerate it with `grpcio-tools`:

```bash
uv run python -m grpc_tools.protoc -I das/transport/proto --python_out=das/transport/proto --pyi_out=das/transport/proto --grpc_python_out=das/transport/proto das/transport/proto/das.proto
```

Then fix the import in `das/transport/proto/das_pb2_grpc.py`: `protoc` writes `import das_pb2 as das__pb2`, which must become the relative import `from . import das_pb2 as das__pb2`.

Project layout:

```
das/
  gateway/    HTTP API            manager/   planner, state machine, driver
  worker/     Job executor        llm/       provider adapters and retry
  transport/  rabbitmq, grpc      state/     Redis store and Lua scripts
  registry/   agent registry      config/    schema, loader, secrets
  codec/      message envelope    plan/      Job_Plan parsing and validation
  health/     Ops_Port server     cli.py     das entry point (run, drain, undrain)
  ops/        cost, usage, replay, retention, cursor, keys (pure core)
  observability/  metrics and tracing
deploy/       Dockerfiles, Compose stack, RabbitMQ definitions, sample configs, Prometheus and Grafana config
tests/        unit, property (Hypothesis), integration, e2e
```

Transport adapters are discovered through the `das.transports` entry-point group, so a new transport can ship as a separate package without changing Manager or Worker code.

## Continuous integration

The workflow `.github/workflows/ci.yml` (named **CI**) has seven jobs. Every job except `console` installs uv 0.13.6 and runs the commands listed below, which are the same commands as in [Development](#development). `fast`, `integration`, `e2e`, `k8s` and `loadtest` use Python 3.12 and run `uv sync --locked` first. `client` sets up each supported Python itself and does not sync, because it tests the client package in an isolated environment. `console` builds the admin console (`console/`) with Node 22 and uses no Python. Each job reports its own status check on the commit and pull request; `client` reports one per Python (`Client_Job (Python 3.10)` and so on).

| Job | Commands | Runs on | Timeout |
|---|---|---|---|
| `fast` (Fast_Job) | `uv run ruff check`, `uv run mypy`, `uv run lint-imports`, `uv run pytest tests/unit tests/property tests/contract` (which includes the Helm chart's rendered-output tests), then `helm lint`, `helm template` and `kubeconform -strict` on the chart for `deploy/helm/das/ci/values-min.yaml` and for `deploy/helm/das/ci/values-all.yaml` (every optional feature on) | every push to any branch (not tags); pull requests when opened, synchronized, or reopened; manual run | 15 min |
| `client` (Client_Job) | the client package suite from [Development](#development), once for each of Python 3.10, 3.11, 3.12, and 3.13 | same as `fast`; does not wait for it | 10 min per Python |
| `console` (Console_Job) | in `console/`: `npm ci`, `npm run typecheck`, `npm run test:coverage` (Vitest with a coverage floor), `npm run build`, then the Playwright browser tests (`npm run e2e:install`, `npm run e2e`) against the build and a mock Gateway | same as `fast`; does not wait for it | 15 min |
| `integration` (Integration_Job) | `uv run pytest tests/integration --ignore=tests/integration/e2e --ignore=tests/integration/k8s`, then the repeat-run check (`... --count 20 -v`) | push to `main`; manual run | 30 min |
| `e2e` (E2E_Job) | checks Docker Compose is 2.30 or later, then `uv run pytest tests/integration/e2e` | push to `main`; manual run | 30 min |
| `k8s` (Kind_Job) | installs helm, kind and kubectl, builds the three images, then `uv run pytest tests/integration/k8s` with `DAS_K8S_E2E=1` | push to `main`; manual run | 30 min |
| `loadtest` (Load_Job) | the reference load run (`uv run python -m tests.integration.e2e.reference_run`, profile `ramp`) on the commit given as `loadtest_base`, then on the commit under test, then `uv run das loadtest-compare` of the two, printed in the log; the two reports are uploaded as `loadtest-<run id>-<attempt>`, and no threshold fails the job | manual run with `loadtest_base` set to a full commit SHA | 60 min |

`integration`, `e2e` and `k8s` start only after `fast` in the same workflow run finishes with status success. If `fast` fails or is cancelled, they do not run. On pull requests and on pushes to other branches they are reported as skipped. All three set `DAS_REQUIRE_DOCKER=1`, so a Docker-related skip fails the job. In `fast`, every check runs even if one of them fails, so one run shows every failure. When `e2e` fails, the container logs are uploaded as the `e2e-logs-<run id>-<attempt>` artifact; when `k8s` fails, every pod's logs are uploaded as `k8s-logs-<run id>-<attempt>`.

The Helm, kubeconform, kind and kubectl versions are pinned in the workflow's `env`, each with the SHA-256 of its download, and a downloaded binary is verified before it is installed. To upgrade one, change its version and its checksum together, taking the checksum from the publisher's own checksum file. `KUBERNETES_SCHEMA_VERSION` is the Kubernetes version `kubeconform` validates the rendered chart against.

A new commit on the same branch, for the same event type, cancels the previous run that is still in progress.

### Running CI manually

To run every job on any branch:

1. Open the repository on GitHub and go to the **Actions** tab.
2. Select the **CI** workflow in the list on the left.
3. Click **Run workflow**.
4. In **Use workflow from**, choose the branch to run.
5. To compare load with an earlier commit, fill in **loadtest_base** with its full SHA (leave it empty otherwise).
6. Click the green **Run workflow** button.

### Reproducing a Hypothesis failure

Each `fast` run picks a random Hypothesis seed. To rerun a failed run locally with the same seed:

1. Open the failed run, then the `fast` job, then the step `uv run pytest tests/unit tests/property tests/contract`.
2. Find the line `Hypothesis seed: <n>` near the top of the step log. The next line prints the full local command.
3. Run the fast suite with that seed, replacing `<n>` with the number: `uv run pytest tests/unit tests/property tests/contract --hypothesis-seed=<n>`.

CI uses the `default` Hypothesis profile. Do not set `HYPOTHESIS_PROFILE=ci` when reproducing: that profile is derandomized and ignores `--hypothesis-seed`.
