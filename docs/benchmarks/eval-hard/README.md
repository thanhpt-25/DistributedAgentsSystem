# The hard set, and the 41 tasks after easy routing (Phase 8 Req 17, 18)

**One run per configuration, one model as answerer, agents and judge. Small gaps are noise; read the per-task
reasons below before the means.** The reports were written by `das eval-answers`: [`das-hard.json`](das-hard.json) and
[`single-hard.json`](single-hard.json) for the 24 hard tasks, [`das-r1-41.json`](das-r1-41.json) and
[`das-r1-fast-41.json`](das-r1-fast-41.json) for the 41 tasks of `tests/eval/answers.jsonl`.

## Setup

| | |
|---|---|
| Date | 2026-12-04 |
| DAS | commit `cac9fcd` on `phase8-p0-eval` (R1: a `direct` triage is one plain answer call on the Manager) |
| Model | `cx/gpt-6-luna` through an OpenAI-compatible endpoint on the host, for every call and as the judge |
| Stack | the eval baseline stack (`../eval-baseline/docker-compose.eval.yml`: 1 Gateway, 2 Managers, a research and a review Worker) plus [`docker-compose.hard.yml`](docker-compose.hard.yml): `limits.max_prompt_length` 400,000, the `calculator` tool on the research Worker, and RabbitMQ and Redis published on 127.0.0.1 for a **Code_Worker** run as a plain process on the host ([`code-worker.yaml`](code-worker.yaml): capability `code-execution`, the `docker` sandbox, image `python:3.12-slim`, no network, 20 s, 256 MB) |
| Review | `final` in every DAS run |
| Single | one completion with today's date (the default since the P2 fixes) |
| Hard set | `tests/eval/hard.jsonl`, 24 tasks made by `tests/eval/gen_hard.py` (seed 8) with their files in `tests/eval/fixtures/`: `long` (one 60 to 150 KB document, a few facts buried in it), `fanout` (10 to 20 independent items), `compute` (exact numbers from data), `synth` (several documents to reconcile). A `{file:...}` placeholder is inlined for both modes; the judge sees the placeholder, not the file. |

No prompt overflowed the model's context: every task in every run answered (0 answer failures, 0 judge failures).

## The hard set: DAS against one completion

| kind (6 tasks each) | score DAS | score single | tokens/task DAS | tokens/task single | calls DAS (lower bound) | latency p50 / p95 DAS | latency p50 / p95 single |
|---|---|---|---|---|---|---|---|
| `long` | 0.758 | **0.938** | 60,865 | 19,019 | 1.0 | 24.2 s / 34.2 s | 3.2 s / 9.1 s |
| `fanout` | **0.993** | 0.981 | 6,983 | 1,151 | 2.2 | 32.2 s / 64.4 s | 12.6 s / 24.4 s |
| `compute` | **0.943** | 0.760 | 14,086 | 2,241 | 2.2 | 38.2 s / 167.0 s | 13.0 s / 38.0 s |
| `synth` | 0.807 | **0.921** | 119,177 | 27,114 | 4.5 | 66.4 s / 94.6 s | 8.4 s / 20.8 s |
| **all 24** | 0.875 | **0.900** | 50,278 (4.1x) | 12,381 | 2.5 | 38.2 s / 94.6 s | 11.3 s / 24.4 s |

Routing, from the stored Requests: all six `long` tasks and two `fanout` tasks were triaged `direct` (one answer call
on the Manager); eleven had one Job on one Worker, eight of them on the Code_Worker; the five other `synth` tasks were
planned into three or four Jobs. The review asked for a rework in nine Requests: three `long`, two `fanout`, four
`synth`.

### Where DAS wins

- **`compute`, by running code.** `compute-csv` (aggregates over a CSV): single wrote a script but never ran it and
  gave no numbers (0.0); DAS sent it to the Code_Worker and got 0.92. `compute-latency`: single gave p50 as 170 ms,
  the sandbox computed 158 (1.0 against 0.82). The other four compute tasks tie.
- **`fanout`, slightly.** `fanout-invoices` 1.0 against 0.93 (the Code_Worker summed them); the rest tie.
- **`long-changelog`** 1.0 against 0.73: single misread a version number, the direct answer did not.

### Where DAS loses, and why

1. **The reviewer reads only the first 24,000 characters of the request** (`RESULT_LIMIT` in
   `das/manager/reviewer.py`, which also cuts the request it gets as context). On a 100 KB document the facts the
   answer cites are past the cut, so the reviewer cannot confirm them and asks for a rework, and the rework hedges.
   `long-logs`: two answer calls each read the whole 33k-token prompt, yet the final answer says the
   `max_connections` change, the closed batch and the failover "cannot be verified from the excerpt" (0.25; single
   1.0). `long-handbook` lost the amended cap and the stipend after a rework too (0.3; single 0.9). This accounts for
   most of the `long` gap. It is a defect of the review step, not of the routing: the direct answer saw the whole file.
2. **Non-final Jobs see a cut copy of the input.** A Job's goal is cut at 4,096 characters and its instructions at
   8,000, so in a planned Request only the final Job reads the documents. `synth-incident` (an incident log and three
   notes): the final answer missed the 02:58 `pool_size` change and said the root cause could not be established
   (0.19; single 0.88). `synth-ledger` lost the per-department totals in both modes (0.65 each), so it is not a DAS
   loss.
3. **Cost.** The planner reads the whole prompt before deciding, so even a `direct` `long` task pays the input twice
   (plan, then answer) plus a review: 4.1x the tokens of one completion over the set, and 3.4x the p50 latency.

### What would fix it (not done here)

- Give the reviewer the whole request when it fits the model's context, or tell it that the request was cut and
  that it may not reject a claim about the part it did not see.
- A `read_request` tool (or the inlined files attached to every Job), so a non-final Job reads the input it works
  on instead of a 4,096-character goal.
- `planner.triage_fast` skips the planner only for prompts under 300 characters; a rule for the other end (a very
  long prompt with one question goes `direct` without planning) would remove the double read.

## The 41 tasks after R1, and with `planner.triage_fast`

| | DAS before R1 (`../eval-baseline/das-fix-41.json`) | DAS, R1 | DAS, R1 + `triage_fast` | single with date (`../eval-baseline/single-date-41.json`) |
|---|---|---|---|---|
| **Mean score** | 0.945 | 0.953 | **0.976** | 0.974 |
| `simple` (10) | 0.927 | 0.951 | 0.966 | 0.946 |
| `multi` (16) | 0.955 | 0.929 | 0.974 | 0.988 |
| `analysis` (10) | 0.919 | 0.986 | 0.977 | 0.986 |
| `time` (5) | 1.00 | 0.967 | 1.00 | 0.967 |
| Tokens per task, mean | 3,352 | 3,500 | 1,908 | 359 |
| LLM calls per task (lower bound) | 2.12 | 2.24 | 1.56 | 1.0 |
| Latency p50 / p95 | 10.1 s / 52.6 s | 12.1 s / 54.6 s | 8.1 s / 57.7 s | 6.5 s / 16.8 s |

- **R1 fixed what it was for.** `analysis` rose from 0.919 to 0.986: those tasks are now one plain answer with an
  answer-focused prompt and the date, not a Worker's output passed through a Summarizer.
- **`triage_fast` matched one completion's score (0.976 against 0.974) at about 5x its tokens**, down from 10x.
  Short prompts skip the planner and get one answer call plus the review. Three short `multi` prompts the planner
  used to split went to one call and scored better (`multi-csv` 0.57 to 1.0, `multi-k8s-probes` 0.84 to 0.91,
  `multi-postmortem` 0.78 to 0.88). `multi` is still the one kind where DAS is behind one completion.
- The run-to-run spread on a single task is about ±0.2 (`multi-early-ack` 0.81 in one DAS run, 1.0 in the next with
  the same route), so a 0.02 difference in a mean is not signal.

## After the long-input fixes (C1-C3, Req 19)

Commit `2bddf64`: the reviewer reads the request whole up to `review.max_request_chars` (C1), every Job can page
through the request with `read_request` and gets it inlined up to `brief.full_goal_chars` (C2), and the planning call
for a prompt over 12,000 characters sees only its first and last 4,000 characters (`planner.triage_excerpt`, C3).
Reports: [`das-fix-hard.json`](das-fix-hard.json) (all 24, every default), [`das-fix-noexcerpt-12.json`](das-fix-noexcerpt-12.json)
(the 12 `long` and `synth` tasks with `triage_excerpt` off), [`das-fix-fast-41.json`](das-fix-fast-41.json) (the 41
tasks with `triage_fast` on).

| kind | DAS before | DAS after | DAS after, excerpt off | single |
|---|---|---|---|---|
| `long` score | 0.758 | **0.983** | **0.983** | 0.938 |
| `long` tokens/task, calls, p50 / p95 | 60,865, 1.0, 24 s / 34 s | 111,627, 3.5, 28 s / 52 s | 58,466, 1.0, 12 s / 12 s | 19,019, 1.0, 3 s / 9 s |
| `fanout` score | 0.993 | **1.00** | | 0.981 |
| `compute` score | **0.943** | 0.790 | | 0.760 |
| `synth` score | 0.807 | 0.765 | 0.892 | **0.921** |
| `synth` tokens/task, calls, p50 / p95 | 119,177, 4.5, 66 s / 95 s | 197,050, 4.0, 46 s / 105 s | 260,363, 4.5, 62 s / 288 s | 27,114, 1.0, 8 s / 21 s |
| **all 24** score | 0.875 | 0.885 | | **0.900** |
| all 24 tokens/task, calls, p50 / p95 | 50,278, 2.46, 38 s / 95 s | 82,256, 3.21, 38 s / 84 s | | 12,381, 1.0, 11 s / 24 s |

- **C1 and C2 fixed what they were for.** `long-logs` 0.25 to 1.0, `long-handbook` 0.30 to 0.90, `synth-incident`
  0.19 to 0.94: no answer hedges about an excerpt any more, and `long` is now above one completion.
- **New regressions.** `compute-csv` 0.92 to 0.0 and `synth-feedback` 1.0 to 0.0. Their Code_Worker Job is no
  longer the final one, so its goal is cut at 32,000 characters, and code in the sandbox cannot call `read_request`:
  the model declined to compute from a partial file. Open fix: hand the request text to `run_python` as a data file,
  or inline the whole goal when a Job is the only one.
- **C3 costs more than it saves.** With the excerpt, the planner no longer sees that a long document with one
  question can be answered directly, and plans one to five Jobs that each read the document: `long` used 1.9x the
  tokens and 2.3x the p50 of the same build with the excerpt off, for the same score (all six `long` tasks went
  `direct` with it off, in 10 to 12 s). `synth` moved within the noise in both directions (`synth-review` 1.0 to
  0.89, `synth-feedback` 0.0 to 1.0, the latter because it was not routed to the Code_Worker).
  **Recommendation: default `planner.triage_excerpt` to `false`**, or show the planner far more than 8,000
  characters. The default is left `true` here, as specified, pending that decision.
- **`triage_fast`: recommend on by default.** On the 41 tasks it scored 0.976 and 0.968 in two runs against 0.953
  off, with about 45% fewer tokens (1,908 and 1,776 per task against 3,500) and p50 down from 12.1 s to 8.1 s. It
  only touches prompts under 300 characters, so the hard set is unchanged by it. The C1-C3 build on the 41 tasks
  (0.968) differs from R1 + `triage_fast` (0.976) only on tasks that took the same route both times: noise.

To rerun the excerpt-off rows, start the Manager with `EVAL_TRIAGE_EXCERPT=false` (now the default) (same `COMPOSE` as below).

## After the request file and the new defaults (Req 19.6, 19.7)

Commit `350c36b`: `run_python` reads the request (or the Job's goal) as `/scratch/request.txt`, sent on stdin with the
code (nothing mounted, no network); `planner.triage_fast` on and `planner.triage_excerpt` off by default. The 18
`long`, `compute` and `synth` tasks were rerun with review `final`: [`das-c4-18.json`](das-c4-18.json). `fanout` was
not rerun; its row and the "all 24" row take `fanout` from `das-fix-hard.json`.

| kind | DAS before C1-C3 | DAS after C1-C3 | DAS now | single |
|---|---|---|---|---|
| `long` | 0.758 · 60,865 · 1.0 · 24 s / 34 s | 0.983 · 111,627 · 3.5 · 28 s / 52 s | **0.983** · 64,040 · 1.0 · 12 s / 22 s | 0.938 · 19,019 · 1.0 · 3 s / 9 s |
| `fanout` | 0.993 · 6,983 · 2.17 · 32 s / 64 s | **1.00** · 7,959 · 3.17 · 32 s / 84 s | (not rerun) | 0.981 · 1,151 · 1.0 · 13 s / 24 s |
| `compute` | **0.943** · 14,086 · 2.17 · 38 s / 167 s | 0.790 · 12,389 · 2.17 · 32 s / 56 s | 0.807 · 17,370 · 2.67 · 38 s / 60 s | 0.760 · 2,241 · 1.0 · 13 s / 38 s |
| `synth` | 0.807 · 119,177 · 4.5 · 66 s / 95 s | 0.765 · 197,050 · 4.0 · 46 s / 105 s | **0.990** · 232,245 · 4.17 · 46 s / 101 s | 0.921 · 27,114 · 1.0 · 8 s / 21 s |
| **all 24** | 0.875 · 50,278 | 0.885 · 82,256 | **0.945** · 80,404 | 0.900 · 12,381 |

Score · tokens per task · LLM calls (lower bound) · p50 / p95.

- **The two C1-C3 regressions are fixed.** `compute-csv` 0.0 to 0.92 and `synth-feedback` 0.0 to 1.0: the
  Code_Worker's code read the data from the file.
- **`long` keeps its score at the cost of one call.** With the excerpt off all six went `direct` again: 64,040
  tokens and 12 s p50, against 111,627 and 28 s with it on.
- **`synth` is now above one completion** (0.990 against 0.921), mostly `synth-ledger` (0.65 in every earlier run,
  1.0 now). It is still 8.6x the tokens.
- **One new failure, not caused by these changes.** `compute-loan` (0.82 before) was triaged as one Job on the
  research Worker's `calculator`, and all three attempts ended `tool_rounds_exceeded` (an amortization needs more
  calculator calls than the round limit). The earlier runs sent it to the Code_Worker. A routing variation between
  runs; the fix would be to let the triage prefer `code-execution` over `tool-calculator` for multi-step arithmetic,
  or raise the round limit.
- No judge failures; one answer failure (`compute-loan`).

## Worker escalation (Req 20), not yet rerun

The replan prompt now says what `tool_rounds_exceeded` means and sends that work to a `code-execution` Job when one is
advertised (`escalation_rule` in `das/manager/planner.py`). Replanning stays off by default; the stack turns it on
with `EVAL_MAX_REPLANS=1`. The `compute` rerun that should show `compute-loan` recover is still to be made:

```bash
EVAL_MAX_REPLANS=1 "${COMPOSE[@]}" up -d manager   # COMPOSE and run() as in Reproduce below
grep '"kind": "compute"' tests/eval/hard.jsonl > /tmp/compute.jsonl
run --dataset /tmp/compute.jsonl --mode das --gateway http://127.0.0.1:18081 --poll-interval 2 --timeout 1800 \
  --review final > $H/das-escalation-compute.json
```

## Caveats

- One run per configuration; the judge is the answering model and was not spot-checked by hand.
- `llm_calls` in DAS mode is a lower bound: it counts planning, dispatched Job attempts and the Summarizer, not the
  Manager's answer calls or the review calls. Tokens are the Request's total and include them.
- The Code_Worker ran on a developer laptop, not a dedicated host: locked-down containers (no network, read-only,
  `nobody`) in Docker Desktop's VM, only on these synthetic prompts. `docs/security/code-execution.md` still applies
  to any real deployment.
- The hard set's ground truth is computed by the generator, so `must_include` checks are exact; a task such as
  `synth-ledger` that both modes miss the same way may ask for more than its prompt makes clear.

## Reproduce

The key is read from the shell, never from a file. The `eval-answers` settings are those of
`../eval-baseline/README.md` (provider, model, base URL, timeout, and the placeholder RabbitMQ/Redis/gRPC values).

```bash
export DAS__LLM__API_KEY=...   # the endpoint's key
E=docs/benchmarks/eval-baseline H=docs/benchmarks/eval-hard
COMPOSE=(docker compose --project-directory deploy -p das-eval --env-file $E/eval.env.example
  -f deploy/docker-compose.yml -f $E/docker-compose.eval.yml -f $H/docker-compose.hard.yml)
EVAL_TRIAGE_FAST=false "${COMPOSE[@]}" up -d --build

# The Code_Worker, a plain host process that runs the sandbox through the host's docker CLI
DAS__RABBITMQ__URL=amqp://das:eval-demo-rabbit-pw@127.0.0.1:25672/ DAS__REDIS__URL=redis://127.0.0.1:26379/0 \
  DAS__GRPC__ADVERTISE_HOST=host.docker.internal uv run das run --config $H/code-worker.yaml &

export DAS__LLM__PROVIDER=openai DAS__LLM__MODEL=cx/gpt-6-luna DAS__LLM__BASE_URL=http://localhost:20128/v1 \
  DAS__LLM__TIMEOUT=300 DAS__RABBITMQ__URL=amqp://x:y@127.0.0.1:1/ DAS__RABBITMQ__MANAGEMENT_URL=http://127.0.0.1:1 \
  DAS__REDIS__URL=redis://127.0.0.1:1/0 DAS__GRPC__ADVERTISE_HOST=127.0.0.1
run() { DAS_EVAL_KEY=eval-demo-api-key-0123456789 uv run das eval-answers --config deploy/config/manager.yaml "$@"; }
run --dataset tests/eval/hard.jsonl --mode das --gateway http://127.0.0.1:18081 --poll-interval 2 --timeout 1800 \
  --review final > $H/das-hard.json
run --dataset tests/eval/hard.jsonl --mode single > $H/single-hard.json
run --dataset tests/eval/answers.jsonl --mode das --gateway http://127.0.0.1:18081 --poll-interval 1 \
  --review final > $H/das-r1-41.json
EVAL_TRIAGE_FAST=true "${COMPOSE[@]}" up -d manager
run --dataset tests/eval/answers.jsonl --mode das --gateway http://127.0.0.1:18081 --poll-interval 1 \
  --review final > $H/das-r1-fast-41.json

kill %1; "${COMPOSE[@]}" down -v
```
