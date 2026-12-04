# Answer-quality baseline: DAS versus one completion (Phase 8 P0.3)

**One run, 12 tasks, one model. This is a starting point to compare later changes against, not a verdict on DAS.**
The data is in [`single.json`](single.json) and [`das.json`](das.json), both written by `das eval-answers`
(see "Agents that work together" in [`docs/agents.md`](../../agents.md#agents-that-work-together-phase-8-in-progress)).

## Setup

| | |
|---|---|
| Date | 2026-12-03 (the date `{today}` checks expect) |
| DAS | commit `92849c4` on `phase8-p0-eval` |
| Model | `cx/gpt-6-luna` through an OpenAI-compatible endpoint on the host (`openai` provider, custom `base_url`). The same model answered in both modes, ran every Manager and Worker call, and was the judge. |
| Stack | `deploy/docker-compose.yml` + [`docker-compose.eval.yml`](docker-compose.eval.yml): 1 Gateway, 2 Managers, 2 Workers, Redis, RabbitMQ. LLM timeout 300 s, Job timeout 600 s. |
| Tasks | 12 of the 41 in `tests/eval/answers.jsonl`, every kind: `simple-capital-australia`, `simple-multiply`, `simple-fix-json`, `multi-raft-review`, `multi-sql-injection`, `multi-retry`, `multi-postmortem`, `analysis-amdahl`, `analysis-quorum`, `analysis-sql-nulls`, `time-today`, `time-memo-header` |

## Results

| | single, no date | das |
|---|---|---|
| **Mean score** | **0.875** | **0.857** |
| `simple` (3) | 1.00 | 1.00 |
| `multi` (4) | 0.969 | 0.916 |
| `analysis` (3) | 1.00 | 1.00 |
| `time` (2) | 0.310 | 0.310 |
| Judge failures / answer failures | 0 / 0 | 0 / 0 |
| Latency p50 / p95 | 5.4 s / 28.4 s | 16.2 s / 45.5 s |
| Tokens, all 12 tasks | 4,380 | 22,171 (5.1x) |
| Tokens per task, mean | 365 | 1,848 |
| LLM calls per task, mean | 1.0 | 3.5 |
| Judge tokens | 7,568 | 6,590 |

## What it shows

1. **DAS did not improve quality here, and cost about 5x the tokens and 3x the latency.** Every task that one
   completion got right, DAS also got right; the one `multi` task that differed went the wrong way.
2. **Simple tasks pay the full pipeline.** A capital-city question took 3 LLM calls (plan, one Job, summarize), about
   800 tokens instead of 40, and 10 s instead of 1.6 s. A triage step that answers trivial prompts directly (P2) would
   remove this overhead.
3. **The one loss is a handoff loss.** `multi-postmortem` scored 0.875 single and 0.66 in DAS: the plan had one Job and
   the summarize step dropped contributing factors and detection time that the single answer kept. This is what P1's
   "one writer" and Job briefs are meant to fix.
4. **Neither mode knows the date.** Both `time` tasks failed the same way in both modes: the model answered
   `2025-03-08` for "today", and the memo wrote `June 14, 2026` (single) or a `[Date]` placeholder (DAS). The P1
   quick win of giving agents the current date should move these from 0.31 toward 1.0.
5. The call counts match the plan shapes: simple and analysis tasks were planned as 1 Job (3 calls); three of the four
   `multi` tasks as 3 Jobs (5 calls).

## After P1: Job brief, truncation, one writer, Capability cards

Same 12 tasks, endpoint, model, judge and stack, `--mode das` only, on commit `94ee925` (P1 items 1.1 to 1.4). Data:
[`das-p1.json`](das-p1.json). Single mode does not use DAS code, so its P0 numbers stand.

| | DAS, P0 | DAS, P1 | single, no date |
|---|---|---|---|
| **Mean score** | 0.857 | **0.983** | 0.875 |
| `simple` (3) | 1.00 | 1.00 | 1.00 |
| `multi` (4) | 0.916 | 0.948 | 0.969 |
| `analysis` (3) | 1.00 | 1.00 | 1.00 |
| `time` (2) | 0.310 | **1.00** | 0.310 |
| Latency p50 / p95 | 16.2 s / 45.5 s | 10.1 s / 36.4 s | 5.4 s / 28.4 s |
| Tokens, all 12 tasks | 22,171 | 24,543 (+11%) | 4,380 |
| LLM calls per task, mean | 3.5 | 2.67 | 1.0 |

- **The date fixed the `time` tasks**: both now give 2026-12-03 and the following Saturday. Single mode was not given
  the date, so this gain is DAS's own, not a like-for-like model comparison.
- **The final Job replaced the Summarizer in all 12 Requests**: every plan marked its last Job `final`, so each
  Request made one call fewer (3 to 2 for one-Job plans, 5 to 4 for three-Job plans) and the median latency fell from
  16 s to 10 s.
- **`multi-postmortem` improved but is still the weakest task** (0.66 to 0.84): the root cause (an unvalidated config
  push) is still not named. `multi-raft-review` lost a quarter of one check (1.00 to 0.95).
- **Tokens rose 11%** although calls fell: every Job now carries the brief (goal and plan outline), and the planning
  prompt is longer (cards, final rule, date).
- No attempt was cut off at the Workers' `max_output_tokens: 1024` and none was retried, so the new truncation check
  did not change any result here.
- DAS now scores above one completion on this set (0.983 vs 0.875), entirely through the `time` kind; on `multi` it is
  still slightly below (0.948 vs 0.969), at about 5.6x the tokens.

## After P2: output room, `done_when`, triage, reviewer, typed handoffs

Same 12 tasks, endpoint, model, judge and stack, `--mode das`, on commit `cdcacd1` (P2 items 0 and 2.1 to 2.4), run
on 2026-12-04 UTC, once per review policy (`das eval-answers --review off|final|all`, sent with each Request). Data:
[`das-p2-off.json`](das-p2-off.json), [`das-p2-final.json`](das-p2-final.json), [`das-p2-all.json`](das-p2-all.json).

| | DAS, P0 | DAS, P1 | P2, review off | P2, review final | P2, review all | single, no date |
|---|---|---|---|---|---|---|
| **Mean score** | 0.857 | 0.983 | 0.916 | **0.977** | 0.965 | 0.875 |
| `simple` (3) | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 |
| `multi` (4) | 0.916 | 0.948 | 0.790 | 0.931 | 0.894 | 0.969 |
| `analysis` (3) | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 |
| `time` (2) | 0.310 | 1.00 | 0.917 | 1.00 | 1.00 | 0.310 |
| Latency p50 / p95 | 16.2 s / 45.5 s | 10.1 s / 36.4 s | 5.1 s / 39.5 s | 13.1 s / 70.8 s | 9.1 s / 59.7 s | 5.4 s / 28.4 s |
| Tokens, all 12 tasks | 22,171 | 24,543 | 25,883 | 39,468 | 35,871 | 4,380 |
| LLM calls per task, mean | 3.5 | 2.67 | 2.5 | 2.92 | 2.58 | 1.0 |
| Requests triaged to one Job | | | 9 | 8 | 9 | |
| Review verdicts (pass / rework) | | | | 12 / 2 | 18 / 1 | |

`llm_calls` comes from the Request view and does not count review calls; their tokens are in the token totals.

- **Triage took the planning out of simple Requests**: 8 or 9 of 12 Requests (all `simple`, `analysis` and `time`
  ones) ran as one Job, and the `simple` median fell to about 4 s with review off. A triaged Request still makes the
  planning call, so calls per task only fell from 2.67 to 2.5.
- **Review off lost on `multi`, through one task**: `multi-postmortem` was triaged to one Job and scored 0.25 (0.84 in
  P1). With review `final` the reviewer sent it back once and the rework scored 0.875; that is the case the reviewer
  is for.
- **Review `final` is the best setting here**, at 0.977 (P1 0.983), but it costs about 60% more tokens than P1 and
  nearly doubles p95 latency (the rework re-runs a whole Job). Review `all` reviewed 19 results, reworked one, and
  scored lower than `final`: more review did not buy more quality on this set.
- No attempt hit the new 4,096-token output limit, no stored result (136 across these runs and the 41-task run) passed
  `handoff_bytes` (6 KB), and no Worker wrote a summary, so output room and typed handoffs did not change any result
  here; they guard longer tasks than this set has.

### All 41 tasks: review `final` against one completion

One run each on 2026-12-04 UTC. Data: [`das-p2-41-final.json`](das-p2-41-final.json), [`single-41.json`](single-41.json).

| | DAS, P2, review final | single, no date |
|---|---|---|
| **Mean score** | **0.922** | 0.914 |
| `simple` (10) | 0.951 | 0.961 |
| `multi` (16) | 0.894 | **0.987** |
| `analysis` (10) | 0.986 | 0.986 |
| `time` (5) | **0.829** | 0.443 |
| Latency p50 / p95 | 19.2 s / 50.5 s | 5.6 s / 16.3 s |
| Tokens, all 41 tasks | 124,533 (8.6x) | 14,553 |
| LLM calls per task, mean | 2.85 | 1.0 |
| Judge failures / answer failures | 0 / 0 | 0 / 0 |

- **DAS is ahead only through the date**: it gives agents the current date and single mode does not, so `time` is
  0.83 against 0.44. Without that, DAS is level on `simple` and `analysis` and **behind on `multi` (0.89 vs 0.99)**.
- **`multi` is where DAS loses**: `multi-early-ack` (0.5), `multi-csv` (0.57) and `multi-raft-review` (0.72) dropped
  points that one completion kept: the split answers left out a part of the question (the header row, Kafka offsets,
  code for the fix). The reviewer passed them: it checks a Job against its own instruction, and the instruction had
  already lost that part of the question.
- **`time-leap-year` (0.14)**: a triaged Job answered 2025 although its brief carries the date, and the reviewer, which
  is not given the date, passed it.
- Triage ran 27 of the 41 Requests as one Job; the reviewer gave 41 passes and 5 reworks.
- The cost is 8.6x the tokens and 3.4x the median latency of one completion.

## After the P2 fixes: requirements checklist, reviewer context, direct answers, and a dated baseline

The fixes for the P2 losses (Phase 8 Req 13 to 15): the plan carries a requirements checklist that the final Job gets
in full with the whole request; the reviewer also sees the request, today's date and, for the final Job, the
checklist; the Planner may answer a one-step request itself (`{"mode": "direct"}`), with no Worker and no Summarizer.
Single mode now gets today's date in its system prompt (`--single-date`, on by default), the same fact DAS gives its
agents, so the comparison is fair. The runs before this one used no date in single mode and are labelled
"single, no date" above; their files are unchanged.

Same endpoint, model, judge and stack, on commit `3bfddb5`, run on 2026-12-04 UTC, review `final`. Data:
[`das-fix-12.json`](das-fix-12.json), [`das-fix-41.json`](das-fix-41.json),
[`single-date-41.json`](single-date-41.json).

12 tasks: mean **0.990** (P2 final 0.977, P1 0.983); `simple`, `analysis` and `time` 1.00, `multi` 0.969; p50 / p95
10.1 s / 73.7 s; 43,091 tokens; 2.17 calls per task.

All 41 tasks:

| | DAS, P2, review final | DAS, fixes, review final | single, no date | single, with date |
|---|---|---|---|---|
| **Mean score** | 0.922 | 0.945 | 0.914 | **0.974** |
| `simple` (10) | 0.951 | 0.927 | 0.961 | 0.946 |
| `multi` (16) | 0.894 | 0.955 | 0.987 | **0.988** |
| `analysis` (10) | 0.986 | 0.919 | 0.986 | 0.986 |
| `time` (5) | 0.829 | **1.00** | 0.443 | 0.967 |
| Latency p50 / p95 | 19.2 s / 50.5 s | 10.1 s / 52.6 s | 5.6 s / 16.3 s | 6.4 s / 16.8 s |
| Tokens, all 41 tasks | 124,533 | 137,423 (9.3x) | 14,553 | 14,739 |
| LLM calls per task, mean | 2.85 | 2.12 | 1.0 | 1.0 |
| Judge failures / answer failures | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |

Across both fix runs, the Planner answered 32 of 53 Requests directly and chose `single` for none; the reviewer gave 52
passes and 6 reworks.

- **The fixes helped DAS where it lost in P2**: `multi` 0.89 → 0.955 and `time` 0.83 → 1.00 (`time-leap-year` now
  passes), with a lower median latency (10.1 s against 19.2 s) because a direct answer makes one call.
- **With the date, one completion is still ahead: 0.974 against 0.945.** The date was most of DAS's earlier lead:
  single mode's `time` went from 0.44 to 0.97 once it was told the date.
- **The new losses are direct answers that are too short.** Of the 10 tasks where DAS scored below single with the
  date, 6 were answered directly by the Planner (one call): `simple-binary-search`, `simple-git-undo`,
  `analysis-compound` and `analysis-bits` gave the right value but left out the explanation or formula the task asked
  for; `analysis-availability` gave 0.86 minutes of downtime instead of 86; `multi-csv` assumed no header row. The
  answer is written as a JSON string inside a planning reply, under a planning system prompt, and the reviewer passed
  these, so the brevity got through. The other 4 were planned: `multi-postmortem` (0.75) left out the contributing
  factors, `multi-password-hash` (0.89) the constant-time comparison, and `multi-k8s-probes` (0.95) and
  `multi-dedupe-review` (0.97) lost part of a check.
- DAS still costs 9.3x the tokens and about 3x the p95 latency of one completion.

## Caveats

- P2's reviewer and its judge are the same model as the Workers; a reviewer from another model may judge differently.
- The P1 run is one run on the same 12 tasks; with this few tasks, treat the `multi` changes as noise until a larger
  run confirms them.
- 12 tasks, one run each. A one-task difference moves a kind's mean by up to 0.25; do not read small gaps as signal.
- The judge is the answering model, so it may favour its own style. Grades were not spot-checked by hand.
- `llm_calls` in DAS mode is a lower bound (planner retries and tool turns are not visible in the Request view).
- The model is hosted; the task set is answerable without the web; the stack ran on one laptop.
- The checks are mostly easy for a strong model: `simple` and `analysis` are already at 1.0 in both modes, so they
  only guard against regressions. Room to improve shows in `multi` and `time`.

## Reproduce

The key is read from the shell, never from a file. `deploy/config/manager.yaml` only supplies the LLM settings to
`eval-answers`; the RabbitMQ, Redis and gRPC values below are placeholders it needs to load, nothing connects to them.

```bash
export DAS__LLM__API_KEY=...   # the endpoint's key
E=docs/benchmarks/eval-baseline
docker compose --project-directory deploy -p das-eval --env-file $E/eval.env.example \
  -f deploy/docker-compose.yml -f $E/docker-compose.eval.yml up -d --build

export DAS__LLM__PROVIDER=openai DAS__LLM__MODEL=cx/gpt-6-luna DAS__LLM__BASE_URL=http://localhost:20128/v1 \
  DAS__LLM__TIMEOUT=300 DAS__RABBITMQ__URL=amqp://x:y@127.0.0.1:1/ DAS__RABBITMQ__MANAGEMENT_URL=http://127.0.0.1:1 \
  DAS__REDIS__URL=redis://127.0.0.1:1/0 DAS__GRPC__ADVERTISE_HOST=127.0.0.1
ONLY=(); for i in simple-capital-australia simple-multiply simple-fix-json multi-raft-review multi-sql-injection \
  multi-retry multi-postmortem analysis-amdahl analysis-quorum analysis-sql-nulls time-today time-memo-header; do
  ONLY+=(--only $i); done
uv run das eval-answers --config deploy/config/manager.yaml --dataset tests/eval/answers.jsonl --mode single "${ONLY[@]}" > single.json
DAS_EVAL_KEY=eval-demo-api-key-0123456789 uv run das eval-answers --config deploy/config/manager.yaml \
  --dataset tests/eval/answers.jsonl --mode das --gateway http://127.0.0.1:18081 --poll-interval 1 "${ONLY[@]}" > das.json
# P2: add --review off|final|all (das-p2-<policy>.json); the 41-task runs drop "${ONLY[@]}"
# Single mode gives today's date by default since the P2 fixes; --no-single-date reproduces the earlier runs

docker compose --project-directory deploy -p das-eval --env-file $E/eval.env.example \
  -f deploy/docker-compose.yml -f $E/docker-compose.eval.yml down -v
```
