# Answer-quality baseline: DAS versus one completion (Phase 8 P0.3)

**One run, 12 tasks, one model. This is a starting point to compare later changes against, not a verdict on DAS.**
The data is in [`single.json`](single.json) and [`das.json`](das.json), both written by `das eval-answers`
(see the README section "Agents that work together").

## Setup

| | |
|---|---|
| Date | 2026-12-03 (the date `{today}` checks expect) |
| DAS | commit `92849c4` on `phase8-p0-eval` |
| Model | `cx/gpt-6-luna` through an OpenAI-compatible endpoint on the host (`openai` provider, custom `base_url`). The same model answered in both modes, ran every Manager and Worker call, and was the judge. |
| Stack | `deploy/docker-compose.yml` + [`docker-compose.eval.yml`](docker-compose.eval.yml): 1 Gateway, 2 Managers, 2 Workers, Redis, RabbitMQ. LLM timeout 300 s, Job timeout 600 s. |
| Tasks | 12 of the 41 in `tests/eval/answers.jsonl`, every kind: `simple-capital-australia`, `simple-multiply`, `simple-fix-json`, `multi-raft-review`, `multi-sql-injection`, `multi-retry`, `multi-postmortem`, `analysis-amdahl`, `analysis-quorum`, `analysis-sql-nulls`, `time-today`, `time-memo-header` |

## Results

| | single | das |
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

| | DAS, P0 | DAS, P1 | single |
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

## Caveats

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

docker compose --project-directory deploy -p das-eval --env-file $E/eval.env.example \
  -f deploy/docker-compose.yml -f $E/docker-compose.eval.yml down -v
```
