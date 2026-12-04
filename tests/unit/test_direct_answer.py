"""Easy routing (Phase 8 Req 17): the Planner's ``{"mode": "direct"}`` carries no answer. The Manager answers the one
final Job with one plain completion (operation ``answer``) over the Request prompt and today's date; no Worker and no
Summarizer run. Under review a rework repeats that call with the feedback. ``triage_fast`` skips the planning call."""

from __future__ import annotations

import asyncio
import dataclasses
import json

from hypothesis import given
from hypothesis import strategies as st

from das.llm.base import ModelParams
from das.llm.retry import LLMProvider
from das.manager.answerer import Answerer, build_answer_messages
from das.manager.driver import DriverDeps, DriverOutcome
from das.manager.machine import (
    MANAGER_WORKER,
    TIMER_ANSWER,
    TIMER_RETRY,
    AnswerReady,
    MachineConfig,
    PlanCommitted,
    ReviewVerdict,
    RunAnswer,
    RunReview,
    RunSummarizer,
    TimerFired,
    resume,
)
from das.manager.planner import TRIAGE_FAST_CHARS, TRIAGE_RULE, PlanAccepted, Planner, PlannerConfig
from das.manager.reviewer import Reviewer
from das.models import JobState
from das.models.results import TokenUsage
from das.models.usage import UsageRecord
from das.plan.replan import ReplanContext
from das.plan.triage import DIRECT_INSTRUCTION, SINGLE_JOB_ID, direct_plan, single_plan
from das.plan.validate import CheckFailure, validate_plan_text
from das.state import StateStore
from tests.fakes.llm_adapter import FakeAdapter, completion
from tests.unit.test_manager_driver import TIMEOUT, make_env
from tests.unit.test_manager_machine import CFG, WORKERS, ctx, dispatches, of, run, snap

PARAMS = ModelParams(model="m-1", temperature=0.0, max_output_tokens=256)
CAPS = frozenset({"research", "summarize"})
DIRECT = json.dumps({"mode": "direct"})
USAGE = UsageRecord(operation="answer", provider="p", model="m", usage=TokenUsage(input_tokens=3, output_tokens=2,
                                                                                  total_tokens=5))


def committed(config: MachineConfig = CFG):
    return run(snap(direct_plan(CAPS)), PlanCommitted(), ctx(config=config))


# --------------------------------------------------------------------------- triage


def test_a_direct_reply_is_a_one_job_direct_plan() -> None:
    plan = single_plan(DIRECT, "What is 6 x 7?", CAPS)
    assert plan == direct_plan(CAPS)
    (job,) = plan.jobs
    assert (job.job_id, job.instruction, job.capabilities, job.final, job.direct) == (
        SINGLE_JOB_ID, DIRECT_INSTRUCTION, ["research"], True, True,
    )
    assert single_plan(DIRECT, "x" * 50_000, CAPS) == plan  # no length limit: the Answerer reads the prompt


def test_a_direct_reply_with_anything_else_fails_the_triage_check() -> None:
    for obj in ({"mode": "direct", "answer": "42"}, {"mode": "direct", "capability": "research"}):
        issues = single_plan(json.dumps(obj), "p", CAPS)
        assert isinstance(issues, tuple) and {i.check for i in issues} == {CheckFailure.TRIAGE}, obj


def test_a_planner_cannot_mark_a_job_direct() -> None:
    text = json.dumps({"jobs": [{"job_id": "a", "instruction": "x", "capabilities": ["research"], "direct": True}]})
    assert validate_plan_text(text, CAPS, 5).plan is None


def test_direct_is_omitted_from_a_plain_plan_and_round_trips_on_a_direct_one() -> None:
    plain = single_plan(json.dumps({"mode": "single", "capability": "research"}), "p", CAPS)
    assert "direct" not in plain.model_dump_json()  # type: ignore[union-attr]
    plan = direct_plan(CAPS)
    assert type(plan).model_validate_json(plan.model_dump_json()) == plan


async def test_the_planner_returns_the_direct_plan_and_offers_direct_in_the_prompt() -> None:
    adapter = FakeAdapter([completion(DIRECT, 1, 1)])
    outcome = await Planner(LLMProvider(adapter, PARAMS, retry_count=0)).plan("What is 6 x 7?", CAPS, PlannerConfig())
    assert isinstance(outcome, PlanAccepted) and outcome.plan == direct_plan(CAPS)
    assert '{"mode": "direct"}' in TRIAGE_RULE and '"answer"' not in TRIAGE_RULE
    assert '{"mode": "direct"}' in adapter.calls[0].messages[0].content


async def test_replanning_never_accepts_a_direct_reply() -> None:
    adapter = FakeAdapter([completion(DIRECT, 1, 1)])
    planner = Planner(LLMProvider(adapter, PARAMS, retry_count=0))
    outcome = await planner.replan("p", CAPS, ReplanContext(succeeded=(), failed=()), PlannerConfig(planning_retries=0))
    assert not isinstance(outcome, PlanAccepted)


async def test_triage_fast_skips_the_planning_call_for_a_short_prompt_only() -> None:
    adapter = FakeAdapter([completion(DIRECT, 1, 1)])
    planner = Planner(LLMProvider(adapter, PARAMS, retry_count=0))
    fast = PlannerConfig(triage_fast=True)
    outcome = await planner.plan("q" * (TRIAGE_FAST_CHARS - 1), CAPS, fast)
    assert isinstance(outcome, PlanAccepted) and outcome.plan == direct_plan(CAPS) and outcome.usages == ()
    assert adapter.calls == []
    await planner.plan("q" * TRIAGE_FAST_CHARS, CAPS, fast)  # long enough: planned as usual
    assert len(adapter.calls) == 1
    off = FakeAdapter([completion(DIRECT, 1, 1)])
    no_triage = PlannerConfig(triage=False, triage_fast=True, planning_retries=0)
    await Planner(LLMProvider(off, PARAMS, retry_count=0)).plan("q", CAPS, no_triage)
    assert len(off.calls) == 1  # triage off: triage_fast does nothing


# --------------------------------------------------------------------------- the reducer


def test_a_direct_job_gets_an_answer_call_not_a_dispatch() -> None:
    s, d = committed()
    assert dispatches(d) == [] and of(d, RunAnswer) == [RunAnswer(SINGLE_JOB_ID, 1)]
    assert s.jobs[SINGLE_JOB_ID].state is JobState.READY
    assert any(t.kind == TIMER_ANSWER for t in s.timers)


def test_the_answer_is_the_jobs_result_with_its_answer_usage() -> None:
    s, _ = committed()
    s, d = run(s, AnswerReady(SINGLE_JOB_ID, 1, "42", USAGE), ctx())
    record = s.jobs[SINGLE_JOB_ID]
    assert (record.state, record.worker_id) == (JobState.SUCCEEDED, MANAGER_WORKER)
    assert s.results[(SINGLE_JOB_ID, 1)].content == "42"
    assert [(u.operation, u.job_id, u.attempt) for u in d.updates.usage] == [("answer", SINGLE_JOB_ID, 1)]
    assert not any(t.kind == TIMER_ANSWER for t in s.timers)
    assert of(d, RunSummarizer)[0].final_job == SINGLE_JOB_ID and dispatches(d) == []


def test_a_duplicate_or_stale_answer_changes_nothing() -> None:
    s, _ = committed()
    s, _ = run(s, AnswerReady(SINGLE_JOB_ID, 1, "42", USAGE), ctx())
    _, again = run(s, AnswerReady(SINGLE_JOB_ID, 1, "43", USAGE), ctx())
    assert again.updates.results == () and again.updates.usage == () and again.updates.jobs == {}
    fresh, _ = committed()
    _, stale = run(fresh, AnswerReady(SINGLE_JOB_ID, 2, "42", USAGE), ctx())
    assert stale.updates.results == ()


def test_a_failed_answer_call_is_retried_as_a_new_attempt() -> None:
    s, _ = committed()
    s, d = run(s, AnswerReady(SINGLE_JOB_ID, 1, None, None, "answer call failed: boom"), ctx())
    assert s.results[(SINGLE_JOB_ID, 1)].status == "Failed" and d.updates.usage == ()
    retry = next(t for t in s.timers if t.kind == TIMER_RETRY)
    s, d = run(s, TimerFired(TIMER_RETRY, SINGLE_JOB_ID, 1), ctx(now=retry.due))
    assert of(d, RunAnswer) == [RunAnswer(SINGLE_JOB_ID, 2)] and dispatches(d) == []


def test_under_review_a_rework_repeats_the_call_with_the_feedback() -> None:
    final = dataclasses.replace(CFG, review="final")
    s, _ = committed(final)
    s, d = run(s, AnswerReady(SINGLE_JOB_ID, 1, "41", USAGE), ctx(config=final))
    assert s.jobs[SINGLE_JOB_ID].state is JobState.READY and of(d, RunSummarizer) == []
    (review,) = of(d, RunReview)
    assert (review.attempt, review.content) == (1, "41")
    s, d = run(s, ReviewVerdict(SINGLE_JOB_ID, 1, "rework", "6 x 7 is 42"), ctx(config=final))
    assert of(d, RunAnswer) == [RunAnswer(SINGLE_JOB_ID, 2, "6 x 7 is 42", "41")] and dispatches(d) == []


def test_a_new_owner_and_a_due_timer_ask_again() -> None:
    s, _ = committed()
    effects = resume(s, WORKERS)
    assert [e for e in effects if isinstance(e, RunAnswer)] == [RunAnswer(SINGLE_JOB_ID, 1)]
    assert dispatches(type("D", (), {"effects": effects})()) == []  # type: ignore[arg-type]
    marker = next(t for t in s.timers if t.kind == TIMER_ANSWER)
    s2, d = run(s, TimerFired(TIMER_ANSWER, SINGLE_JOB_ID, 1), ctx(now=marker.due))
    assert of(d, RunAnswer) == [RunAnswer(SINGLE_JOB_ID, 1)]
    assert any(t.kind == TIMER_ANSWER for t in s2.timers)


@given(st.text(min_size=1).filter(str.strip), st.sampled_from(["off", "final", "all"]))
def test_any_answer_under_any_policy_is_stored_once_and_never_dispatched(answer: str, policy: str) -> None:
    config = dataclasses.replace(CFG, review=policy)  # type: ignore[arg-type]
    s, _ = committed(config)
    s, d = run(s, AnswerReady(SINGLE_JOB_ID, 1, answer, USAGE), ctx(config=config))
    assert [r.content for r in d.updates.results] == [answer] and dispatches(d) == [] and len(d.updates.usage) == 1
    assert len(of(d, RunReview)) == (policy != "off")
    _, again = run(s, AnswerReady(SINGLE_JOB_ID, 1, answer, USAGE), ctx(config=config))
    assert again.updates.results == () and again.updates.jobs == {} and again.updates.usage == ()


# --------------------------------------------------------------------------- the answerer


def test_a_rework_conversation_carries_the_previous_answer_and_the_feedback() -> None:
    messages = build_answer_messages("q", "fix it", "41")
    assert [(m.role, m.content) for m in messages][:2] == [("user", "q"), ("assistant", "41")]
    assert "fix it" in messages[2].content and build_answer_messages("q") == [messages[0]]


async def test_the_answerer_makes_one_answer_call_with_the_date() -> None:
    adapter = FakeAdapter([completion("42", 3, 2)])
    outcome = await Answerer(LLMProvider(adapter, PARAMS, retry_count=0)).answer("What is 6 x 7?", "2026-12-04")
    assert outcome.content == "42" and outcome.usage is not None and outcome.usage.operation == "answer"
    (call,) = adapter.calls
    assert "2026-12-04" in call.system and call.messages[0].content == "What is 6 x 7?"


# --------------------------------------------------------------------------- the driver


def _with(answer_llm: FakeAdapter, review_llm: FakeAdapter | None = None):
    def tweak(deps: DriverDeps) -> DriverDeps:
        reviewer = Reviewer(LLMProvider(review_llm, PARAMS, retry_count=0)) if review_llm else deps.reviewer
        return dataclasses.replace(deps, answerer=Answerer(LLMProvider(answer_llm, PARAMS, retry_count=0)),
                                   reviewer=reviewer)
    return tweak


async def test_the_driver_answers_without_a_worker_or_a_summarizer(state_store: StateStore, fake_redis) -> None:
    answer_llm = FakeAdapter(["42"])
    env = await make_env(state_store, fake_redis, plan_outcomes=(DIRECT,), tweak=_with(answer_llm))
    rid, task = await env.submit_and_claim("What is 6 x 7?")
    assert await asyncio.wait_for(task, TIMEOUT) is DriverOutcome.COMPLETED
    stored = await state_store.load_snapshot(rid, include_usage=True)
    assert stored is not None and stored.final_result is not None and stored.final_result.summary == "42"
    assert env.worker.dispatches == [] and env.summary_llm.calls == []
    assert [u.operation for u in stored.usage or ()] == ["plan", "answer"]
    assert answer_llm.calls[0].messages[0].content == "What is 6 x 7?"


async def test_review_final_reviews_the_answer_and_a_rework_asks_again(state_store: StateStore, fake_redis) -> None:
    answer_llm = FakeAdapter(["41", "42"])
    review_llm = FakeAdapter(['{"verdict": "rework", "feedback": "6 x 7 is 42"}',
                              '{"verdict": "pass", "feedback": ""}'])
    env = await make_env(state_store, fake_redis, plan_outcomes=(DIRECT,), machine_config=MachineConfig(review="final"),
                         tweak=_with(answer_llm, review_llm))
    rid, task = await env.submit_and_claim("What is 6 x 7?")
    assert await asyncio.wait_for(task, TIMEOUT) is DriverOutcome.COMPLETED
    stored = await state_store.load_snapshot(rid, include_usage=True)
    assert stored is not None and stored.final_result is not None and stored.final_result.summary == "42"
    assert len(review_llm.calls) == 2 and env.worker.dispatches == []
    assert sorted(u.operation for u in stored.usage or ()) == ["answer", "answer", "plan", "review", "review"]
    assert "6 x 7 is 42" in answer_llm.calls[1].messages[-1].content
