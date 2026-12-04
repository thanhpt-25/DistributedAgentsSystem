"""Direct answers (Phase 8 Req 14): the Planner may answer a one-step request itself with ``{"mode": "direct"}``; the
answer becomes the Succeeded result of the one final Job with no Worker and no Summarizer, and is reviewed like any
result."""

from __future__ import annotations

import asyncio
import dataclasses
import json

from hypothesis import given
from hypothesis import strategies as st

from das.llm.base import ModelParams
from das.llm.retry import LLMProvider
from das.manager.driver import DriverDeps, DriverOutcome
from das.manager.machine import (
    PLANNER_WORKER,
    TIMER_REVIEW,
    MachineConfig,
    PlanCommitted,
    ReviewVerdict,
    RunReview,
    RunSummarizer,
    Tick,
)
from das.manager.planner import TRIAGE_RULE, PlanAccepted, Planner, PlannerConfig
from das.manager.reviewer import Reviewer
from das.models import JobState
from das.plan.replan import ReplanContext
from das.plan.triage import SINGLE_JOB_ID, Triaged, single_plan
from das.plan.validate import CheckFailure
from das.state import StateStore
from tests.fakes.llm_adapter import FakeAdapter, completion
from tests.unit.test_manager_driver import TIMEOUT, make_env
from tests.unit.test_manager_machine import CFG, ctx, dispatches, make_plan, of, run, snap

PARAMS = ModelParams(model="m-1", temperature=0.0, max_output_tokens=256)
CAPS = frozenset({"research", "summarize"})
DIRECT = json.dumps({"mode": "direct", "answer": "42"})


def triaged(prompt: str = "What is 6 x 7?") -> Triaged:
    out = single_plan(DIRECT, prompt, CAPS)
    assert isinstance(out, Triaged)
    return out


# --------------------------------------------------------------------------- the pure core


def test_a_direct_reply_is_the_one_job_plan_and_its_answer() -> None:
    out = triaged()
    (job,) = out.plan.jobs
    assert out.answer == "42"
    assert (job.job_id, job.instruction, job.capabilities, job.final) == (
        SINGLE_JOB_ID, "What is 6 x 7?", ["research"], True,
    )


def test_a_bad_direct_reply_fails_the_triage_check() -> None:
    for obj in ({"mode": "direct"}, {"mode": "direct", "answer": " "}, {"mode": "direct", "answer": 42},
                {"mode": "direct", "answer": "x", "capability": "research"}):
        issues = single_plan(json.dumps(obj), "p", CAPS)
        assert isinstance(issues, tuple) and {i.check for i in issues} == {CheckFailure.TRIAGE}, obj


async def test_the_planner_returns_the_answer_and_offers_direct_in_the_prompt() -> None:
    adapter = FakeAdapter([completion(DIRECT, 1, 1)])
    outcome = await Planner(LLMProvider(adapter, PARAMS, retry_count=0)).plan("What is 6 x 7?", CAPS, PlannerConfig())
    assert isinstance(outcome, PlanAccepted) and outcome.direct_answer == "42"
    assert '{"mode": "direct"' in TRIAGE_RULE and '{"mode": "direct"' in adapter.calls[0].messages[0].content


async def test_replanning_never_accepts_a_direct_reply() -> None:
    adapter = FakeAdapter([completion(DIRECT, 1, 1)])
    planner = Planner(LLMProvider(adapter, PARAMS, retry_count=0))
    outcome = await planner.replan("p", CAPS, ReplanContext(succeeded=(), failed=()), PlannerConfig(planning_retries=0))
    assert not isinstance(outcome, PlanAccepted)


# --------------------------------------------------------------------------- the reducer


def test_the_answer_is_the_jobs_result_with_no_dispatch_and_no_usage() -> None:
    s, d = run(snap(triaged().plan), PlanCommitted("42"), ctx())
    record = s.jobs[SINGLE_JOB_ID]
    assert (record.state, record.attempt, record.worker_id) == (JobState.SUCCEEDED, 1, PLANNER_WORKER)
    assert s.results[(SINGLE_JOB_ID, 1)].content == "42" and d.updates.usage == ()
    assert dispatches(d) == [] and of(d, RunSummarizer)[0].final_job == SINGLE_JOB_ID


def test_under_review_the_answer_waits_for_a_verdict_and_a_rework_goes_to_a_worker() -> None:
    final = dataclasses.replace(CFG, review="final")
    s, d = run(snap(triaged().plan), PlanCommitted("41"), ctx(config=final))
    assert s.jobs[SINGLE_JOB_ID].state is JobState.READY and dispatches(d) == [] and of(d, RunSummarizer) == []
    (review,) = of(d, RunReview)
    assert (review.attempt, review.content) == (1, "41")
    assert any(t.key.kind == TIMER_REVIEW for t in s.timers)
    s, d = run(s, ReviewVerdict(SINGLE_JOB_ID, 1, "rework", "6 x 7 is 42"), ctx(config=final))
    (pub,) = dispatches(d)
    assert (pub.attempt, pub.review_feedback) == (2, "6 x 7 is 42")


def test_only_a_waiting_one_job_final_plan_takes_an_answer() -> None:
    s, _ = run(snap(triaged().plan), Tick(), ctx())  # dispatched as usual (a takeover)
    _, d = run(s, PlanCommitted("42"), ctx())
    assert d.updates.results == ()
    _, d = run(snap(make_plan(a=[])), PlanCommitted("42"), ctx())  # not a final Job
    assert d.updates.results == () and len(dispatches(d)) == 1


# --------------------------------------------------------------------------- the driver


async def test_the_driver_finishes_a_direct_answer_without_a_worker_or_a_summarizer(
    state_store: StateStore, fake_redis
) -> None:
    env = await make_env(state_store, fake_redis, plan_outcomes=(DIRECT,))
    rid, task = await env.submit_and_claim("What is 6 x 7?")
    assert await asyncio.wait_for(task, TIMEOUT) is DriverOutcome.COMPLETED
    stored = await state_store.load_snapshot(rid, include_usage=True)
    assert stored is not None and stored.final_result is not None and stored.final_result.summary == "42"
    assert env.worker.dispatches == [] and env.summary_llm.calls == []
    assert [u.operation for u in stored.usage or ()] == ["plan"]


async def test_review_final_reviews_the_direct_answer(state_store: StateStore, fake_redis) -> None:
    review_llm = FakeAdapter(['{"verdict": "pass", "feedback": ""}'])

    def with_reviewer(deps: DriverDeps) -> DriverDeps:
        return dataclasses.replace(deps, reviewer=Reviewer(LLMProvider(review_llm, PARAMS, retry_count=0)))

    env = await make_env(state_store, fake_redis, plan_outcomes=(DIRECT,), machine_config=MachineConfig(review="final"),
                         tweak=with_reviewer)
    rid, task = await env.submit_and_claim("What is 6 x 7?")
    assert await asyncio.wait_for(task, TIMEOUT) is DriverOutcome.COMPLETED
    stored = await state_store.load_snapshot(rid, include_usage=True)
    assert stored is not None and stored.final_result is not None and stored.final_result.summary == "42"
    assert len(review_llm.calls) == 1 and env.worker.dispatches == []
    assert sorted(u.operation for u in stored.usage or ()) == ["plan", "review"]


@given(st.text(min_size=1).filter(str.strip), st.sampled_from(["off", "final", "all"]))
def test_any_answer_under_any_policy_is_stored_once_and_never_dispatched(answer: str, policy: str) -> None:
    config = dataclasses.replace(CFG, review=policy)  # type: ignore[arg-type]
    s, d = run(snap(triaged().plan), PlanCommitted(answer), ctx(config=config))
    assert [r.content for r in d.updates.results] == [answer] and dispatches(d) == [] and d.updates.usage == ()
    assert len(of(d, RunReview)) == (policy != "off")
    _, again = run(s, PlanCommitted(answer), ctx(config=config))  # a second commit event writes nothing
    assert again.updates.results == () and again.updates.jobs == {}
