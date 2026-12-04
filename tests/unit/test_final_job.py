"""One writer: a plan's final Job (das-agent-collaboration P1.3; Phase 8 Req 7).

At most one Job is final and it is a sink of the DAG; a plan without one keeps its bytes; when the final Job succeeds,
the reducer names it and the driver stores its result as the summary without calling the Summarizer."""

from __future__ import annotations

import asyncio
import json

from hypothesis import given
from hypothesis import strategies as st

from das.manager.driver import DriverOutcome
from das.manager.machine import JobResultReceived, RunSummarizer
from das.manager.planner import build_planning_prompt
from das.models import JobState
from das.models.plan import JobPlan, PlannedJob
from das.plan.codec import PLAN_JSON_SCHEMA, parse_plan, print_plan
from das.plan.replan import job_definition
from das.plan.validate import CheckFailure, validate_plan_text
from das.state import StateStore
from tests.unit.test_manager_driver import TIMEOUT, make_env
from tests.unit.test_manager_machine import ctx, make_plan, of, res, run, snap

CAPS = frozenset({"research", "summarize"})


def plan_text(*jobs: dict[str, object]) -> str:
    return json.dumps({"jobs": list(jobs)})


def job(jid: str, deps: list[str] | None = None, final: bool | None = None) -> dict[str, object]:
    data: dict[str, object] = {"job_id": jid, "instruction": f"do {jid}", "capabilities": ["research"]}
    if deps:
        data["depends_on"] = deps
    if final is not None:
        data["final"] = final
    return data


def checks(text: str) -> set[CheckFailure]:
    return {issue.check for issue in validate_plan_text(text, CAPS, 10).issues}


# --------------------------------------------------------------------------- the plan


def test_a_sink_may_be_final() -> None:
    result = validate_plan_text(plan_text(job("a"), job("b"), job("memo", ["a", "b"], True)), CAPS, 10)
    assert result.issues == () and result.plan is not None
    assert [j.final for j in result.plan.jobs] == [False, False, True]


def test_two_final_jobs_or_a_final_job_with_dependents_are_rejected() -> None:
    assert checks(plan_text(job("a", final=True), job("b", final=True))) == {CheckFailure.FINAL_JOB}
    assert checks(plan_text(job("a", final=True), job("b", ["a"]))) == {CheckFailure.FINAL_JOB}
    assert checks(plan_text(job("a", final=False), job("b", ["a"]))) == set()


@given(st.integers(min_value=1, max_value=8), st.data())
def test_in_a_chain_only_the_last_job_may_be_final(length: int, data: st.DataObject) -> None:
    marked = data.draw(st.integers(min_value=0, max_value=length - 1))
    jobs = [job(f"j{i}", [f"j{i - 1}"] if i else None, i == marked or None) for i in range(length)]
    assert (checks(plan_text(*jobs)) == set()) is (marked == length - 1)


def test_a_plan_without_a_final_job_keeps_its_bytes() -> None:
    plan = JobPlan(jobs=[PlannedJob(job_id="a", instruction="x", capabilities=["research"])])
    assert "final" not in plan.model_dump_json() and '"final"' not in print_plan(plan)
    marked = JobPlan(jobs=[PlannedJob(job_id="a", instruction="x", capabilities=["research"], final=True)])
    assert parse_plan(print_plan(marked)) == marked and '"final":true' in marked.model_dump_json()
    assert job_definition(marked.jobs[0])["final"] is True and "final" not in job_definition(plan.jobs[0])


def test_the_schema_and_the_planning_prompt_offer_it() -> None:
    assert PLAN_JSON_SCHEMA["properties"]["jobs"]["items"]["properties"]["final"]["type"] == "boolean"
    prompt = build_planning_prompt("write a memo", CAPS, 5)
    assert '"final": true' in prompt and "Mark at most one job final" in prompt


# --------------------------------------------------------------------------- the reducer


def test_the_reducer_names_the_final_job_only_when_it_succeeded() -> None:
    base = make_plan(a=[], memo=["a"])
    plan = JobPlan(jobs=[base.jobs[0], base.jobs[1].model_copy(update={"final": True})])
    s = snap(plan, {"a": JobState.SUCCEEDED, "memo": JobState.DISPATCHED}, results=[res("a")])
    _, d = run(s, JobResultReceived(res("memo")), ctx())
    assert [e.final_job for e in of(d, RunSummarizer)] == ["memo"]
    s = snap(make_plan(a=[], memo=["a"]), {"a": JobState.SUCCEEDED, "memo": JobState.DISPATCHED}, results=[res("a")])
    _, d = run(s, JobResultReceived(res("memo")), ctx())
    assert [e.final_job for e in of(d, RunSummarizer)] == [None]


# --------------------------------------------------------------------------- the driver


FINAL_PLAN = json.dumps({"jobs": [
    {"job_id": "a", "instruction": "find facts", "capabilities": ["search"]},
    {"job_id": "b", "instruction": "write", "capabilities": ["write"], "depends_on": ["a"], "final": True},
]})


async def test_a_succeeded_final_job_is_the_answer_and_the_summarizer_is_not_called(
    state_store: StateStore, fake_redis
) -> None:
    env = await make_env(state_store, fake_redis, plan_outcomes=(FINAL_PLAN,))
    rid, task = await env.submit_and_claim()
    assert await asyncio.wait_for(task, TIMEOUT) is DriverOutcome.COMPLETED
    stored = await state_store.load_snapshot(rid)
    assert stored is not None and stored.final_result is not None
    assert stored.final_result.summary == "out-b"
    assert stored.final_result.summarizer_usage.total_tokens == 0
    assert env.summary_llm.calls == []


async def test_a_failed_final_job_falls_back_to_the_summarizer(state_store: StateStore, fake_redis) -> None:
    env = await make_env(state_store, fake_redis, plan_outcomes=(json.dumps({"jobs": [
        {"job_id": "a", "instruction": "find facts", "capabilities": ["search"]},
        {"job_id": "b", "instruction": "write", "capabilities": ["write"], "final": True},
    ]}),))
    env.worker.statuses["b"] = "Failed"
    rid, task = await env.submit_and_claim()
    assert await asyncio.wait_for(task, TIMEOUT) is DriverOutcome.COMPLETED
    stored = await state_store.load_snapshot(rid)
    assert stored is not None and stored.final_result is not None
    assert stored.final_result.summary == "final answer" and len(env.summary_llm.calls) == 1
