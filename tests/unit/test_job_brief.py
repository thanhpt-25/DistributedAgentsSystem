"""The Job brief and today's date (das-agent-collaboration P1.1; Phase 8 Req 5).

The pure builder, the optional dispatch fields (absent bytes stay as they were), the Worker prompt, the date in the
Planner and Summarizer prompts, and the real driver dispatching with a brief."""

from __future__ import annotations

import asyncio
import dataclasses
from datetime import UTC, datetime

from hypothesis import given
from hypothesis import strategies as st

from das.clock import SystemClock
from das.codec.envelope import new_message
from das.codec.message_codec import MessageCodec
from das.manager.brief import PURPOSE_LIMIT, job_brief, purpose, utc_date
from das.manager.driver import DriverDeps, DriverOutcome
from das.manager.planner import build_planning_prompt, build_replan_prompt
from das.manager.summarizer import build_summary_input
from das.models.plan import JobPlan, PlannedJob
from das.models.results import JobDispatchPayload
from das.plan.replan import ReplanContext
from das.state import StateStore
from das.worker.executor import build_user_message
from tests.unit.test_manager_driver import TIMEOUT, make_env

#: 2026-12-03T10:00:00Z
DEC_3 = 1_796_292_000.0
PLAN = JobPlan(jobs=[
    PlannedJob(job_id="a", instruction="\n  Find the facts.\nThen list them.", capabilities=["research"]),
    PlannedJob(job_id="b", instruction="Write the memo", capabilities=["summarize"], depends_on=["a"]),
])


def dispatch(**brief: object) -> JobDispatchPayload:
    return JobDispatchPayload(
        request_id="r", job_id="b", attempt=1, instruction="Write the memo", required_capabilities=["summarize"],
        dependency_results={"a": "facts"}, **brief,  # type: ignore[arg-type]
    )


# --------------------------------------------------------------------------- the pure builder


def test_the_brief_has_the_goal_every_jobs_purpose_the_role_and_the_utc_date() -> None:
    brief = job_brief("Write a memo about X", PLAN, "summarize", DEC_3)
    assert brief.goal == "Write a memo about X" and brief.role == "summarize" and brief.now == "2026-12-03"
    assert brief.plan_outline == {"a": "Find the facts.", "b": "Write the memo"}


def test_the_date_is_utc_not_local() -> None:
    assert utc_date(datetime(2026, 12, 3, 23, 59, tzinfo=UTC).timestamp()) == "2026-12-03"
    assert utc_date(datetime(2026, 12, 4, 0, 0, tzinfo=UTC).timestamp()) == "2026-12-04"


@given(st.text(max_size=3 * 64), st.text(min_size=1, max_size=400))
def test_goal_and_purpose_are_bounded_and_a_cut_goal_carries_the_whole_request(prompt: str, instruction: str) -> None:
    """Phase 8 Req 19.2: the goal is the prompt up to ``full_goal_chars``; past it, its start, and the whole prompt
    travels as ``request_text``."""
    brief = job_brief(prompt, PLAN, "r", DEC_3, full_goal_chars=64)
    assert brief.goal == prompt[:64] and len(brief.goal) <= 64
    assert brief.request_text == (prompt if len(prompt) > 64 else None)
    assert len(purpose(instruction)) <= PURPOSE_LIMIT


# --------------------------------------------------------------------------- the wire


def test_a_dispatch_without_a_brief_has_none_of_its_keys() -> None:
    data = MessageCodec().encode(new_message(dispatch(), correlation_id="r"))
    for key in (b'"goal"', b'"plan_outline"', b'"role"', b'"now"'):
        assert key not in data


def test_a_dispatch_with_a_brief_round_trips_through_the_codec() -> None:
    brief = job_brief("Write a memo", PLAN, "summarize", DEC_3)
    payload = dispatch(goal=brief.goal, plan_outline=brief.plan_outline, role=brief.role, now=brief.now)
    codec = MessageCodec()
    assert codec.decode(codec.encode(new_message(payload, correlation_id="r"))).payload == payload


# --------------------------------------------------------------------------- the prompts


def test_the_worker_prompt_starts_with_the_brief_and_marks_its_own_job() -> None:
    brief = job_brief("Write a memo", PLAN, "summarize", DEC_3)
    text = build_user_message(
        dispatch(goal=brief.goal, plan_outline=brief.plan_outline, role=brief.role, now=brief.now)
    )
    assert text.startswith("Context:\nToday's date (UTC): 2026-12-03\n\nYour role: summarize")
    assert "Write a memo" in text and "- a: Find the facts.\n- b: Write the memo (this job)" in text
    assert text.index("Context:") < text.index("Instruction:") < text.index("Result of dependency job a")


def test_the_worker_prompt_without_a_brief_is_unchanged() -> None:
    assert build_user_message(dispatch()) == "Instruction:\nWrite the memo\n\nResult of dependency job a:\nfacts"


def test_the_planner_and_summarizer_prompts_carry_the_date_only_when_given() -> None:
    caps = frozenset({"research"})
    assert "Today's date (UTC): 2026-12-03\n\nRequest:\nhi" in build_planning_prompt("hi", caps, 5, "2026-12-03")
    assert "Today's date" not in build_planning_prompt("hi", caps, 5)
    context = ReplanContext(succeeded=(), failed=())
    assert "Today's date (UTC): 2026-12-03" in build_replan_prompt("hi", caps, 5, context, "2026-12-03")
    assert build_summary_input("hi", {"a": "x"}, "2026-12-03").startswith("Today's date (UTC): 2026-12-03\n\n")
    assert build_summary_input("hi", {"a": "x"}).startswith("Original request:")


# --------------------------------------------------------------------------- the driver


class Dec3Clock(SystemClock):
    def now(self) -> float:
        return DEC_3


async def test_the_driver_dispatches_with_a_brief_and_dates_every_llm_call(
    state_store: StateStore, fake_redis
) -> None:
    def tweak(deps: DriverDeps) -> DriverDeps:
        return dataclasses.replace(deps, clock=Dec3Clock())

    env = await make_env(state_store, fake_redis, tweak=tweak)
    _, task = await env.submit_and_claim("Find facts, then write")
    assert await asyncio.wait_for(task, TIMEOUT) is DriverOutcome.COMPLETED
    b = {m.payload.job_id: m.payload for m in env.worker.dispatches}["b"]
    assert (b.goal, b.role, b.now) == ("Find facts, then write", "write", "2026-12-03")
    assert b.plan_outline == {"a": "find facts", "b": "write"}
    for llm in (env.planner_llm, env.summary_llm):
        assert "Today's date (UTC): 2026-12-03" in llm.calls[0].messages[0].content
