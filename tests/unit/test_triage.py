"""Triage (das-agent-collaboration P2.3; Phase 8 Req 10): the Planner may answer ``{"mode": "single", "capability":
...}``; the Request then runs as one final Job whose instruction is the prompt. ``planner.triage`` turns it off."""

from __future__ import annotations

import json

from das.config.schema import PlannerSettings
from das.llm.base import ModelParams
from das.llm.retry import LLMProvider
from das.manager.planner import (
    TRIAGE_RULE,
    PlanAccepted,
    Planner,
    PlannerConfig,
    PlanRejected,
    build_planning_prompt,
)
from das.models.plan import MAX_INSTRUCTION_LENGTH
from das.plan.replan import ReplanContext
from das.plan.triage import SINGLE_JOB_ID, single_plan
from das.plan.validate import CheckFailure
from tests.fakes.llm_adapter import FakeAdapter, completion

PARAMS = ModelParams(model="m-1", temperature=0.0, max_output_tokens=256)
CAPS = frozenset({"research", "summarize"})
SINGLE = json.dumps({"mode": "single", "capability": "research"})
PLAN = json.dumps({"jobs": [{"job_id": "a", "instruction": "do a", "capabilities": ["research"]}]})


def make(*outcomes: str) -> tuple[Planner, FakeAdapter]:
    adapter = FakeAdapter([completion(o, 1, 1) for o in outcomes])
    return Planner(LLMProvider(adapter, PARAMS, retry_count=0)), adapter


# --------------------------------------------------------------------------- the pure core


def test_a_single_reply_is_one_final_job_with_the_prompt() -> None:
    plan = single_plan(f"```json\n{SINGLE}\n```", "What is 6 x 7?", CAPS)
    assert plan is not None and not isinstance(plan, tuple)
    (job,) = plan.jobs
    assert (job.job_id, job.instruction, job.capabilities, job.final) == (
        SINGLE_JOB_ID, "What is 6 x 7?", ["research"], True,
    )


def test_other_replies_are_left_to_plan_validation() -> None:
    for text in (PLAN, "not json", "[1, 2]", json.dumps({"jobs": []})):
        assert single_plan(text, "p", CAPS) is None


def test_a_bad_single_reply_fails_the_triage_check() -> None:
    for obj, prompt in (
        ({"mode": "solo", "capability": "research"}, "p"),
        ({"mode": "single", "capability": "painting"}, "p"),
        ({"mode": "single"}, "p"),
        ({"mode": "single", "capability": "research", "why": "easy"}, "p"),
        ({"mode": "single", "capability": "research"}, "x" * (MAX_INSTRUCTION_LENGTH + 1)),
    ):
        issues = single_plan(json.dumps(obj), prompt, CAPS)
        assert isinstance(issues, tuple) and issues and {i.check for i in issues} == {CheckFailure.TRIAGE}, obj


# --------------------------------------------------------------------------- the Planner


async def test_the_planner_accepts_a_single_reply_and_offers_it_in_the_prompt() -> None:
    planner, adapter = make(SINGLE)
    outcome = await planner.plan("What is 6 x 7?", CAPS, PlannerConfig())
    assert isinstance(outcome, PlanAccepted) and outcome.plan.jobs[0].final is True
    assert '{"mode": "single"' in adapter.calls[0].messages[0].content


async def test_a_bad_single_reply_is_corrected_like_any_failed_check() -> None:
    planner, adapter = make(json.dumps({"mode": "single", "capability": "painting"}), PLAN)
    outcome = await planner.plan("p", CAPS, PlannerConfig())
    assert isinstance(outcome, PlanAccepted) and outcome.attempts == 2
    assert "triage" in adapter.calls[1].messages[-1].content


async def test_with_triage_off_the_prompt_is_p1s_and_a_single_reply_is_rejected() -> None:
    cfg = PlannerConfig(triage=False, planning_retries=0)
    planner, adapter = make(SINGLE)
    outcome = await planner.plan("p", CAPS, cfg)
    assert isinstance(outcome, PlanRejected) and CheckFailure.TRIAGE not in outcome.failed_checks
    assert adapter.calls[0].messages[0].content == build_planning_prompt("p", CAPS, cfg.max_jobs)
    assert TRIAGE_RULE not in adapter.calls[0].messages[0].content


async def test_replanning_never_accepts_a_single_reply() -> None:
    planner, _ = make(SINGLE)
    outcome = await planner.replan("p", CAPS, ReplanContext(succeeded=(), failed=()), PlannerConfig(planning_retries=0))
    assert isinstance(outcome, PlanRejected)


def test_triage_is_on_by_default() -> None:
    assert PlannerSettings().triage is True and PlannerConfig().triage is True
