"""Reviewer context (Phase 8 Req 13.4): a review also sees the Request, today's date and, for the final Job, the
requirements; it still sees no other Job result."""

from __future__ import annotations

import asyncio
import dataclasses
import json

from das.llm.base import ModelParams
from das.llm.retry import LLMProvider
from das.manager.driver import DriverDeps, DriverOutcome
from das.manager.machine import MachineConfig
from das.manager.reviewer import RESULT_LIMIT, ReviewContext, Reviewer, build_review_prompt
from das.state import StateStore
from tests.fakes.llm_adapter import FakeAdapter
from tests.unit.test_manager_driver import TIMEOUT, make_env

PARAMS = ModelParams(model="m-1", temperature=0.0, max_output_tokens=256)
PASS = '{"verdict": "pass", "feedback": ""}'


def test_without_context_the_prompt_is_unchanged() -> None:
    plain = build_review_prompt("do x", ["c1"], "result")
    assert plain == "Instruction:\ndo x\n\nChecks:\n- c1\n\nResult:\n<<<\nresult\n>>>"


def test_the_context_adds_the_request_the_date_and_the_checklist() -> None:
    prompt = build_review_prompt("do x", None, "result", ReviewContext("the question", "2026-12-04", ("p", "q")))
    assert "Today's date (UTC): 2026-12-04" in prompt and "must agree with it" in prompt
    assert "Original request" in prompt and "the question" in prompt
    assert "must cover every requirement" in prompt and "1. p\n2. q" in prompt
    assert prompt.index("the question") < prompt.index("Instruction:") < prompt.index("1. p") < prompt.index("<<<")
    no_list = build_review_prompt("do x", None, "result", ReviewContext("the question", "2026-12-04"))
    assert "requirement" not in no_list


def test_a_100_kb_request_reaches_the_reviewer_whole() -> None:
    """Phase 8 Req 19.1: the result limit no longer cuts the request; a fact at its end is in the review prompt."""
    request = "x" * 100_000 + " the replica failed over to db-replica-76"
    assert len(request) > 4 * RESULT_LIMIT
    prompt = build_review_prompt("do x", None, "r", ReviewContext(request, "2026-12-04"))
    assert request in prompt and "cut" not in prompt


def test_a_request_over_the_limit_is_cut_and_the_reviewer_is_told_where() -> None:
    request = "q" * 5_000 + "TAIL"
    prompt = build_review_prompt("do x", None, "r", ReviewContext(request, "2026-12-04"), request_limit=1_000)
    assert "q" * 1_001 not in prompt and "TAIL" not in prompt
    assert "characters 0 to 1000 of 5004" in prompt and "[request cut for review at character 1000 of 5004]" in prompt
    assert "Do not choose rework or fail only because a claim cannot be checked" in prompt
    assert prompt.index("cut for review") < prompt.index("Instruction:")


def test_the_result_is_still_cut_at_the_result_limit() -> None:
    prompt = build_review_prompt("do x", None, "r" * (RESULT_LIMIT + 10), ReviewContext("q", "2026-12-04"))
    assert "r" * (RESULT_LIMIT + 1) not in prompt and "[result cut for review]" in prompt


async def test_the_reviewer_uses_its_configured_request_limit() -> None:
    adapter = FakeAdapter([PASS])
    reviewer = Reviewer(LLMProvider(adapter, PARAMS, retry_count=0), max_request_chars=2_000)
    outcome = await reviewer.review("do x", None, "r", ReviewContext("q" * 3_000, "2026-12-04"))
    assert outcome.verdict == "pass"
    assert "characters 0 to 2000 of 3000" in adapter.calls[0].messages[0].content


def test_the_manager_takes_the_limit_from_review_max_request_chars() -> None:
    from das.config.schema import ReviewConfig
    from das.manager.agent import ManagerSettings
    from das.manager.reviewer import REQUEST_LIMIT

    assert ReviewConfig().max_request_chars == REQUEST_LIMIT == 400_000
    assert ManagerSettings(agent_id="m", host="h").review_request_chars == REQUEST_LIMIT


async def test_the_driver_gives_the_final_job_review_its_context(state_store: StateStore, fake_redis) -> None:
    plan = json.dumps({
        "jobs": [
            {"job_id": "a", "instruction": "find facts", "capabilities": ["search"], "serves": [1]},
            {"job_id": "b", "instruction": "write it", "capabilities": ["write"], "depends_on": ["a"], "final": True},
        ],
        "requirements": ["name the cause", "give the year"],
    })
    review_llm = FakeAdapter([PASS, PASS])

    def with_reviewer(deps: DriverDeps) -> DriverDeps:
        return dataclasses.replace(deps, reviewer=Reviewer(LLMProvider(review_llm, PARAMS, retry_count=0)))

    env = await make_env(state_store, fake_redis, plan_outcomes=(plan,), machine_config=MachineConfig(review="all"),
                         tweak=with_reviewer)
    _, task = await env.submit_and_claim("why did it fail, and when?")
    assert await asyncio.wait_for(task, TIMEOUT) is DriverOutcome.COMPLETED
    prompts = {call.messages[0].content.split("Instruction:\n")[1].split("\n")[0]: call.messages[0].content
               for call in review_llm.calls}
    final, first = prompts["write it"], prompts["find facts"]
    assert "why did it fail, and when?" in final and "Today's date (UTC):" in final
    assert "1. name the cause\n2. give the year" in final and "out-a" not in final  # no other Job's result
    assert "why did it fail" in first and "must cover every requirement" not in first  # only the final Job's list
    dispatched = {m.payload.job_id: m.payload.requirements for m in env.worker.dispatches}
    assert dispatched == {"a": ["name the cause"], "b": ["name the cause", "give the year"]}
