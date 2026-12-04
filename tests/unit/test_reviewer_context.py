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


def test_a_long_request_is_cut() -> None:
    prompt = build_review_prompt("do x", None, "r", ReviewContext("q" * (RESULT_LIMIT + 10), "2026-12-04"))
    assert "q" * (RESULT_LIMIT + 1) not in prompt and "[request cut for review]" in prompt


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
