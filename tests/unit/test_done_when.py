"""Acceptance criteria (das-agent-collaboration P2.2; Phase 8 Req 9.4 to 9.6): a planned Job may carry ``done_when``,
1 to 3 one-line checks; the plan validator checks them, the prompts ask for them, and the Worker sees them."""

from __future__ import annotations

import json

from hypothesis import given
from hypothesis import strategies as st

from das.codec.envelope import new_message
from das.codec.message_codec import MessageCodec
from das.manager.machine import JobResultReceived
from das.manager.planner import build_planning_prompt, build_replan_prompt
from das.models import JobState
from das.models.plan import MAX_CHECK_LENGTH, JobPlan, PlannedJob
from das.models.results import JobDispatchPayload
from das.plan.codec import PLAN_JSON_SCHEMA, parse_plan, print_plan
from das.plan.replan import ReplanContext, job_definition
from das.plan.validate import CheckFailure, validate_plan_text
from das.worker.executor import build_user_message
from tests.unit.test_manager_machine import ctx, dispatches, res, run, snap

CAPS = frozenset({"research"})


def plan_text(done_when: object) -> str:
    job: dict[str, object] = {"job_id": "a", "instruction": "do a", "capabilities": ["research"]}
    if done_when is not ...:
        job["done_when"] = done_when
    return json.dumps({"jobs": [job]})


def checks(text: str) -> set[CheckFailure]:
    return {issue.check for issue in validate_plan_text(text, CAPS, 10).issues}


def test_one_to_three_one_line_checks_are_accepted() -> None:
    result = validate_plan_text(plan_text(["names the root cause", " gives a fix "]), CAPS, 10)
    assert result.issues == () and result.plan is not None
    assert result.plan.jobs[0].done_when == ["names the root cause", " gives a fix "]
    assert checks(plan_text(...)) == checks(plan_text(None)) == set()


def test_bad_checks_fail_the_done_when_check() -> None:
    for bad in ([], ["a", "b", "c", "d"], [" "], ["two\nlines"], ["x" * (MAX_CHECK_LENGTH + 1)]):
        assert checks(plan_text(bad)) == {CheckFailure.DONE_WHEN}, bad


@given(st.lists(st.text(max_size=MAX_CHECK_LENGTH + 20), max_size=5))
def test_the_validator_accepts_exactly_the_documented_shape(items: list[str]) -> None:
    valid = 1 <= len(items) <= 3 and all(
        s.strip() and len(s.strip()) <= MAX_CHECK_LENGTH and "\n" not in s.strip() and "\r" not in s.strip()
        for s in items
    )
    assert (CheckFailure.DONE_WHEN not in checks(plan_text(items))) is valid


def test_a_plan_without_done_when_keeps_its_bytes() -> None:
    plain = JobPlan(jobs=[PlannedJob(job_id="a", instruction="x", capabilities=["research"])])
    assert "done_when" not in plain.model_dump_json() and "done_when" not in print_plan(plain)
    checked = JobPlan(jobs=[PlannedJob(job_id="a", instruction="x", capabilities=["research"], done_when=["ok"])])
    assert parse_plan(print_plan(checked)) == checked
    assert job_definition(checked.jobs[0])["done_when"] == ["ok"] and "done_when" not in job_definition(plain.jobs[0])


def test_the_schema_and_both_prompts_ask_for_it() -> None:
    assert PLAN_JSON_SCHEMA["properties"]["jobs"]["items"]["properties"]["done_when"]["type"] == "array"
    assert "add done_when" in build_planning_prompt("x", CAPS, 5)
    assert "add done_when" in build_replan_prompt("x", CAPS, 5, ReplanContext(succeeded=(), failed=()))


def test_the_dispatch_carries_the_checks_and_the_worker_shows_them() -> None:
    plan = JobPlan(jobs=[
        PlannedJob(job_id="a", instruction="find", capabilities=["research"]),
        PlannedJob(job_id="b", instruction="write", capabilities=["research"], depends_on=["a"],
                   done_when=["names the cause"]),
    ])
    s = snap(plan, {"a": JobState.DISPATCHED})
    _, d = run(s, JobResultReceived(res("a")), ctx())
    (pub,) = dispatches(d)
    payload = pub.to_payload("r1")
    assert payload.done_when == ["names the cause"]
    assert "Instruction:\nwrite\n\nDone when:\n- names the cause" in build_user_message(payload)


def test_a_dispatch_without_checks_has_no_key() -> None:
    job = JobDispatchPayload(request_id="r", job_id="j", attempt=1, instruction="x", required_capabilities=["c"])
    assert b"done_when" not in MessageCodec().encode(new_message(job, correlation_id="r"))
    assert "Done when" not in build_user_message(job)
