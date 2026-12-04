"""The requirements checklist (Phase 8 Req 13.1 to 13.3): a plan may carry ``requirements`` and its Jobs ``serves``;
the validator checks them, the planning prompt asks for them, the final Job gets the whole list and the whole prompt,
another Job only what it serves."""

from __future__ import annotations

import json

from hypothesis import given
from hypothesis import strategies as st

from das.codec.envelope import new_message
from das.codec.message_codec import MessageCodec
from das.manager.brief import FULL_GOAL_CHARS, job_brief
from das.manager.machine import PublishDispatch
from das.manager.planner import build_planning_prompt
from das.models.plan import MAX_REQUIREMENT_LENGTH, JobPlan, PlannedJob
from das.models.results import JobDispatchPayload
from das.plan.codec import parse_plan, print_plan
from das.plan.validate import CheckFailure, validate_plan_text
from das.worker.executor import build_user_message

CAPS = frozenset({"research"})


def plan_text(requirements: object = ..., serves: object = ...) -> str:
    a: dict[str, object] = {"job_id": "a", "instruction": "do a", "capabilities": ["research"]}
    b: dict[str, object] = {"job_id": "b", "instruction": "write", "capabilities": ["research"],
                            "depends_on": ["a"], "final": True}
    if serves is not ...:
        a["serves"] = serves
    doc: dict[str, object] = {"jobs": [a, b]}
    if requirements is not ...:
        doc["requirements"] = requirements
    return json.dumps(doc)


def checks(text: str) -> set[CheckFailure]:
    return {issue.check for issue in validate_plan_text(text, CAPS, 10).issues}


def make_plan() -> JobPlan:
    return JobPlan(
        jobs=[
            PlannedJob(job_id="a", instruction="research", capabilities=["research"], serves=[2]),
            PlannedJob(job_id="b", instruction="look", capabilities=["research"]),
            PlannedJob(job_id="c", instruction="write", capabilities=["research"], depends_on=["a", "b"], final=True),
        ],
        requirements=["answer the question", "give the year"],
    )


def test_requirements_and_serves_are_accepted() -> None:
    result = validate_plan_text(plan_text(["the cause", "the fix"], [1, 2]), CAPS, 10)
    assert result.issues == () and result.plan is not None
    assert result.plan.requirements == ["the cause", "the fix"] and result.plan.jobs[0].serves == [1, 2]
    assert checks(plan_text()) == checks(plan_text(None, None)) == set()


def test_bad_requirements_and_serves_fail_the_requirements_check() -> None:
    for bad in ([], ["x"] * 9, [" "], ["two\nlines"], ["x" * (MAX_REQUIREMENT_LENGTH + 1)]):
        assert checks(plan_text(bad)) == {CheckFailure.REQUIREMENTS}, bad
    for serves in ([], [0], [3], [1, 1]):
        assert checks(plan_text(["p", "q"], serves)) == {CheckFailure.REQUIREMENTS}, serves
    assert checks(plan_text(..., [1])) == {CheckFailure.REQUIREMENTS}  # serves without requirements


@given(st.lists(st.text(max_size=MAX_REQUIREMENT_LENGTH + 20), max_size=10))
def test_the_validator_accepts_exactly_the_documented_shape(items: list[str]) -> None:
    valid = 1 <= len(items) <= 8 and all(
        s.strip() and len(s.strip()) <= MAX_REQUIREMENT_LENGTH and "\n" not in s.strip() and "\r" not in s.strip()
        for s in items
    )
    assert (CheckFailure.REQUIREMENTS not in checks(plan_text(items))) is valid


def test_a_plan_without_requirements_keeps_its_bytes_and_one_with_them_round_trips() -> None:
    plain = JobPlan(jobs=[PlannedJob(job_id="a", instruction="x", capabilities=["research"])])
    assert "requirements" not in plain.model_dump_json() and "serves" not in plain.model_dump_json()
    assert "requirements" not in print_plan(plain)
    plan = make_plan()
    assert parse_plan(print_plan(plan)) == plan == JobPlan.model_validate_json(plan.model_dump_json())


def test_the_planning_prompt_asks_for_requirements() -> None:
    prompt = build_planning_prompt("q", CAPS, 5)
    assert "requirements" in prompt and "serves" in prompt


def test_the_final_job_gets_every_requirement_and_the_whole_prompt() -> None:
    long = "w" * (FULL_GOAL_CHARS + 50)
    final = job_brief(long, make_plan(), "research", 0.0, "c")
    assert final.requirements == ("answer the question", "give the year") and final.goal == long
    other = job_brief(long, make_plan(), "research", 0.0, "a")
    assert other.requirements == ("give the year",) and len(other.goal) == FULL_GOAL_CHARS
    assert job_brief(long, make_plan(), "research", 0.0, "b").requirements is None
    assert job_brief("q", make_plan(), "research", 0.0).requirements is None


def test_the_worker_is_asked_to_cover_each_requirement() -> None:
    brief = job_brief("q", make_plan(), "research", 0.0, "c")
    pub = PublishDispatch(job_id="c", attempt=1, routing_cap="research", instruction="write",
                          required_capabilities=("research",), dependency_results={})
    payload = pub.to_payload("r", brief)
    assert payload.requirements == ["answer the question", "give the year"]
    prompt = build_user_message(payload)
    assert "Cover each of these requirements" in prompt and "2. give the year" in prompt


def test_a_dispatch_without_requirements_keeps_its_bytes() -> None:
    codec = MessageCodec()
    plain = JobDispatchPayload(request_id="r", job_id="j", attempt=1, instruction="x", required_capabilities=["c"])
    assert b"requirements" not in codec.encode(new_message(plain, correlation_id="r"))
    listed = plain.model_copy(update={"requirements": ["a"]})
    assert codec.decode(codec.encode(new_message(listed, correlation_id="r"))).payload == listed
    assert "Cover each" not in build_user_message(plain)
