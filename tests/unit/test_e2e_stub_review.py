"""The stub LLM's reviewer and long results (Console v2 Phase C, das-trace-debug task 6.1; Req 10.1).

The e2e proof of Phase C needs a reviewer that sends one result back once and a dependency result longer than
``worker.handoff_bytes``. These tests build the prompts with the real builders, so the stub's markers cannot drift
from what the Manager and the Worker send.
"""

from __future__ import annotations

import json

from das.manager.reviewer import SYSTEM_PROMPT as REVIEW_SYSTEM
from das.manager.reviewer import ReviewContext, build_review_prompt, read_verdict
from das.models.results import JobDispatchPayload
from das.worker.executor import SYSTEM_PROMPT as WORKER_SYSTEM
from das.worker.executor import build_user_message
from das.worker.handoff import dependency_shown, split_summary
from tests.integration.e2e.llm_stub import REVIEWER_MARK, REWORKED, WORKER_MARK, reply_for

REQUEST = "Explain the CAP theorem [[rework-once]] [[long=8000]]"


def chat(system: str, user: str) -> str:
    return reply_for([{"role": "system", "content": system}, {"role": "user", "content": user}])


def review(instruction: str, result: str) -> tuple[str, str]:
    prompt = build_review_prompt(instruction, None, result, ReviewContext(request=REQUEST, today="2027-01-02"))
    return read_verdict(chat(REVIEW_SYSTEM, prompt))


def dispatch(instruction: str, attempt: int = 1, review_feedback: str | None = None) -> JobDispatchPayload:
    return JobDispatchPayload(request_id="r" * 32, job_id="j1", attempt=attempt, instruction=instruction,
                              required_capabilities=["research"], review_feedback=review_feedback)


def test_the_markers_match_the_real_system_prompts() -> None:
    assert REVIEW_SYSTEM.startswith(REVIEWER_MARK) and WORKER_SYSTEM.startswith(WORKER_MARK)


def test_the_reviewer_sends_a_marked_research_result_back_once() -> None:
    first = chat(WORKER_SYSTEM, build_user_message(dispatch(f"[research] {REQUEST}"), 6_144))
    assert REWORKED not in first
    verdict, feedback = review(f"[research] {REQUEST}", first)
    assert verdict == "rework" and feedback

    again = chat(WORKER_SYSTEM, build_user_message(
        dispatch(f"[research] {REQUEST}", attempt=2, review_feedback=feedback), 6_144))
    assert REWORKED in again
    assert review(f"[research] {REQUEST}", again) == ("pass", "")


def test_the_reviewer_passes_every_other_result() -> None:
    assert review(f"[summarize] {REQUEST}", "any result") == ("pass", "")  # not the research Job
    assert review("[research] Explain the CAP theorem", "any result") == ("pass", "")  # no marker
    assert json.loads(chat(REVIEW_SYSTEM, "Instruction:\nx\n\nChecks:\n(none given)")) == {"verdict": "pass",
                                                                                          "feedback": ""}


def test_a_long_marker_makes_a_result_the_next_job_is_handed_as_its_summary() -> None:
    reply = chat(WORKER_SYSTEM, build_user_message(dispatch(f"[research] {REQUEST}"), 6_144))
    content, summary = split_summary(reply)
    assert summary and len(content) == 8_000
    assert dependency_shown(content, summary, 6_144) == ("summary", summary)


def test_without_markers_the_worker_answers_as_before() -> None:
    reply = chat(WORKER_SYSTEM, "Instruction:\nsay hello")
    assert reply == "fake-llm worker output for: say hello"
