"""The reviewer (das-agent-collaboration P2.1; Phase 8 Req 9.7 to 9.16): a clean-context review of a Job result.

Pure core (policy, prompt, verdict), the review call, the reducer (verdicts, one rework, budget stop, resume), the
store (review usage counted once, the Request field), the Gateway's ``review`` field and the driver end to end.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json

import pytest

from das.client.budget import Budget
from das.gateway.submit import InvalidRequest, parse_review
from das.llm.base import ModelParams
from das.llm.errors import PermanentLLMError
from das.llm.retry import LLMProvider
from das.manager.driver import DriverDeps, DriverOutcome
from das.manager.machine import (
    REVIEW_FAILED,
    TIMER_REVIEW,
    JobResultReceived,
    MachineConfig,
    ReviewVerdict,
    RunReview,
    RunSummarizer,
    TimerFired,
    resume,
)
from das.manager.reviewer import (
    FEEDBACK_LIMIT,
    RESULT_LIMIT,
    Reviewer,
    build_review_prompt,
    read_verdict,
    reviewed_jobs,
)
from das.models import JobPlan, JobState, TokenUsage
from das.models.results import JobDispatchPayload
from das.models.usage import UsageRecord
from das.observability.metrics import CATALOG_BY_NAME, ManagerMetrics, NoopRecorder
from das.state import ClientRequestSpec, StateStore, Timer, TimerKey, TransitionBatch
from das.worker.executor import build_user_message
from tests.fakes.llm_adapter import FakeAdapter, completion
from tests.unit.test_manager_driver import TIMEOUT, make_env
from tests.unit.test_manager_machine import CFG, ctx, dispatches, make_plan, of, res, run, snap
from tests.unit.test_state_store import result as stored_result
from tests.unit.test_state_store import running_request

FINAL = dataclasses.replace(CFG, review="final")
PARAMS = ModelParams(model="m-1", temperature=0.0, max_output_tokens=256)


def usage(tokens: int = 10) -> UsageRecord:
    return UsageRecord(operation="review", provider="fake", model="m-1",
                       usage=TokenUsage(input_tokens=tokens, output_tokens=0, total_tokens=tokens))


def verdict(job_id: str, attempt: int, kind: str, feedback: str = "", tokens: int = 10) -> ReviewVerdict:
    return ReviewVerdict(job_id, attempt, kind, feedback, usage(tokens))  # type: ignore[arg-type]


def unchanged(d) -> bool:
    """No write and no review effect (a settled Request still re-announces its summarizer)."""
    u = d.updates
    return not (u.jobs or u.usage or u.timers_add or u.timers_remove or d.changes or of(d, RunReview))


def awaiting_review():
    """``a`` Succeeded, ``b`` (the sink) delivered attempt 1 and waits for its verdict."""
    s = snap(make_plan(a=[], b=["a"]), {"a": JobState.SUCCEEDED, "b": JobState.DISPATCHED}, results=[res("a")])
    return run(s, JobResultReceived(res("b")), ctx(config=FINAL))


# --------------------------------------------------------------------------- the pure core


def test_the_policy_picks_none_the_final_job_or_the_sinks_or_all() -> None:
    plan = make_plan(a=[], b=["a"], c=["a"])
    assert reviewed_jobs(plan, "off") == frozenset()
    assert reviewed_jobs(plan, "all") == {"a", "b", "c"}
    assert reviewed_jobs(plan, "final") == {"b", "c"}
    with_final = JobPlan(jobs=[*plan.jobs[:2], plan.jobs[2].model_copy(update={"final": True})])
    assert reviewed_jobs(with_final, "final") == {"c"}


def test_the_prompt_shows_instruction_checks_and_a_cut_result() -> None:
    text = build_review_prompt("write it", ["cites a source"], "x" * (RESULT_LIMIT + 5))
    assert "Instruction:\nwrite it" in text and "- cites a source" in text and "[result cut for review]" in text
    assert "(none given)" in build_review_prompt("i", None, "r")


def test_a_reply_is_read_as_a_verdict_or_an_error() -> None:
    assert read_verdict('```json\n{"verdict": "rework", "feedback": " add a source "}\n```') == (
        "rework", "add a source",
    )
    assert read_verdict(json.dumps({"verdict": "pass", "feedback": "y" * 5000}))[1] == "y" * FEEDBACK_LIMIT
    for bad in ("pass", '{"verdict": "maybe", "feedback": ""}', '{"verdict": "pass"}'):
        assert read_verdict(bad)[0] == "error", bad


async def test_the_review_call_is_one_review_operation() -> None:
    adapter = FakeAdapter([completion('{"verdict": "pass", "feedback": ""}', 7, 3)])
    outcome = await Reviewer(LLMProvider(adapter, PARAMS, retry_count=0)).review("do", ["ok"], "done")
    assert (outcome.verdict, outcome.usage and outcome.usage.operation) == ("pass", "review")
    assert len(adapter.calls) == 1 and "Result:\n<<<\ndone\n>>>" in adapter.calls[0].messages[0].content


async def test_a_failed_call_or_a_bad_reply_is_an_error_verdict() -> None:
    failed = await Reviewer(LLMProvider(FakeAdapter([PermanentLLMError("nope")]), PARAMS, retry_count=0)).review(
        "do", None, "r")
    assert failed.verdict == "error" and failed.usage is None
    bad = await Reviewer(LLMProvider(FakeAdapter([completion("sure", 1, 1)]), PARAMS, retry_count=0)).review(
        "do", None, "r")
    assert bad.verdict == "error" and bad.usage is not None  # the tokens were spent


def test_the_metric_counts_verdicts_by_capability() -> None:
    # das-quality Req 1.1, 1.2: the Capability is a label with free values; the verdict keeps its four.
    spec = CATALOG_BY_NAME["das_review_verdicts_total"]
    assert spec.labels == ("capability", "verdict") and spec.allowed == {"verdict": {"pass", "rework", "fail", "error"}}


class CountingRecorder(NoopRecorder):
    def __init__(self) -> None:
        super().__init__()
        self.counted: list[tuple[str, dict[str, str]]] = []

    def inc(self, name, labels=None, amount=1.0):  # type: ignore[no-untyped-def]
        self.counted.append((name, dict(labels or {})))


def test_a_verdict_is_counted_with_its_capability() -> None:
    recorder = CountingRecorder()
    ManagerMetrics(recorder).review_verdict("rework", "research")
    assert recorder.counted == [("das_review_verdicts_total", {"capability": "research", "verdict": "rework"})]


# --------------------------------------------------------------------------- the reducer


def test_with_review_off_a_result_succeeds_at_once() -> None:
    s = snap(make_plan(a=[]), {"a": JobState.DISPATCHED})
    s, d = run(s, JobResultReceived(res("a")), ctx())
    assert s.jobs["a"].state is JobState.SUCCEEDED and not of(d, RunReview)


def test_a_reviewed_result_waits_for_its_verdict() -> None:
    s, d = awaiting_review()
    (review,) = of(d, RunReview)
    assert (review.job_id, review.attempt, review.content, review.instruction) == ("b", 1, "out b@1", "do b")
    assert s.jobs["b"].state is JobState.DISPATCHED and ("b", 1) in s.results
    assert TimerKey(TIMER_REVIEW, "b", 1) in s.timer_keys() and not of(d, RunSummarizer)


def test_a_pass_succeeds_the_job_and_counts_the_review_once() -> None:
    s, _ = awaiting_review()
    s, d = run(s, verdict("b", 1, "pass"), ctx(config=FINAL))
    assert s.jobs["b"].state is JobState.SUCCEEDED and of(d, RunSummarizer)
    (rec,) = d.updates.usage
    assert (rec.operation, rec.job_id, rec.attempt) == ("review", "b", 1)
    assert TimerKey(TIMER_REVIEW, "b", 1) in d.updates.timers_remove
    # A duplicate verdict changes nothing (Req 9.11).
    _, again = run(s, verdict("b", 1, "pass"), ctx(config=FINAL))
    assert unchanged(again)


def test_one_rework_redispatches_with_the_feedback_and_a_second_counts_as_a_pass() -> None:
    s, _ = awaiting_review()
    s, d = run(s, verdict("b", 1, "rework", "add a source"), ctx(config=FINAL))
    (pub,) = dispatches(d)
    assert (pub.attempt, pub.review_feedback) == (2, "add a source")
    message = build_user_message(pub.to_payload("r1"))
    assert "A reviewer sent your previous result" in message and "add a source" in message
    s, d = run(s, JobResultReceived(res("b", 2)), ctx(config=FINAL))
    assert [r.attempt for r in of(d, RunReview)] == [2]
    s, d = run(s, verdict("b", 2, "rework", "still no source"), ctx(config=FINAL))
    assert s.jobs["b"].state is JobState.SUCCEEDED and not dispatches(d) and d.warnings
    # A stale verdict for attempt 1 is discarded.
    _, stale = run(s, verdict("b", 1, "fail"), ctx(config=FINAL))
    assert unchanged(stale)


def test_a_fail_fails_the_job_with_the_feedback() -> None:
    s, _ = awaiting_review()
    s, _ = run(s, verdict("b", 1, "fail", "off topic"), ctx(config=FINAL))
    assert s.jobs["b"].state is JobState.FAILED and s.jobs["b"].reason == f"{REVIEW_FAILED}: off topic"


def test_an_error_verdict_counts_as_a_pass_with_a_warning() -> None:
    s, _ = awaiting_review()
    s, d = run(s, ReviewVerdict("b", 1, "error", "review call failed"), ctx(config=FINAL))
    assert s.jobs["b"].state is JobState.SUCCEEDED and d.warnings and not d.updates.usage


def test_no_verdict_in_time_asks_again() -> None:
    s, _ = awaiting_review()
    due = next(t.due for t in s.timers if t.kind == TIMER_REVIEW)
    s, d = run(s, TimerFired(TIMER_REVIEW, "b", 1), ctx(now=due, config=FINAL))
    assert [r.attempt for r in of(d, RunReview)] == [1] and s.jobs["b"].state is JobState.DISPATCHED


def test_the_requests_policy_overrides_the_managers() -> None:
    s = dataclasses.replace(snap(make_plan(a=[]), {"a": JobState.DISPATCHED}), review="all")
    _, d = run(s, JobResultReceived(res("a")), ctx())
    assert of(d, RunReview)
    s = dataclasses.replace(s, review="off")
    s, d = run(s, JobResultReceived(res("a")), ctx(config=FINAL))
    assert s.jobs["a"].state is JobState.SUCCEEDED and not of(d, RunReview)


def test_review_tokens_count_against_the_budget_and_stop_a_rework() -> None:
    s, _ = awaiting_review()
    s = dataclasses.replace(s, budget=Budget(max_total_tokens=50))
    s, d = run(s, verdict("b", 1, "rework", "again", tokens=60), ctx(config=FINAL))
    assert not dispatches(d) and s.jobs["b"].state is JobState.SUCCEEDED
    assert sum(u.usage.total_tokens for u in s.usage if u.operation == "review") == 60


def test_a_budget_stop_accepts_a_result_waiting_for_review() -> None:
    s, _ = awaiting_review()
    s = dataclasses.replace(s, budget=Budget(max_total_tokens=1), usage=(usage(5),))
    s, _ = run(s, TimerFired(TIMER_REVIEW, "b", 1), ctx(now=1e9, config=FINAL))
    assert s.jobs["b"].state is JobState.SUCCEEDED and TimerKey(TIMER_REVIEW, "b", 1) not in s.timer_keys()


def test_resume_asks_for_every_pending_review() -> None:
    s, _ = awaiting_review()
    assert [(e.job_id, e.attempt) for e in resume(s, ()) if isinstance(e, RunReview)] == [("b", 1)]


# --------------------------------------------------------------------------- the store and the Gateway


async def test_review_usage_is_stored_only_with_its_marker(state_store: StateStore) -> None:
    rid, lease = await running_request(state_store)
    marker = TimerKey(TIMER_REVIEW, "a", 1)
    batch = TransitionBatch(results=[stored_result(rid, "a")], timers_add=[Timer(TIMER_REVIEW, "a", 1, 1e9)])
    assert (await state_store.apply_transition(lease, batch)).ok
    rec = usage(9).model_copy(update={"job_id": "a", "attempt": 1})
    for _ in range(2):  # the second removes nothing, so its usage is not counted again
        assert (await state_store.apply_transition(lease, TransitionBatch(timers_remove=[marker], usage=[rec]))).ok
    stored = await state_store.load_snapshot(rid, include_usage=True)
    assert stored is not None and [u.operation for u in stored.usage or ()] == ["review"]
    assert stored.usage_totals.total_tokens == 9
    with pytest.raises(ValueError, match="marker"):
        await state_store.apply_transition(lease, TransitionBatch(usage=[rec]))


async def test_the_request_field_is_stored_only_when_given(state_store: StateStore) -> None:
    given = await state_store.submit_request("p", ClientRequestSpec(fingerprint="f" * 16, review="final"))
    plain = await state_store.submit_request("p", ClientRequestSpec(fingerprint="f" * 16))
    assert given.request_id and plain.request_id
    assert (await state_store.load_snapshot(given.request_id)).review == "final"  # type: ignore[union-attr]
    assert (await state_store.load_snapshot(plain.request_id)).review is None  # type: ignore[union-attr]
    with pytest.raises(ValueError):
        ClientRequestSpec(fingerprint="f" * 16, review="sometimes")


def test_the_gateway_reads_the_review_field() -> None:
    assert [parse_review(v) for v in (None, "off", "final", "all")] == [None, "off", "final", "all"]
    for bad in ("x", 1, ["all"]):
        with pytest.raises(InvalidRequest):
            parse_review(bad)


def test_a_dispatch_without_feedback_has_no_key() -> None:
    job = JobDispatchPayload(request_id="r", job_id="j", attempt=1, instruction="x", required_capabilities=["c"])
    assert "review_feedback" not in job.model_dump_json() and "reviewer" not in build_user_message(job)


# --------------------------------------------------------------------------- the driver


async def test_the_driver_reviews_every_job_and_reworks_once(state_store: StateStore, fake_redis) -> None:
    replies = ['{"verdict": "rework", "feedback": "be precise"}', '{"verdict": "pass", "feedback": ""}',
               '{"verdict": "pass", "feedback": ""}']
    review_llm = FakeAdapter(replies)

    recorder = CountingRecorder()

    def with_reviewer(deps: DriverDeps) -> DriverDeps:
        return dataclasses.replace(deps, reviewer=Reviewer(LLMProvider(review_llm, PARAMS, retry_count=0)),
                                   metrics=ManagerMetrics(recorder))

    env = await make_env(state_store, fake_redis, machine_config=MachineConfig(review="all"), tweak=with_reviewer)
    rid, task = await env.submit_and_claim()
    assert await asyncio.wait_for(task, TIMEOUT) is DriverOutcome.COMPLETED
    assert len(review_llm.calls) == 3
    # das-quality Req 1.1: each verdict is counted under the Job's routing Capability.
    verdicts = [labels for name, labels in recorder.counted if name == "das_review_verdicts_total"]
    caps = {p.job_id: p.required_capabilities for p in (m.payload for m in env.worker.dispatches)}
    assert len(verdicts) == 3 and all(v["capability"] in {c for cs in caps.values() for c in cs} for v in verdicts)
    assert sorted(v["verdict"] for v in verdicts) == ["pass", "pass", "rework"]
    a_dispatches = [m.payload for m in env.worker.dispatches if m.payload.job_id == "a"]
    assert [(p.attempt, p.review_feedback) for p in a_dispatches] == [(1, None), (2, "be precise")]
    stored = await state_store.load_snapshot(rid, include_usage=True)
    assert stored is not None and sum(u.operation == "review" for u in stored.usage or ()) == 3
    # Console v2 Phase C (das-trace-debug Req 2.1): every applied verdict is stored, with its effect and the model.
    reviews = await state_store.load_reviews(rid)
    assert sorted((j, n, r.verdict, r.effect, r.model) for (j, n), r in reviews.items()) == [
        ("a", 1, "rework", "rework", "m-1"), ("a", 2, "pass", "succeeded", "m-1"), ("b", 1, "pass", "succeeded", "m-1"),
    ]
    # Req 4.1: the brief of the rework's dispatch says it carried the feedback.
    briefs = await state_store.load_briefs(rid)
    assert sorted((j, n, b.review_feedback) for (j, n), b in briefs.items()) == [
        ("a", 1, False), ("a", 2, True), ("b", 1, False),
    ]


async def test_without_a_reviewer_the_result_stands(state_store: StateStore, fake_redis) -> None:
    env = await make_env(state_store, fake_redis, machine_config=MachineConfig(review="final"))
    _, task = await env.submit_and_claim()
    assert await asyncio.wait_for(task, TIMEOUT) is DriverOutcome.COMPLETED
