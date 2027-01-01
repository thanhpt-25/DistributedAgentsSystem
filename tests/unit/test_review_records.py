"""Review_Records and the ``job.reviewed`` event (Console v2 Phase C, das-trace-debug task 2; Req 2, 3, 7.3, 8.1).

The reducer notes every verdict it applies; ``apply_transition`` stores the note and appends the event only when the
same write removes the attempt's review marker, and appends the event before the transition the verdict causes."""

from __future__ import annotations

import dataclasses
import json
from datetime import UTC, datetime

import httpx
import pytest

from das.client.budget import Budget
from das.client.events import EVENT_TYPES, reviewed_event_data
from das.gateway.app import create_app
from das.manager.machine import TIMER_REVIEW, JobResultReceived, ReviewVerdict, TimerFired
from das.models import JobRecord, JobState
from das.models.review import ReviewRecord
from das.registry import AgentRegistry
from das.state import PURGE_DELETED, StateStore, Timer, TimerKey, TransitionBatch, keys
from tests.unit.test_gateway_fleet import DEFAULT, OP, TENANTS, h
from tests.unit.test_manager_machine import ctx, make_plan, res, run, snap
from tests.unit.test_reviewer import FINAL, awaiting_review, usage, verdict
from tests.unit.test_state_phase2_dlq import failed_request
from tests.unit.test_state_phase4_events import events
from tests.unit.test_state_store import PLAN, running_request
from tests.unit.test_state_store import result as stored_result

# --------------------------------------------------------------------------- the reducer


def test_a_pass_is_noted_once_with_the_model_of_the_review_call() -> None:
    s, _ = awaiting_review()
    s, d = run(s, verdict("b", 1, "pass"), ctx(config=FINAL))
    (note,) = d.updates.reviews
    assert (note.job_id, note.attempt, note.verdict, note.effect, note.model) == ("b", 1, "pass", "succeeded", "m-1")
    assert note.at is None  # the script sets the time
    _, again = run(s, verdict("b", 1, "pass"), ctx(config=FINAL))  # a duplicate verdict notes nothing (Req 2.2)
    assert not again.updates.reviews


def test_a_rework_then_a_second_rework_that_counts_as_a_pass() -> None:
    s, _ = awaiting_review()
    s, d = run(s, verdict("b", 1, "rework", "add a source"), ctx(config=FINAL))
    assert [(n.verdict, n.effect, n.feedback) for n in d.updates.reviews] == [("rework", "rework", "add a source")]
    s, _ = run(s, JobResultReceived(res("b", 2)), ctx(config=FINAL))
    s, d = run(s, verdict("b", 2, "rework", "still no source"), ctx(config=FINAL))
    assert [(n.attempt, n.verdict, n.effect) for n in d.updates.reviews] == [(2, "rework", "succeeded")]


def test_a_fail_is_noted_as_failed() -> None:
    s, _ = awaiting_review()
    _, d = run(s, verdict("b", 1, "fail", "off topic"), ctx(config=FINAL))
    assert [(n.verdict, n.effect, n.feedback) for n in d.updates.reviews] == [("fail", "failed", "off topic")]


def test_an_error_verdict_without_a_completion_has_no_model() -> None:
    s, _ = awaiting_review()
    _, d = run(s, ReviewVerdict("b", 1, "error", "review call failed"), ctx(config=FINAL))
    assert [(n.verdict, n.effect, n.model) for n in d.updates.reviews] == [("error", "succeeded", None)]


def test_a_budget_stop_notes_nothing() -> None:
    """Req 2.3: the result is accepted without a review, so there is no Review_Record."""
    s, _ = awaiting_review()
    s = dataclasses.replace(s, budget=Budget(max_total_tokens=1), usage=(usage(5),))
    s, d = run(s, TimerFired(TIMER_REVIEW, "b", 1), ctx(now=1e9, config=FINAL))
    assert s.jobs["b"].state is JobState.SUCCEEDED and not d.updates.reviews


def test_a_request_without_review_notes_nothing() -> None:
    s = snap(make_plan(a=[]), {"a": JobState.DISPATCHED})
    _, d = run(s, JobResultReceived(res("a")), ctx())
    assert not d.updates.reviews


# --------------------------------------------------------------------------- the store


def review(job_id: str = "a", attempt: int = 1, **over: object) -> ReviewRecord:
    fields = {"verdict": "pass", "effect": "succeeded", "feedback": "fine", "model": "m-1", **over}
    return ReviewRecord(job_id=job_id, attempt=attempt, **fields)  # type: ignore[arg-type]


async def awaiting_marker(store: StateStore):
    """Job ``a`` delivered attempt 1 and waits for its verdict; the marker is stored."""
    rid, lease = await running_request(store)
    batch = TransitionBatch(results=[stored_result(rid, "a")], timers_add=[Timer(TIMER_REVIEW, "a", 1, 1e9)])
    assert (await store.apply_transition(lease, batch)).ok
    return rid, lease


def succeeded(rid: str) -> JobRecord:
    return JobRecord(job=PLAN.jobs[0], state=JobState.SUCCEEDED, attempt=1, worker_id="w1")


async def test_the_record_and_its_event_are_written_once_with_the_marker(state_store: StateStore) -> None:
    rid, lease = await awaiting_marker(state_store)
    marker = TimerKey(TIMER_REVIEW, "a", 1)
    batch = TransitionBatch(jobs={"a": succeeded(rid)}, timers_remove=[marker], reviews=[review()])
    assert (await state_store.apply_transition(lease, batch)).ok
    # A second write removes nothing, so it stores nothing and appends no event (Req 2.2).
    again = TransitionBatch(timers_remove=[marker], reviews=[review(feedback="changed")])
    assert (await state_store.apply_transition(lease, again)).ok

    stored = await state_store.load_reviews(rid)
    assert list(stored) == [("a", 1)] and stored[("a", 1)].feedback == "fine" and stored[("a", 1)].at is not None
    evs = [(t, d) for _, t, d in await events(state_store, rid)]
    reviewed = [d for t, d in evs if t == "job.reviewed"]
    assert reviewed == [reviewed_event_data(stored[("a", 1)])]  # the shape das.client.events documents
    assert "feedback" not in reviewed[0]  # Req 3.3
    # Req 3.2: the verdict's event comes before the transition it causes.
    kinds = [(t, d.get("to")) for t, d in evs if t in ("job.reviewed", "job.transition")]
    assert kinds[-2:] == [("job.reviewed", None), ("job.transition", "Succeeded")]
    # The Live feed gets it too, through the same append_event.
    global_types = [f["type"] for _, f in await state_store.client.xrange(keys.EVENTS_GLOBAL)]
    assert "job.reviewed" in global_types


async def test_a_record_needs_its_marker_and_no_time(state_store: StateStore) -> None:
    _, lease = await awaiting_marker(state_store)
    with pytest.raises(ValueError, match="marker"):
        await state_store.apply_transition(lease, TransitionBatch(reviews=[review()]))
    stamped = review().model_copy(update={"at": datetime(2027, 1, 1, tzinfo=UTC)})
    marker = TimerKey(TIMER_REVIEW, "a", 1)
    with pytest.raises(ValueError, match="time"):
        await state_store.apply_transition(lease, TransitionBatch(timers_remove=[marker], reviews=[stamped]))


async def test_a_request_without_reviews_reads_as_none(state_store: StateStore) -> None:
    rid, _ = await running_request(state_store)
    assert await state_store.load_reviews(rid) == {}


async def test_reviews_go_with_the_request(fake_redis_time, state_store: StateStore) -> None:
    """Req 2.5: retention and delete remove the hash with the Request."""
    rid = await failed_request(state_store)
    r = state_store.client
    await r.hset(keys.reviews(rid), "a:1", review().model_dump_json())
    fake_redis_time.set_ms(10**13)
    assert await state_store.purge_request(rid, 0) == PURGE_DELETED
    assert await r.exists(keys.reviews(rid)) == 0

    rid2, _ = await running_request(state_store)
    await r.hset(keys.reviews(rid2), "a:1", review().model_dump_json())
    await state_store.delete_request(rid2)
    assert await r.exists(keys.reviews(rid2)) == 0


def test_the_event_type_is_listed() -> None:
    assert "job.reviewed" in EVENT_TYPES


# --------------------------------------------------------------------------- the Gateway


def client_for(store: StateStore, redis) -> httpx.AsyncClient:
    app = create_app(store, AgentRegistry(redis), None, [DEFAULT], 1000, admin_api_keys=[OP], tenants=TENANTS)
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gw")


async def test_the_job_detail_lists_reviews_and_only_an_operator_sees_the_model(
    state_store: StateStore, fake_redis
) -> None:
    rid, lease = await awaiting_marker(state_store)
    batch = TransitionBatch(
        jobs={"a": succeeded(rid)}, timers_remove=[TimerKey(TIMER_REVIEW, "a", 1)], reviews=[review()]
    )
    assert (await state_store.apply_transition(lease, batch)).ok
    async with client_for(state_store, fake_redis) as c:
        operator = (await c.get(f"/v1/requests/{rid}?detail=true", headers=h(OP))).json()
        tenant = (await c.get(f"/v1/requests/{rid}?detail=true", headers=h(DEFAULT))).json()
        plain = (await c.get(f"/v1/requests/{rid}", headers=h(OP))).json()
    jobs = {j["job_id"]: j for j in operator["jobs"]}
    (seen,) = jobs["a"]["reviews"]
    assert {k: seen[k] for k in ("attempt", "verdict", "effect", "feedback", "model")} == {
        "attempt": 1, "verdict": "pass", "effect": "succeeded", "feedback": "fine", "model": "m-1",
    }
    assert seen["at"] and "job_id" not in seen
    assert jobs["b"]["reviews"] == []  # never reviewed (Req 2.4)
    (tenant_seen,) = {j["job_id"]: j for j in tenant["jobs"]}["a"]["reviews"]
    assert "model" not in tenant_seen  # Req 8.1
    assert all("reviews" not in j for j in plain["jobs"])  # only with ?detail=true


def test_stored_json_reads_back() -> None:
    """The script re-encodes the record with cjson; the model reads what it writes."""
    raw = json.dumps({"job_id": "a", "attempt": 1, "verdict": "rework", "effect": "rework", "feedback": "x",
                      "model": None, "at": "2027-01-01T00:00:00.000Z"})
    assert ReviewRecord.model_validate_json(raw).effect == "rework"


async def test_stored_jobs_and_results_keep_their_shape(state_store: StateStore) -> None:
    """Req 7.3: the verdict lives only in the new hash, so the Job and result records an earlier Manager reads, with
    its strict models, are the ones it wrote."""
    rid, lease = await awaiting_marker(state_store)
    batch = TransitionBatch(
        jobs={"a": succeeded(rid)}, timers_remove=[TimerKey(TIMER_REVIEW, "a", 1)], reviews=[review()]
    )
    assert (await state_store.apply_transition(lease, batch)).ok
    r = state_store.client
    job = json.loads(await r.hget(keys.jobs(rid), "a"))
    result = json.loads(await r.hget(keys.results(rid), keys.result_field("a", 1)))
    assert set(job) == set(succeeded(rid).model_dump()) - {"attempt_limit", "review_feedback"}
    assert set(result) == set(json.loads(stored_result(rid, "a").model_dump_json()))
    assert (await state_store.load_snapshot(rid)) is not None
