"""Brief_Records and Handoff_Reports (Console v2 Phase C, das-trace-debug task 3; Req 4, 5, 7).

The driver notes the brief of every dispatch it publishes, and the write that records the Job Dispatched stores the
note. With ``worker.report_debug`` a Worker adds a Handoff_Report to its Job_Result; the Manager takes it out of the
result and stores it apart, only when the result itself is stored. The Gateway shows both in the Job detail."""

from __future__ import annotations

import asyncio
import json

import pytest

from das.codec.envelope import new_message
from das.codec.message_codec import MessageCodec
from das.config.schema import WorkerConfig
from das.config.storable import STORABLE
from das.llm.retry import LLMProvider
from das.manager.brief import job_brief
from das.manager.driver import DriverOutcome, brief_record
from das.manager.machine import JobResultReceived, PublishConfirmed, PublishDispatch
from das.models import JobRecord, JobState
from das.models.debug import BRIEF_RECORD_LIMIT, BriefRecord, HandoffDep, HandoffReport, JobDebugRecord
from das.models.plan import JobPlan, PlannedJob
from das.models.results import JobResultPayload, TokenUsage
from das.state import PURGE_DELETED, StateStore, TransitionBatch, keys
from das.tools.types import ToolCall
from das.worker.executor import JobExecutor
from tests.fakes.llm_adapter import FakeAdapter
from tests.unit.test_gateway_fleet import DEFAULT, OP, h
from tests.unit.test_handoffs import LIMIT, LONG, PARAMS, dispatch
from tests.unit.test_manager_driver import TIMEOUT, make_env
from tests.unit.test_manager_machine import ctx, make_plan, res, run, snap
from tests.unit.test_review_records import client_for
from tests.unit.test_state_phase2_dlq import failed_request
from tests.unit.test_state_store import PLAN, running_request
from tests.unit.test_state_store import result as stored_result
from tests.unit.test_worker_tools import ToolAdapter, turn

HANDOFF = HandoffReport(
    deps=[HandoffDep(job_id="a", bytes=2000, shown="summary", shown_bytes=11, reads=1)], request_reads=0
)


def brief(job_id: str = "a", attempt: int = 1, **over: object) -> BriefRecord:
    fields = {"role": "research", "now": "2027-01-01", "goal_chars": 5, **over}
    return BriefRecord(job_id=job_id, attempt=attempt, **fields)  # type: ignore[arg-type]


def with_handoff(result: JobResultPayload, report: HandoffReport = HANDOFF) -> JobResultPayload:
    return result.model_copy(update={"handoff": report})


# --------------------------------------------------------------------------- the brief record


def effect(**over: object) -> PublishDispatch:
    fields = {"job_id": "b", "attempt": 2, "routing_cap": "write", "instruction": "write",
              "required_capabilities": ("write",), "dependency_results": {}, **over}
    return PublishDispatch(**fields)  # type: ignore[arg-type]


def test_the_record_is_built_from_the_brief_that_was_sent() -> None:
    plan = JobPlan(jobs=[PlannedJob(job_id="a", instruction="x", capabilities=["c"]),
                         PlannedJob(job_id="b", instruction="y", capabilities=["write"], depends_on=["a"])])
    sent = job_brief("p" * 50, plan, "write", 1_798_761_600.0, "a", full_goal_chars=20)
    record = brief_record(effect(review_feedback="fix it", retry_after_truncation=True), sent)
    assert record is not None
    assert record.model_dump() == {
        "job_id": "b", "attempt": 2, "role": "write", "now": sent.now, "goal_chars": 20,
        "request_text_sent": True, "review_feedback": True, "retry_after_truncation": True,
    }
    assert brief_record(effect(), None) is None  # a dispatch without a brief (no plan)


def test_a_record_stays_small_whatever_the_role() -> None:
    sent = job_brief("p", make_plan(a=[]), "r" * 300, 0.0, "a")
    record = brief_record(effect(), sent)
    assert record is not None and len(record.role) == 64
    assert len(record.model_dump_json().encode()) <= BRIEF_RECORD_LIMIT  # Req 4.1


def test_the_dispatched_write_carries_the_record_once() -> None:
    s = snap(make_plan(a=[]), {"a": JobState.READY})
    s, d = run(s, PublishConfirmed("a", 1, brief()), ctx())
    assert s.jobs["a"].state is JobState.DISPATCHED and list(d.updates.briefs) == [brief()]
    _, again = run(s, PublishConfirmed("a", 1, brief()), ctx())  # a stale confirm notes nothing
    assert not again.updates.briefs


def test_a_record_of_another_attempt_is_not_noted() -> None:
    s = snap(make_plan(a=[]), {"a": JobState.READY})
    _, d = run(s, PublishConfirmed("a", 1, brief(attempt=2)), ctx())
    assert not d.updates.briefs


async def test_the_driver_stores_a_brief_for_every_dispatch(state_store: StateStore, fake_redis) -> None:
    env = await make_env(state_store, fake_redis)
    rid, task = await env.submit_and_claim("write a report")
    assert await asyncio.wait_for(task, TIMEOUT) is DriverOutcome.COMPLETED
    briefs = await state_store.load_briefs(rid)
    assert sorted(briefs) == [("a", 1), ("b", 1)]
    sent = {m.payload.job_id: m.payload for m in env.worker.dispatches}
    for job_id in ("a", "b"):
        record = briefs[(job_id, 1)]
        assert (record.role, record.now, record.goal_chars) == (sent[job_id].role, sent[job_id].now,
                                                                len(sent[job_id].goal or ""))
        assert not (record.request_text_sent or record.review_feedback or record.retry_after_truncation)


# --------------------------------------------------------------------------- the Manager takes the handoff out


def test_the_result_is_stored_without_the_handoff() -> None:
    """Req 5.2, 5.3: the stored result keeps its earlier shape; the report goes to its own record."""
    s = snap(make_plan(a=[], b=["a"]), {"a": JobState.SUCCEEDED, "b": JobState.DISPATCHED}, results=[res("a")])
    s, d = run(s, JobResultReceived(with_handoff(res("b"))), ctx())
    (stored,) = d.updates.results
    assert stored.handoff is None and stored == res("b")
    assert list(d.updates.debug) == [JobDebugRecord(job_id="b", attempt=1, handoff=HANDOFF)]
    assert s.results[("b", 1)].handoff is None
    _, dup = run(s, JobResultReceived(with_handoff(res("b"))), ctx())  # a duplicate result notes nothing
    assert not dup.updates.debug


def test_a_result_without_a_handoff_notes_nothing() -> None:
    s = snap(make_plan(a=[]), {"a": JobState.DISPATCHED})
    _, d = run(s, JobResultReceived(res("a")), ctx())
    assert not d.updates.debug


# --------------------------------------------------------------------------- the store


async def test_records_are_written_once(state_store: StateStore) -> None:
    rid, lease = await running_request(state_store)
    first = TransitionBatch(
        results=[stored_result(rid, "a")], briefs=[brief()],
        debug=[JobDebugRecord(job_id="a", attempt=1, handoff=HANDOFF)],
    )
    assert (await state_store.apply_transition(lease, first)).ok
    # The same result again is a duplicate: its report is not stored; a second brief keeps the first (HSETNX).
    other = HandoffReport(request_reads=3)
    again = TransitionBatch(
        results=[stored_result(rid, "a", content="changed")], briefs=[brief(goal_chars=9)],
        debug=[JobDebugRecord(job_id="a", attempt=1, handoff=other)],
    )
    assert (await state_store.apply_transition(lease, again)).ok
    assert (await state_store.load_briefs(rid)) == {("a", 1): brief()}
    assert (await state_store.load_debug(rid)) == {("a", 1): JobDebugRecord(job_id="a", attempt=1, handoff=HANDOFF)}


async def test_a_report_needs_its_result_in_the_batch(state_store: StateStore) -> None:
    _, lease = await running_request(state_store)
    with pytest.raises(ValueError, match="no Job_Result"):
        await state_store.apply_transition(lease, TransitionBatch(debug=[JobDebugRecord(job_id="a", attempt=1)]))


async def test_a_request_without_records_reads_as_none(state_store: StateStore) -> None:
    rid, _ = await running_request(state_store)
    assert await state_store.load_briefs(rid) == {} and await state_store.load_debug(rid) == {}


async def test_the_records_go_with_the_request(fake_redis_time, state_store: StateStore) -> None:
    """Req 2.5: retention and delete remove the hashes with the Request."""
    r = state_store.client
    rid = await failed_request(state_store)
    await r.hset(keys.briefs(rid), "a:1", brief().model_dump_json())
    await r.hset(keys.debug(rid), "a:1", "{}")
    fake_redis_time.set_ms(10**13)
    assert await state_store.purge_request(rid, 0) == PURGE_DELETED
    assert await r.exists(keys.briefs(rid), keys.debug(rid)) == 0

    rid2, _ = await running_request(state_store)
    await r.hset(keys.briefs(rid2), "a:1", brief().model_dump_json())
    await r.hset(keys.debug(rid2), "a:1", "{}")
    await state_store.delete_request(rid2)
    assert await r.exists(keys.briefs(rid2), keys.debug(rid2)) == 0


async def test_stored_results_keep_their_shape(state_store: StateStore) -> None:
    """Req 7.3: a Manager of an earlier version reads the stored result with its strict model."""
    rid, lease = await running_request(state_store)
    batch = TransitionBatch(results=[stored_result(rid, "a")],
                            debug=[JobDebugRecord(job_id="a", attempt=1, handoff=HANDOFF)])
    assert (await state_store.apply_transition(lease, batch)).ok
    raw = json.loads(await state_store.client.hget(keys.results(rid), keys.result_field("a", 1)))
    assert "handoff" not in raw and set(raw) == set(json.loads(stored_result(rid, "a").model_dump_json()))


# --------------------------------------------------------------------------- the Worker


async def test_without_report_debug_the_result_has_no_handoff() -> None:
    executor = JobExecutor(LLMProvider(FakeAdapter(["done"]), PARAMS, retry_count=0), "w", handoff_bytes=LIMIT)
    result = await executor.execute(dispatch({"a": LONG}), asyncio.Event())
    assert result.handoff is None
    assert b"handoff" not in MessageCodec().encode(new_message(result, correlation_id="r"))  # Phase 8 bytes


async def test_the_report_says_how_each_dependency_was_shown() -> None:
    executor = JobExecutor(LLMProvider(FakeAdapter(["done"]), PARAMS, retry_count=0), "w", handoff_bytes=LIMIT,
                           report_debug=True)
    result = await executor.execute(dispatch({"a": LONG, "c": "short", "d": LONG}, {"d": "In short."}),
                                    asyncio.Event())
    assert result.handoff == HandoffReport(deps=[
        HandoffDep(job_id="a", bytes=2000, shown="head", shown_bytes=LIMIT, reads=0),
        HandoffDep(job_id="c", bytes=5, shown="full", shown_bytes=5, reads=0),
        HandoffDep(job_id="d", bytes=2000, shown="summary", shown_bytes=9, reads=0),
    ])
    text = result.handoff.model_dump_json() if result.handoff else ""
    assert "word" not in text and "In short" not in text  # Req 5.5: sizes, never text


async def test_the_report_counts_the_pages_read() -> None:
    adapter = ToolAdapter(
        turn("", ToolCall("c1", "read_result", {"job_id": "a"})),
        turn("", ToolCall("c2", "read_result", {"job_id": "a", "offset": 4000}),
             ToolCall("c3", "read_result", {"job_id": "nope"})),
        turn("used it"),
    )
    executor = JobExecutor(LLMProvider(adapter, PARAMS, retry_count=0), "w", handoff_bytes=LIMIT, report_debug=True)
    result = await executor.execute(dispatch({"a": LONG}, {"a": "Long words."}), asyncio.Event())
    assert result.status == "Succeeded" and result.handoff is not None
    assert [(d.job_id, d.reads) for d in result.handoff.deps] == [("a", 2)]  # a refused call is not a read


async def test_a_job_without_dependencies_or_that_never_started_has_no_report() -> None:
    executor = JobExecutor(LLMProvider(FakeAdapter(["done"]), PARAMS, retry_count=0), "w", report_debug=True)
    assert (await executor.execute(dispatch({}), asyncio.Event())).handoff is None
    cancelled = asyncio.Event()
    cancelled.set()
    assert (await executor.execute(dispatch({"a": "x"}), cancelled)).handoff is None


def test_report_debug_is_on_by_default_and_hot() -> None:
    """Decision D1 (2027-01-01): on by default; changed with the Config_Store without a restart."""
    assert WorkerConfig(capabilities=["llm"]).report_debug is True
    assert STORABLE["worker.report_debug"] == "hot"
    executor = JobExecutor(LLMProvider(FakeAdapter([]), PARAMS, retry_count=0), "w")
    executor.retune(job_timeout=30, handoff_bytes=None, report_debug=True)
    assert executor.report_debug is True
    executor.retune(job_timeout=30, handoff_bytes=None)  # a caller that does not know the field keeps it
    assert executor.report_debug is True


def test_a_result_with_a_handoff_round_trips() -> None:
    codec = MessageCodec()
    plain = JobResultPayload(request_id="r", job_id="j", attempt=1, worker_id="w", status="Succeeded", content="c",
                             usage=TokenUsage.zero(), duration_ms=0)
    reported = with_handoff(plain)
    assert codec.decode(codec.encode(new_message(reported, correlation_id="r"))).payload == reported
    assert reported.without_debug() == plain and plain.without_debug() is plain


# --------------------------------------------------------------------------- the Gateway


async def test_the_job_detail_shows_the_brief_and_the_handoff(state_store: StateStore, fake_redis) -> None:
    rid, lease = await running_request(state_store)
    dispatched = JobRecord(job=PLAN.jobs[1], state=JobState.DISPATCHED, attempt=1, review_feedback="cite it")
    batch = TransitionBatch(
        jobs={"b": dispatched},
        results=[stored_result(rid, "b")],
        briefs=[brief("b", goal_chars=3, review_feedback=True, role="summarize")],
        debug=[JobDebugRecord(job_id="b", attempt=1, handoff=HANDOFF)],
    )
    assert (await state_store.apply_transition(lease, batch)).ok
    async with client_for(state_store, fake_redis) as c:
        tenant = (await c.get(f"/v1/requests/{rid}?detail=true", headers=h(DEFAULT))).json()
        plain = (await c.get(f"/v1/requests/{rid}", headers=h(OP))).json()
    jobs = {j["job_id"]: j for j in tenant["jobs"]}
    assert jobs["b"]["brief"] == {
        "role": "summarize", "now": "2027-01-01", "goal": "hel", "goal_chars": 3, "goal_cut": True,
        "request_text_sent": False, "done_when": None, "requirements": None, "review_feedback": "cite it",
        "retry_after_truncation": False,
    }
    assert jobs["b"]["handoff"] == HANDOFF.model_dump(mode="json")
    assert jobs["a"]["brief"] is None and jobs["a"]["handoff"] is None  # not dispatched, no report (Req 4.2, 5.4)
    assert all("brief" not in j and "handoff" not in j for j in plain["jobs"])  # only with ?detail=true


def test_stored_json_reads_back() -> None:
    """The script stores what the store encoded; the models read it."""
    raw = json.dumps({"job_id": "a", "attempt": 1, "role": "r", "now": "2027-01-01", "goal_chars": 0,
                      "request_text_sent": False, "review_feedback": False, "retry_after_truncation": False})
    assert BriefRecord.model_validate_json(raw).goal_chars == 0
    assert JobDebugRecord.model_validate_json('{"job_id": "a", "attempt": 1}').handoff is None
