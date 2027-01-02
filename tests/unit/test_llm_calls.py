"""LLM_Call_Summaries (Console v2 Phase C, das-trace-debug task 4; Req 6, 8.3, 8.5).

The provider notes every call it finishes in the LLMCallLog of its context; a Worker with ``worker.report_debug`` sends
the notes of an attempt with its Job_Result; the Manager stores them with the Handoff_Report, refusing a record that is
too large; the Gateway lists them with the Manager's own calls and prices them with the Price_Table."""

from __future__ import annotations

import asyncio
from decimal import Decimal

import pytest
import httpx
from structlog.testing import capture_logs

from das.gateway.app import create_app
from das.llm.base import ChatMessage
from das.llm.calls import LLMCallNote, noting_calls
from das.llm.errors import PermanentLLMError, TransientLLMError
from das.llm.retry import LLMProvider
from das.manager.machine import TIMER_REVIEW, JobResultReceived
from das.models import JobRecord, JobState, TokenUsage
from das.models.debug import JOB_DEBUG_RECORD_LIMIT, LLM_CALLS_LIMIT, JobDebugRecord, LLMCallSummary
from das.models.results import JobResultPayload
from das.models.usage import UsageRecord
from das.ops.cost import PriceEntry, PriceTable, call_cost
from das.registry import AgentRegistry
from das.state import StateStore, Timer, TimerKey, TransitionBatch, keys
from das.tools.types import ToolCall
from das.worker.debug import JobDebugRecorder
from das.worker.executor import JobExecutor
from tests.fakes.llm_adapter import HANG, FakeAdapter, completion
from tests.unit.test_gateway_fleet import DEFAULT, OP, TENANTS, h
from tests.unit.test_handoffs import PARAMS, dispatch
from tests.unit.test_manager_machine import ctx, make_plan, res, run, snap
from tests.unit.test_state_store import PLAN, running_request
from tests.unit.test_state_store import result as stored_result
from tests.unit.test_worker_tools import ToolAdapter, calc, registry, turn

SECRET = "sk-live-0123456789abcdef"


class Log:
    def __init__(self) -> None:
        self.notes: list[tuple[str, LLMCallNote]] = []

    def note_llm_call(self, provider: str, note: LLMCallNote) -> None:
        self.notes.append((provider, note))


async def no_sleep(_: float) -> None:
    return None


def provider(adapter, **over) -> LLMProvider:
    return LLMProvider(adapter, PARAMS, retry_count=over.pop("retry_count", 2), sleep=no_sleep, **over)


def summary(n: int = 0, **over: object) -> LLMCallSummary:
    fields = {"kind": "completion", "model": "m", "duration_ms": 5, "input_tokens": 100, "output_tokens": 10,
              "outcome": "success", **over}
    return LLMCallSummary(**fields)  # type: ignore[arg-type]


# --------------------------------------------------------------------------- the provider


async def test_each_call_is_noted_once_with_its_retries() -> None:
    log = Log()
    adapter = FakeAdapter([TransientLLMError("busy"), completion("ok", 12, 3)])
    with noting_calls(log):
        await provider(adapter).complete("s", [_user()], operation="job")
    ((name, note),) = log.notes
    assert name == "fake"
    assert (note.kind, note.model, note.fallback, note.retries) == ("completion", "m", False, 1)
    assert note.outcome == "success"
    assert (note.input_tokens, note.output_tokens, note.tool_calls) == (12, 3, 0)


async def test_a_fallback_is_one_call_on_the_fallback_model() -> None:
    log = Log()
    adapter = FakeAdapter([PermanentLLMError("gone"), completion("ok")])
    with noting_calls(log):
        await provider(adapter, fallback_model="m-2").complete("s", [_user()], operation="job")
    ((_, note),) = log.notes
    assert (note.model, note.fallback, note.outcome) == ("m-2", True, "success")


async def test_a_failed_call_is_noted_without_its_message() -> None:
    log = Log()
    adapter = FakeAdapter([PermanentLLMError(f"bad key {SECRET}")])
    with noting_calls(log), pytest.raises(Exception):
        await provider(adapter).complete("s", [_user()], operation="job")
    ((_, note),) = log.notes
    assert (note.outcome, note.input_tokens) == ("non_transient_error", 0)
    assert SECRET not in repr(note)  # Req 6.6


async def test_without_a_log_nothing_is_noted_and_a_cancelled_call_is_never_noted() -> None:
    await provider(FakeAdapter([completion()])).complete("s", [_user()], operation="job")  # no log: no error
    log = Log()
    with noting_calls(log):
        call = asyncio.create_task(provider(FakeAdapter([HANG])).complete("s", [_user()], operation="job"))
        await asyncio.sleep(0)
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    assert log.notes == []


def _user() -> ChatMessage:
    return ChatMessage(role="user", content="hi")


# --------------------------------------------------------------------------- the Worker


async def test_the_result_lists_the_calls_of_the_attempt() -> None:
    adapter = ToolAdapter(turn("", calc(), tokens=7), turn("5", tokens=9))
    executor = JobExecutor(provider(adapter), "w", report_debug=True, tools=registry())
    job = dispatch({}).model_copy(update={"required_capabilities": ["tool-calculator"]})
    result = await executor.execute(job, asyncio.Event())
    assert result.status == "Succeeded" and result.provider == "fake"
    assert [(c.kind, c.tool_calls, c.input_tokens) for c in result.llm_calls or []] == [
        ("tool_round", 1, 7), ("tool_round", 0, 9),
    ]
    assert result.llm_calls_dropped == 0


async def test_a_correction_is_its_own_kind() -> None:
    adapter = FakeAdapter(["not json", '{"a": 1}'])
    executor = JobExecutor(provider(adapter), "w", report_debug=True)
    job = dispatch({}, schema={"type": "object"})
    result = await executor.execute(job, asyncio.Event())
    assert [c.kind for c in result.llm_calls or []] == ["completion", "correction"]


async def test_past_the_cap_calls_are_only_counted() -> None:
    recorder = JobDebugRecorder()
    note = LLMCallNote("completion", "m", False, 1, 1, 1, 0, "success", 0)
    for _ in range(LLM_CALLS_LIMIT + 3):
        recorder.note_llm_call("fake", note)
    assert len(recorder.llm_calls() or []) == LLM_CALLS_LIMIT and recorder.llm_calls_dropped == 3


async def test_without_report_debug_nothing_is_sent() -> None:
    result = await JobExecutor(provider(FakeAdapter(["ok"])), "w").execute(dispatch({}), asyncio.Event())
    assert (result.provider, result.llm_calls, result.llm_calls_dropped) == (None, None, 0)
    assert "llm_calls" not in result.model_dump_json() and "provider" not in result.model_dump_json()


# --------------------------------------------------------------------------- the Manager


def reported(result: JobResultPayload, calls: list[LLMCallSummary], dropped: int = 0) -> JobResultPayload:
    return result.model_copy(update={"provider": "fake", "llm_calls": calls, "llm_calls_dropped": dropped})


def test_the_manager_stores_the_calls_apart() -> None:
    s = snap(make_plan(a=[]), {"a": JobState.DISPATCHED})
    _, d = run(s, JobResultReceived(reported(res("a"), [summary()], 2)), ctx())
    (stored,) = d.updates.results
    assert stored == res("a")
    assert list(d.updates.debug) == [JobDebugRecord(job_id="a", attempt=1, provider="fake", llm_calls=[summary()],
                                                    llm_calls_dropped=2)]


def test_a_record_too_large_is_refused_and_the_job_goes_on() -> None:
    """Req 8.5: nothing stored, named without its content or the Job_ID; the result is applied as usual."""
    s = snap(make_plan(a=[]), {"a": JobState.DISPATCHED})
    too_many = [summary() for _ in range(LLM_CALLS_LIMIT + 1)]
    s2, d = run(s, JobResultReceived(reported(res("a"), too_many)), ctx())
    assert not d.updates.debug and s2.jobs["a"].state is JobState.SUCCEEDED
    assert d.warnings == ("a debug record was not stored: 33 llm calls, over 32",)  # no Job_ID, no content
    big = [summary(model="x" * 128) for _ in range(LLM_CALLS_LIMIT)]
    assert len(JobDebugRecord(job_id="a", attempt=1, llm_calls=big).model_dump_json()) > JOB_DEBUG_RECORD_LIMIT
    _, d = run(s, JobResultReceived(reported(res("a"), big)), ctx())
    assert not d.updates.debug and "bytes" in d.warnings[0]


# --------------------------------------------------------------------------- the Gateway


TABLE = PriceTable(models=[PriceEntry(provider="fake", model="m", input_per_million=Decimal(2),
                                      output_per_million=Decimal(10)),
                           PriceEntry(provider="fake", model="m-1", input_per_million=Decimal(1),
                                      output_per_million=Decimal(1))])


def test_a_call_is_priced_like_a_usage_record() -> None:
    assert call_cost(TABLE, "fake", "m", 1_000_000, 100_000) == Decimal(3)
    assert call_cost(TABLE, "fake", "other", 1, 1) is None and call_cost(None, "fake", "m", 1, 1) is None


async def test_the_job_detail_lists_the_worker_and_manager_calls(state_store: StateStore, fake_redis) -> None:
    rid, lease = await running_request(state_store)
    review_usage = UsageRecord(operation="review", provider="fake", model="m-1", job_id="a", attempt=1,
                               usage=TokenUsage(input_tokens=1000, output_tokens=0, total_tokens=1000))
    batch = TransitionBatch(
        results=[stored_result(rid, "a")], timers_add=[Timer(TIMER_REVIEW, "a", 1, 1e9)],
        debug=[JobDebugRecord(job_id="a", attempt=1, provider="fake", llm_calls=[summary(), summary(retries=1)],
                              llm_calls_dropped=1)],
    )
    assert (await state_store.apply_transition(lease, batch)).ok
    done = JobRecord(job=PLAN.jobs[0], state=JobState.SUCCEEDED, attempt=1, worker_id="w1")
    reviewed = TransitionBatch(jobs={"a": done}, timers_remove=[TimerKey(TIMER_REVIEW, "a", 1)], usage=[review_usage])
    assert (await state_store.apply_transition(lease, reviewed)).ok
    app = create_app(state_store, AgentRegistry(fake_redis), None, [DEFAULT], 1000, admin_api_keys=[OP],
                     tenants=TENANTS, price_table=TABLE)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gw") as c:
        op = (await c.get(f"/v1/requests/{rid}?detail=true", headers=h(OP))).json()
        tenant = (await c.get(f"/v1/requests/{rid}?detail=true", headers=h(DEFAULT))).json()
    a = {j["job_id"]: j for j in op["jobs"]}["a"]
    assert [(c["kind"], c["model"], c["cost"]) for c in a["llm_calls"]] == [
        ("completion", "m", "0.000300"), ("completion", "m", "0.000300"), ("review", "m-1", "0.001000"),
    ]
    assert a["llm_calls"][2]["duration_ms"] is None and a["llm_calls"][1]["retries"] == 1
    assert a["llm_totals"] == {"calls": 3, "input_tokens": 1200, "output_tokens": 20, "duration_ms": 10,
                               "cost": "0.001600"}
    assert a["llm_calls_dropped"] == 1
    tenant_a = {j["job_id"]: j for j in tenant["jobs"]}["a"]
    assert tenant_a["llm_calls"][2]["model"] is None  # the review model is for Operators (Req 8.1)
    b = {j["job_id"]: j for j in op["jobs"]}["b"]
    assert b["llm_calls"] == [] and b["llm_totals"]["cost"] is None and b["llm_calls_dropped"] == 0


# --------------------------------------------------------------------------- redaction


async def test_no_secret_reaches_the_report_the_store_or_a_log(state_store: StateStore) -> None:
    """Req 6.6, 8.3: a prompt, a reply, a tool argument and an error message carry a known secret; none of it reaches
    the Job_Result's debug fields, the stored record or a log line."""
    adapter = ToolAdapter(turn("", ToolCall("c1", "calculator", {"expression": f"1+1 # {SECRET}"}), tokens=4),
                          turn(f"answer {SECRET}", tokens=5))
    executor = JobExecutor(provider(adapter), "w", report_debug=True, tools=registry(), handoff_bytes=1024)
    job = dispatch({"a": f"dependency {SECRET} " * 200}, {"a": f"summary {SECRET}"}).model_copy(
        update={"required_capabilities": ["tool-calculator"], "instruction": f"use {SECRET}", "request_id": "r"})
    with capture_logs() as logs:
        result = await executor.execute(job, asyncio.Event())
        rid, lease = await running_request(state_store)
        payload = result.model_copy(update={"request_id": rid, "job_id": "b"})
        s = snap(make_plan(a=[], b=["a"]), {"a": JobState.SUCCEEDED, "b": JobState.DISPATCHED}, results=[res("a")])
        _, d = run(s, JobResultReceived(payload.model_copy(update={"request_id": s.request_id})), ctx())
        batch = TransitionBatch(results=[stored_result(rid, "b")],
                                debug=[r.model_copy(update={"job_id": "b"}) for r in d.updates.debug])
        assert (await state_store.apply_transition(lease, batch)).ok
    assert result.content.startswith("answer")  # the secret is in the result itself, where it belongs
    report = payload.model_copy(update={"content": "", "summary": None}).model_dump_json()
    assert SECRET not in report and result.llm_calls and result.handoff
    stored = await state_store.client.hgetall(keys.debug(rid))
    assert stored and all(SECRET not in v for v in stored.values())
    assert all(SECRET not in repr(entry) for entry in logs)
