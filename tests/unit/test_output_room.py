"""Output room (das-agent-collaboration P2.0; Phase 8 Req 9.1 to 9.3): the sample configs leave the schema default of
4096 output tokens, and the retry of an attempt cut off at the limit runs with twice the Worker's limit."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from das.codec.envelope import new_message
from das.codec.message_codec import MessageCodec
from das.config.schema import MAX_OUTPUT_TOKENS, LLMConfig
from das.llm.base import ModelParams
from das.llm.retry import LLMProvider
from das.manager.machine import TIMER_RETRY, JobResultReceived, ScheduleTimer, TimerFired
from das.models import JobState
from das.models.results import OUTPUT_TRUNCATED, JobDispatchPayload
from das.worker.executor import JobExecutor
from tests.fakes.llm_adapter import FakeAdapter, completion
from tests.unit.test_manager_machine import ctx, dispatches, make_plan, of, res, run, snap

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("role", ["worker", "manager"])
def test_the_sample_configs_use_the_schema_default(role: str) -> None:
    data = yaml.safe_load((ROOT / "deploy" / "config" / f"{role}.yaml").read_text())
    assert data["llm"]["max_output_tokens"] == LLMConfig.model_fields["max_output_tokens"].default == 4096


def test_the_limit_has_a_maximum() -> None:
    LLMConfig(provider="openai", model="m", max_output_tokens=MAX_OUTPUT_TOKENS)
    with pytest.raises(ValidationError):
        LLMConfig(provider="openai", model="m", max_output_tokens=MAX_OUTPUT_TOKENS + 1)


# --------------------------------------------------------------------------- the Manager sets the flag


def test_only_the_retry_of_a_truncated_attempt_carries_the_flag() -> None:
    plan = make_plan(a=[], b=[])
    s = snap(plan, {"a": JobState.DISPATCHED, "b": JobState.DISPATCHED})
    s, d = run(s, JobResultReceived(res("a", 1, "Failed", f"{OUTPUT_TRUNCATED}: cut (max_output_tokens=4096)")), ctx())
    s, d2 = run(s, JobResultReceived(res("b", 1, "Failed", "LLM call failed")), ctx())
    due = {t.job_id: t.at for t in (*of(d, ScheduleTimer), *of(d2, ScheduleTimer))}
    s, d = run(s, TimerFired(TIMER_RETRY, "a", 1), ctx(now=due["a"]))
    (a2,) = dispatches(d)
    assert a2.retry_after_truncation is True and a2.to_payload("r").retry_after_truncation is True
    _, d = run(s, TimerFired(TIMER_RETRY, "b", 1), ctx(now=due["b"]))
    (b2,) = dispatches(d)
    assert b2.retry_after_truncation is False


def test_the_flag_is_left_out_of_the_bytes_when_unset() -> None:
    job = JobDispatchPayload(request_id="r", job_id="j", attempt=1, instruction="x", required_capabilities=["c"])
    codec = MessageCodec()
    assert b"retry_after_truncation" not in codec.encode(new_message(job, correlation_id="r"))
    flagged = job.model_copy(update={"retry_after_truncation": True})
    data = codec.encode(new_message(flagged, correlation_id="r"))
    assert b'"retry_after_truncation":true' in data and codec.decode(data).payload == flagged


# --------------------------------------------------------------------------- the Worker doubles its limit


def executor(adapter: FakeAdapter, limit: int) -> JobExecutor:
    params = ModelParams(model="m", temperature=0.0, max_output_tokens=limit)
    return JobExecutor(LLMProvider(adapter, params, retry_count=0, timeout=1), "w-1")


def dispatch(flag: bool) -> JobDispatchPayload:
    return JobDispatchPayload(
        request_id="r", job_id="j", attempt=2, instruction="write", required_capabilities=["c"],
        retry_after_truncation=flag,
    )


@pytest.mark.parametrize(("own", "flag", "used"), [(4096, False, 4096), (4096, True, 8192), (40_000, True, 65_536)])
async def test_a_flagged_attempt_runs_with_twice_the_limit_at_most_the_maximum(own: int, flag: bool, used: int) -> None:
    adapter = FakeAdapter([completion("done", 1, 1)])
    result = await executor(adapter, own).execute(dispatch(flag), asyncio.Event())
    assert result.status == "Succeeded"
    assert adapter.calls[0].params.max_output_tokens == used


async def test_a_doubled_attempt_that_is_cut_off_again_names_the_limit_it_used() -> None:
    adapter = FakeAdapter([replace(completion("half", 1, 8192), truncated=True)])
    result = await executor(adapter, 4096).execute(dispatch(True), asyncio.Event())
    assert result.status == "Failed" and result.error is not None
    assert result.error.startswith(OUTPUT_TRUNCATED) and "max_output_tokens=8192" in result.error
