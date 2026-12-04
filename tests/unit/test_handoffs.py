"""Typed handoffs (das-agent-collaboration P2.4; Phase 8 Req 11): a Worker's closing ``<summary>`` moves into the
Job_Result, a long dependency result reaches a Job as its summary (or its first bytes) plus a note, and ``read_result``
pages through the full text of this dispatch's dependencies only."""

from __future__ import annotations

import asyncio

import pytest
from hypothesis import given
from hypothesis import strategies as st

from das.codec.envelope import new_message
from das.codec.message_codec import MessageCodec
from das.config.schema import WorkerConfig
from das.llm.base import ModelParams
from das.llm.retry import LLMProvider
from das.manager.machine import JobResultReceived
from das.models import JobState
from das.models.results import SUMMARY_LIMIT, JobDispatchPayload, JobResultPayload, TokenUsage
from das.tools.types import ToolCall, ToolError
from das.worker.executor import JobExecutor, build_user_message
from das.worker.handoff import (
    CUT_MARKER,
    DEFAULT_HANDOFF_BYTES,
    PAGE,
    read_result_tool,
    render_dependency,
    split_summary,
)
from tests.fakes.llm_adapter import FakeAdapter
from tests.unit.test_manager_machine import ctx, dispatches, make_plan, res, run, snap
from tests.unit.test_worker_tools import ToolAdapter, turn

LIMIT = 1_024
LONG = "word " * 400  # 2,000 bytes
PARAMS = ModelParams(model="m", temperature=0.0, max_output_tokens=64)


def dispatch(deps: dict[str, str], summaries: dict[str, str] | None = None, schema: dict | None = None):
    return JobDispatchPayload(
        request_id="r", job_id="b", attempt=1, instruction="use it", required_capabilities=["llm"],
        dependency_results=deps, dependency_summaries=summaries, output_schema=schema,
    )


# --------------------------------------------------------------------------- the pure helpers


def test_a_closing_summary_block_moves_out_of_the_content() -> None:
    assert split_summary("The answer.\n\n<summary>Short.</summary>\n") == ("The answer.", "Short.")
    assert split_summary("no block") == ("no block", None)
    assert split_summary("<summary>only</summary>") == ("<summary>only</summary>", None)
    assert split_summary("a <summary>mid</summary> b") == ("a <summary>mid</summary> b", None)
    assert split_summary("x <summary>" + "s" * 2000 + "</summary>")[1] == "s" * SUMMARY_LIMIT


@given(st.text(), st.text())
def test_splitting_never_loses_the_content(body: str, summary: str) -> None:
    text = f"{body}<summary>{summary}</summary>"
    content, got = split_summary(text)
    assert (content, got) == (text, None) or (text.startswith(content) and got is not None and len(got) <= 1000)


def test_a_short_dependency_is_shown_as_before() -> None:
    assert render_dependency("a", "short", "s", LIMIT, True) == "Result of dependency job a:\nshort"
    assert render_dependency("a", LONG, None, None, True) == f"Result of dependency job a:\n{LONG}"


def test_a_long_dependency_is_its_summary_or_its_first_bytes_and_a_note() -> None:
    with_summary = render_dependency("a", LONG, "It is long.", LIMIT, True)
    assert "It is long." in with_summary and LONG not in with_summary and 'read_result with job_id "a"' in with_summary
    cut = render_dependency("a", LONG, None, LIMIT, False)
    assert CUT_MARKER in cut and f"{len(LONG)} characters" in cut and "only this part is available" in cut


@given(st.text(min_size=1), st.integers(min_value=1024, max_value=4096))
def test_a_shortened_dependency_stays_within_the_limit_and_a_note(content: str, limit: int) -> None:
    shown = render_dependency("a", content, None, limit, True)
    assert len(shown.encode()) <= limit + 300


async def test_read_result_pages_through_dependencies_only() -> None:
    tool = read_result_tool({"a": "x" * (PAGE + 10)})
    first = await tool.run({"job_id": "a"})
    assert first.startswith("x" * PAGE) and f"[next offset {PAGE} of {PAGE + 10}]" in first
    assert (await tool.run({"job_id": "a", "offset": PAGE})).endswith(f"[end of result, {PAGE + 10}]")
    for bad in ({"job_id": "zz"}, {"job_id": "a", "offset": -1}, {"job_id": "a", "offset": "1"}):
        with pytest.raises(ToolError):
            await tool.run(bad)


# --------------------------------------------------------------------------- the Worker


def test_the_default_is_the_config_default() -> None:
    assert WorkerConfig.model_fields["handoff_bytes"].default == DEFAULT_HANDOFF_BYTES


def test_the_prompt_asks_for_a_summary_except_from_a_structured_job() -> None:
    assert "<summary>" in build_user_message(dispatch({}), LIMIT)
    assert "<summary>" not in build_user_message(dispatch({}, schema={"type": "object"}), LIMIT)
    assert "<summary>" not in build_user_message(dispatch({}))


async def test_the_worker_moves_the_summary_into_the_result() -> None:
    adapter = FakeAdapter(["The full answer.\n<summary>In short.</summary>"])
    result = await JobExecutor(LLMProvider(adapter, PARAMS, retry_count=0), "w").execute(dispatch({}), asyncio.Event())
    assert (result.content, result.summary) == ("The full answer.", "In short.")


async def test_without_tools_a_long_dependency_is_cut_and_nothing_is_offered() -> None:
    adapter = FakeAdapter(["done"])
    executor = JobExecutor(LLMProvider(adapter, PARAMS, retry_count=0), "w", handoff_bytes=LIMIT)
    await executor.execute(dispatch({"a": LONG}), asyncio.Event())
    prompt = adapter.calls[0].messages[0].content
    assert CUT_MARKER in prompt and LONG not in prompt and "read_result" not in prompt


async def test_with_tools_the_worker_can_read_the_full_dependency() -> None:
    adapter = ToolAdapter(turn("", ToolCall("c1", "read_result", {"job_id": "a"})), turn("used it"))
    executor = JobExecutor(LLMProvider(adapter, PARAMS, retry_count=0), "w", handoff_bytes=LIMIT)
    result = await executor.execute(dispatch({"a": LONG}, {"a": "Long words."}), asyncio.Event())
    assert result.status == "Succeeded" and result.content == "used it"
    (first, offered, _), (second, _, _) = adapter.tool_calls
    assert offered == ("read_result",) and "Long words." in first[0].content  # type: ignore[union-attr]
    assert LONG[:100] in second[-1].results[0].content  # type: ignore[union-attr]


async def test_short_dependencies_run_without_the_tool() -> None:
    adapter = ToolAdapter(plain="plain answer")
    executor = JobExecutor(LLMProvider(adapter, PARAMS, retry_count=0), "w", handoff_bytes=LIMIT)
    result = await executor.execute(dispatch({"a": "short"}), asyncio.Event())
    assert result.content == "plain answer" and adapter.tool_calls == []


# --------------------------------------------------------------------------- the Manager and the bytes


def test_the_dispatch_carries_the_summaries_of_its_dependencies() -> None:
    s = snap(make_plan(a=[], b=["a"]), {"a": JobState.DISPATCHED})
    summed = res("a").model_copy(update={"summary": "In short."})
    _, d = run(s, JobResultReceived(summed), ctx())
    (pub,) = dispatches(d)
    assert pub.to_payload("r1").dependency_summaries == {"a": "In short."}


def test_results_and_dispatches_without_summaries_keep_their_bytes() -> None:
    codec = MessageCodec()
    plain = JobResultPayload(request_id="r", job_id="j", attempt=1, worker_id="w", status="Succeeded", content="c",
                             usage=TokenUsage.zero(), duration_ms=0)
    assert b"summary" not in codec.encode(new_message(plain, correlation_id="r"))
    assert b"dependency_summaries" not in codec.encode(new_message(dispatch({"a": "x"}), correlation_id="r"))
    summed = plain.model_copy(update={"summary": "s"})
    assert codec.decode(codec.encode(new_message(summed, correlation_id="r"))).payload == summed
