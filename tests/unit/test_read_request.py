"""Long requests reach every Job (Phase 8 Req 19.2, 19.3): the brief carries the whole prompt up to
``brief.full_goal_chars``; past it the dispatch also carries ``request_text``, and the Worker offers ``read_request``,
which pages through that Request and no other."""

from __future__ import annotations

import asyncio
import dataclasses

import pytest
from hypothesis import given
from hypothesis import strategies as st

from das.codec.envelope import new_message
from das.codec.message_codec import MessageCodec
from das.config.schema import BriefSettings
from das.llm.base import ModelParams
from das.llm.retry import LLMProvider
from das.manager.agent import ManagerSettings
from das.manager.brief import FULL_GOAL_CHARS, job_brief
from das.manager.driver import DriverDeps, DriverOutcome
from das.models.plan import JobPlan, PlannedJob
from das.models.results import JobDispatchPayload
from das.state import StateStore
from das.tools.types import ToolCall, ToolError
from das.worker.executor import JobExecutor, build_brief
from das.worker.handoff import REQUEST_PAGE, REQUEST_PAGE_MAX, read_request_tool
from tests.fakes.llm_adapter import FakeAdapter
from tests.unit.test_config_long_inputs import with_section
from tests.unit.test_config_max_replans import load, manager_cfg
from tests.unit.test_manager_driver import TIMEOUT, make_env
from tests.unit.test_worker_tools import ToolAdapter, turn

PARAMS = ModelParams(model="m", temperature=0.0, max_output_tokens=64)
PLAN = JobPlan(jobs=[
    PlannedJob(job_id="a", instruction="find facts", capabilities=["search"]),
    PlannedJob(job_id="b", instruction="write it", capabilities=["write"], depends_on=["a"], final=True),
])
REQUEST = "".join(f"line {n:05d} of the incident log\n" for n in range(4_000))  # ~132 KB, like the hard set
CODEC = MessageCodec()


def dispatch(goal: str | None, request_text: str | None) -> JobDispatchPayload:
    return JobDispatchPayload(request_id="r", job_id="a", attempt=1, instruction="find facts",
                              required_capabilities=["search"], goal=goal, request_text=request_text)


# --------------------------------------------------------------------------- the brief (Manager)


def test_a_request_up_to_full_goal_chars_is_every_jobs_goal_whole() -> None:
    prompt = "q" * FULL_GOAL_CHARS
    for job_id in ("a", "b"):
        brief = job_brief(prompt, PLAN, "r", 0.0, job_id)
        assert brief.goal == prompt and brief.request_text is None


def test_a_longer_request_is_cut_for_other_jobs_and_travels_whole_beside_it() -> None:
    brief = job_brief(REQUEST, PLAN, "r", 0.0, "a")
    assert brief.goal == REQUEST[:FULL_GOAL_CHARS] and brief.request_text == REQUEST
    final = job_brief(REQUEST, PLAN, "r", 0.0, "b")  # Req 13.3: the final Job keeps the whole prompt
    assert final.goal == REQUEST and final.request_text is None


def test_full_goal_chars_comes_from_the_config(tmp_path) -> None:  # noqa: ANN001
    assert BriefSettings().full_goal_chars == FULL_GOAL_CHARS == 32_000
    assert ManagerSettings.from_config(load(tmp_path, manager_cfg())).full_goal_chars == 32_000
    cfg = load(tmp_path, with_section("brief", full_goal_chars=8_000))
    assert ManagerSettings.from_config(cfg).full_goal_chars == 8_000
    env = load(tmp_path, manager_cfg(), {"DAS__BRIEF__FULL_GOAL_CHARS": "64000"})
    assert ManagerSettings.from_config(env).full_goal_chars == 64_000


# --------------------------------------------------------------------------- the wire


def test_request_text_is_left_out_of_the_bytes_when_absent_and_round_trips_when_present() -> None:
    plain = CODEC.encode(new_message(dispatch("g", None), correlation_id="r"))
    assert b'"request_text"' not in plain
    data = CODEC.encode(new_message(dispatch("g", REQUEST), correlation_id="r"))
    assert CODEC.decode(data).payload.request_text == REQUEST  # type: ignore[union-attr]


async def test_the_driver_sends_the_whole_request_only_when_the_goal_is_cut(state_store: StateStore,
                                                                          fake_redis) -> None:
    def small(deps: DriverDeps) -> DriverDeps:
        return dataclasses.replace(deps, full_goal_chars=4_096)

    env = await make_env(state_store, fake_redis, tweak=small)
    prompt = "Find facts, then write. " + "x" * 5_000
    _, task = await env.submit_and_claim(prompt)
    assert await asyncio.wait_for(task, TIMEOUT) is DriverOutcome.COMPLETED
    sent = {m.payload.job_id: m.payload for m in env.worker.dispatches}
    first = next(p for p in sent.values() if p.request_text is not None)
    assert first.goal == prompt[:4_096] and first.request_text == prompt
    assert all(p.goal == prompt for p in sent.values() if p.request_text is None)


# --------------------------------------------------------------------------- the tool (Worker)


async def test_read_request_pages_through_the_request() -> None:
    tool = read_request_tool(REQUEST)
    first = await tool.run({})
    assert first.startswith(REQUEST[:REQUEST_PAGE])
    assert first.endswith(f"[next offset {REQUEST_PAGE} of {len(REQUEST)}]")
    tail = await tool.run({"offset": len(REQUEST) - 10, "length": 100})
    assert tail == REQUEST[-10:] + f"\n[end of request, {len(REQUEST)}]"
    assert await tool.run({"offset": len(REQUEST) + 5}) == f"\n[end of request, {len(REQUEST)}]"


@given(st.integers(0, 140_000), st.integers(1, REQUEST_PAGE_MAX))
def test_every_page_is_the_slice_asked_for(offset: int, length: int) -> None:
    page = asyncio.run(read_request_tool(REQUEST).run({"offset": offset, "length": length}))
    assert page.startswith(REQUEST[offset:offset + length])


@pytest.mark.parametrize("arguments", [{"offset": -1}, {"offset": "0"}, {"length": 0},
                                       {"length": REQUEST_PAGE_MAX + 1}, {"offset": True}])
async def test_bad_arguments_are_a_tool_error(arguments: dict) -> None:
    with pytest.raises(ToolError):
        await read_request_tool(REQUEST).run(arguments)


def test_the_tool_names_no_request() -> None:
    """Scoped by construction: the arguments are an offset and a length, never a Request id."""
    assert set(read_request_tool("x").spec.parameters["properties"]) == {"offset", "length"}


def test_the_brief_says_how_long_the_request_is_and_how_to_read_it() -> None:
    job = dispatch(REQUEST[:4_096], REQUEST)
    with_tool = build_brief(job, can_read_request=True) or ""
    assert f"The overall request is {len(REQUEST)} characters; above are its first 4096" in with_tool
    assert "call read_request with an offset and a length" in with_tool
    assert "only this part is available" in (build_brief(job) or "")
    assert "overall request is" not in (build_brief(dispatch("whole", None), True) or "")


async def test_a_worker_reads_the_part_of_the_request_past_its_goal() -> None:
    late = REQUEST.index("line 03900")
    adapter = ToolAdapter(turn("", ToolCall("c1", "read_request", {"offset": late, "length": 200})), turn("found it"))
    executor = JobExecutor(LLMProvider(adapter, PARAMS, retry_count=0), "w")
    result = await executor.execute(dispatch(REQUEST[:4_096], REQUEST), asyncio.Event())
    assert result.status == "Succeeded" and result.content == "found it"
    (first, offered, _), (second, _, _) = adapter.tool_calls
    assert offered == ("read_request",) and "read_request" in first[0].content  # type: ignore[union-attr]
    assert "line 03900 of the incident log" in second[-1].results[0].content  # type: ignore[union-attr]


async def test_without_request_text_or_without_tools_nothing_is_offered() -> None:
    plain = ToolAdapter(plain="answer")
    await JobExecutor(LLMProvider(plain, PARAMS, retry_count=0), "w").execute(dispatch("g", None), asyncio.Event())
    assert plain.tool_calls == []
    no_tools = FakeAdapter(["answer"])
    result = await JobExecutor(LLMProvider(no_tools, PARAMS, retry_count=0), "w").execute(
        dispatch(REQUEST[:4_096], REQUEST), asyncio.Event())
    assert result.content == "answer" and "only this part is available" in no_tools.calls[0].messages[0].content
