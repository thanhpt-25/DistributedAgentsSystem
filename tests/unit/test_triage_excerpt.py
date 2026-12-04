"""Triage on an excerpt (Phase 8 Req 19.4): with ``planner.triage_excerpt`` the first planning call for a long prompt
sees its first and last 4,000 characters and its length, not the whole input; the direct answer still gets it all."""

from __future__ import annotations

import asyncio
import dataclasses
import json
from pathlib import Path

from hypothesis import given
from hypothesis import strategies as st

from das.llm.base import ModelParams
from das.llm.retry import LLMProvider
from das.manager.agent import ManagerSettings
from das.manager.driver import DriverOutcome
from das.manager.planner import (
    TRIAGE_EXCERPT_CHARS,
    TRIAGE_EXCERPT_MIN,
    PlanAccepted,
    Planner,
    PlannerConfig,
    excerpt,
)
from das.plan.replan import ReplanContext
from das.plan.triage import direct_plan
from das.state import StateStore
from tests.fakes.llm_adapter import FakeAdapter, completion
from tests.unit.test_config_long_inputs import with_section
from tests.unit.test_config_max_replans import load, manager_cfg
from tests.unit.test_direct_answer import _with
from tests.unit.test_manager_driver import TIMEOUT, make_env

PARAMS = ModelParams(model="m-1", temperature=0.0, max_output_tokens=256)
CAPS = frozenset({"research", "summarize"})
DIRECT = json.dumps({"mode": "direct"})
HEAD = "Question: which replica took over, and when? The log follows.\n"
MIDDLE = "".join(f"03:{n // 60:02d}:{n % 60:02d} db-replica-{n % 97} heartbeat ok\n" for n in range(3_000))
TAIL = "\nAnswer in one sentence."
LONG = HEAD + MIDDLE + "03:58:10 failover to db-replica-76\n" + MIDDLE + TAIL


def planner(adapter: FakeAdapter) -> Planner:
    return Planner(LLMProvider(adapter, PARAMS, retry_count=0))


def test_a_long_prompt_becomes_its_start_its_end_and_its_length() -> None:
    shown = excerpt(LONG)
    assert shown.startswith(LONG[:TRIAGE_EXCERPT_CHARS]) and shown.endswith(LONG[-TRIAGE_EXCERPT_CHARS:])
    assert f"The request is {len(LONG)} characters long" in shown
    assert f"{len(LONG) - 2 * TRIAGE_EXCERPT_CHARS} characters omitted" in shown
    assert "failover to db-replica-76" not in shown and len(shown) < 3 * TRIAGE_EXCERPT_CHARS


@given(st.text(max_size=TRIAGE_EXCERPT_MIN))
def test_a_prompt_up_to_the_threshold_is_shown_whole(prompt: str) -> None:
    assert excerpt(prompt) == prompt


async def test_the_triage_call_sees_the_excerpt_and_the_direct_plan_follows() -> None:
    adapter = FakeAdapter([completion(DIRECT, 1, 1)])
    outcome = await planner(adapter).plan(LONG, CAPS, PlannerConfig(triage_excerpt=True))
    assert isinstance(outcome, PlanAccepted) and outcome.plan == direct_plan(CAPS)
    sent = adapter.calls[0].messages[0].content
    assert HEAD in sent and TAIL in sent and "failover to db-replica-76" not in sent
    assert len(sent) < len(LONG) // 10


async def test_off_or_without_triage_or_on_a_replan_the_whole_prompt_is_sent() -> None:
    for cfg in (PlannerConfig(triage_excerpt=False), PlannerConfig(triage=False, planning_retries=0)):
        adapter = FakeAdapter([completion(DIRECT, 1, 1)])
        await planner(adapter).plan(LONG, CAPS, cfg)
        assert "failover to db-replica-76" in adapter.calls[0].messages[0].content
    adapter = FakeAdapter([completion(DIRECT, 1, 1)])
    await planner(adapter).replan(
        LONG, CAPS, ReplanContext(succeeded=(), failed=()), PlannerConfig(planning_retries=0, triage_excerpt=True)
    )
    assert "failover to db-replica-76" in adapter.calls[0].messages[0].content


async def test_the_direct_answer_still_gets_the_whole_prompt(state_store: StateStore, fake_redis) -> None:
    answer_llm = FakeAdapter(["db-replica-76 at 03:58:10"])
    answer = _with(answer_llm)
    env = await make_env(state_store, fake_redis, plan_outcomes=(DIRECT,), tweak=lambda deps: dataclasses.replace(
        answer(deps), planner_config=PlannerConfig(triage_excerpt=True)))
    _, task = await env.submit_and_claim(LONG)
    assert await asyncio.wait_for(task, TIMEOUT) is DriverOutcome.COMPLETED
    assert "failover to db-replica-76" not in env.planner_llm.calls[0].messages[0].content
    assert answer_llm.calls[0].messages[0].content == LONG


def test_triage_excerpt_is_off_by_default_and_comes_from_the_config(tmp_path: Path) -> None:  # Req 19.7
    assert PlannerConfig().triage_excerpt is False
    assert ManagerSettings.from_config(load(tmp_path, manager_cfg())).planner_config.triage_excerpt is False
    on = load(tmp_path, with_section("planner", triage_excerpt=True))
    assert ManagerSettings.from_config(on).planner_config.triage_excerpt is True
    env = load(tmp_path, manager_cfg(), {"DAS__PLANNER__TRIAGE_EXCERPT": "true"})
    assert ManagerSettings.from_config(env).planner_config.triage_excerpt is True


def test_triage_fast_is_on_by_default_in_the_config(tmp_path: Path) -> None:  # Req 19.7
    assert ManagerSettings.from_config(load(tmp_path, manager_cfg())).planner_config.triage_fast is True
    env = load(tmp_path, manager_cfg(), {"DAS__PLANNER__TRIAGE_FAST": "false"})
    assert ManagerSettings.from_config(env).planner_config.triage_fast is False
