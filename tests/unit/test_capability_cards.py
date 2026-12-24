"""Capability cards (das-agent-collaboration P1.4; Phase 8 Req 8): a Worker describes its Capabilities in config, the
Agent_Registry stores the descriptions, and the planning prompt shows them next to the names. Without them everything
works as before."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import ValidationError

from das.config.schema import WorkerConfig
from das.manager.driver import DriverOutcome
from das.manager.planner import build_planning_prompt, capability_lines
from das.models import AgentRecord
from das.registry.availability import advertised_capabilities, capability_descriptions
from das.registry.registry import AgentInfo, AgentRegistry, agent_key
from das.state import StateStore
from das.worker.limiter import InFlightLimiter
from das.worker.worker import Worker, WorkerSettings
from tests.unit.test_manager_driver import CAPS, TIMEOUT, make_env

# --------------------------------------------------------------------------- config and the Worker


def test_descriptions_are_optional_trimmed_and_one_line() -> None:
    assert WorkerConfig(capabilities=["research"]).capability_descriptions == {}
    cfg = WorkerConfig(capabilities=["research"], capability_descriptions={"research": "  Finds facts. "})
    assert cfg.capability_descriptions == {"research": "Finds facts."}
    for bad in ("two\nlines", "", "x" * 201):
        with pytest.raises(ValidationError):
            WorkerConfig(capabilities=["research"], capability_descriptions={"research": bad})


def test_a_worker_advertises_only_the_descriptions_of_its_own_capabilities() -> None:
    settings = WorkerSettings(
        agent_id="w", host="h", capabilities=frozenset({"research"}), concurrency_limit=1,
        capability_descriptions={"research": "Finds facts.", "code-review": "Reviews code."},
    )
    info = Worker.agent_info.fget(SimpleNamespace(settings=settings, limiter=InFlightLimiter(1)))  # type: ignore[attr-defined]
    assert info.capability_descriptions == {"research": "Finds facts."}


# --------------------------------------------------------------------------- the registry


async def test_the_registry_stores_the_descriptions_and_a_record_without_them_has_none(fake_redis) -> None:
    registry = AgentRegistry(fake_redis)
    await registry.register(AgentInfo(
        agent_id="w1", role="worker", host="h", capabilities=frozenset({"research"}),
        capability_descriptions={"research": "Finds facts."},
    ))
    await registry.register(AgentInfo(agent_id="w2", role="worker", host="h", capabilities=frozenset({"summarize"})))
    assert await fake_redis.hget(agent_key("w2"), "capability_descriptions") is None  # a v1-shaped hash
    snap = await registry.snapshot()
    w1, w2 = snap.get("w1"), snap.get("w2")
    assert w1 is not None and w2 is not None
    assert w1.capability_descriptions == {"research": "Finds facts."} and w2.capability_descriptions == {}
    assert snap.capability_descriptions() == {"research": "Finds facts."}
    assert "capability_descriptions" not in w2.model_dump()


def worker(agent_id: str, caps: set[str], cards: dict[str, str], status: str = "Available") -> AgentRecord:
    return AgentRecord(
        agent_id=agent_id, role="worker", host="h", capabilities=frozenset(caps),
        status=status,  # type: ignore[arg-type]
        last_heartbeat=0.0, capability_descriptions=cards,
    )


def test_only_available_workers_and_their_own_capabilities_count_and_the_lowest_id_wins() -> None:
    agents = [
        worker("w2", {"research"}, {"research": "from w2"}),
        worker("w1", {"research"}, {"research": "from w1", "summarize": "not mine"}),
        worker("w0", {"summarize"}, {"summarize": "draining"}, status="Draining"),
    ]
    assert capability_descriptions(agents) == {"research": "from w1"}


CARDS = st.dictionaries(st.sampled_from(["a", "b", "c", "d"]), st.text(min_size=1, max_size=5), max_size=4)


@given(st.lists(st.tuples(st.sets(st.sampled_from(["a", "b", "c"])), CARDS, st.booleans()), max_size=5))
def test_described_capabilities_are_always_advertised_ones(rows: list[tuple[set[str], dict[str, str], bool]]) -> None:
    agents = [
        worker(f"w{i}", caps, card, "Available" if up else "Unavailable") for i, (caps, card, up) in enumerate(rows)
    ]
    assert set(capability_descriptions(agents)) <= advertised_capabilities(agents)


# --------------------------------------------------------------------------- the planning prompt


def test_the_prompt_shows_a_card_next_to_its_name_and_a_bare_name_without_one() -> None:
    caps = frozenset({"research", "summarize"})
    assert capability_lines(caps, {"research": "Finds facts."}) == "- research: Finds facts.\n- summarize"
    assert capability_lines(caps) == "- research\n- summarize"
    prompt = build_planning_prompt("x", caps, 3, None, {"research": "Finds facts."})
    assert "- research: Finds facts.\n- summarize" in prompt


async def test_the_driver_shows_the_planner_the_registered_cards(state_store: StateStore, fake_redis) -> None:
    env = await make_env(state_store, fake_redis)
    await env.registry.register(AgentInfo(
        agent_id="w1", role="worker", host="h", capabilities=CAPS, capability_descriptions={"search": "Finds facts."},
    ))
    _, task = await env.submit_and_claim()
    assert await asyncio.wait_for(task, TIMEOUT) is DriverOutcome.COMPLETED
    first = env.planner_llm.calls[0].messages[0].content
    assert "- search: Finds facts.\n- write\n" in first
