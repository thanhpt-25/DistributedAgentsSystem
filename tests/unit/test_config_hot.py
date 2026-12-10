"""Console v2 Phase D2b: hot Config_Store changes reach a running agent (das-config-store Req 5.3, 5.4)."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
import yaml

from das import cli
from das.config import load_config
from das.config.live import Live, live
from das.config.schema import ClientLimitsConfig
from das.config.storable import changed_fields
from das.llm.base import ModelParams
from das.llm.errors import LLMInputError
from das.llm.retry import LLMProvider
from das.state.config_watch import ConfigWatcher
from das.worker.executor import JobExecutor
from tests.fakes.llm_adapter import FakeAdapter
from tests.unit.test_config_store import WORKER
from tests.unit.test_manager_agent import make_env

PARAMS = ModelParams(model="m", temperature=0.2, max_output_tokens=64)


def write(tmp_path: Path, data: dict[str, Any]) -> Path:
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(data), encoding="utf-8")
    return path


def test_changed_fields_splits_hot_from_restart(tmp_path):
    path = write(tmp_path, WORKER)
    old = load_config(path, {})
    new = load_config(path, {}, [{"limits": {"max_jobs": 4, "lease_duration": 60}, "llm": {"model": "big",
                                                                                           "temperature": 0.7}}])
    assert changed_fields(old, new) == (["limits.max_jobs", "llm.temperature"], ["limits.lease_duration", "llm.model"])
    assert changed_fields(old, old) == ([], [])


def test_live_holds_a_value_that_can_change():
    held = Live(1)
    held.set(2)
    assert held.get() == 2 and live(held) is held and live(3).get() == 3


class Recorder:
    def __init__(self) -> None:
        self.seen: list[Any] = []

    def __call__(self, config: Any) -> None:
        self.seen.append(config)


async def watcher_for(tmp_path: Path, store: Any, apply: Any, data: dict[str, Any] = WORKER) -> ConfigWatcher:
    path = write(tmp_path, data)
    return ConfigWatcher(store, path=str(path), env={}, config=load_config(path, {}), versions={}, apply=apply,
                         interval=0.05)


async def test_a_hot_change_is_applied_and_reported(tmp_path, state_store):
    seen = Recorder()
    watcher = await watcher_for(tmp_path, state_store, seen)
    assert not await watcher.check()  # nothing stored yet
    await state_store.config_put("role:worker", 0, {"limits": {"max_jobs": 4}, "worker": {"handoff_bytes": 2048}},
                                 {})
    assert await watcher.check()
    assert [c.limits.max_jobs for c in seen.seen] == [4]
    assert watcher.applied == ["limits.max_jobs", "worker.handoff_bytes"]
    assert seen.seen[0].agent_id == "worker-1"
    report = await state_store.agent_config("worker-1")
    assert report["config_versions"] == {"role:worker": 1} and report["pending_restart"] == []
    assert not await watcher.check()  # the same versions again: nothing to do


async def test_a_restart_field_is_listed_and_not_applied(tmp_path, state_store):
    seen = Recorder()
    watcher = await watcher_for(tmp_path, state_store, seen)
    await state_store.config_put("global", 0, {"limits": {"lease_duration": 60}}, {})
    assert await watcher.check()
    assert seen.seen == []
    assert (await state_store.agent_config("worker-1"))["pending_restart"] == ["limits.lease_duration"]


async def test_a_version_the_agent_cannot_load_is_ignored(tmp_path, state_store):
    seen = Recorder()
    watcher = await watcher_for(tmp_path, state_store, seen,
                                WORKER | {"limits": {**WORKER["limits"], "max_backoff": 5}})
    await state_store.config_put("role:worker", 0, {"limits": {"base_backoff": 30}}, {})
    assert not await watcher.check()
    assert seen.seen == [] and watcher.config.limits.base_backoff == 2


async def test_a_failing_hook_keeps_the_running_configuration(tmp_path, state_store):
    def broken(_: Any) -> None:
        raise ValueError("no")

    watcher = await watcher_for(tmp_path, state_store, broken)
    await state_store.config_put("role:worker", 0, {"limits": {"max_jobs": 4}}, {})
    assert not await watcher.check()
    assert watcher.config.limits.max_jobs == 10 and watcher.versions == {}


async def test_the_running_watcher_applies_a_published_change(tmp_path, state_store):
    seen = Recorder()
    watcher = await watcher_for(tmp_path, state_store, seen)
    stop = asyncio.Event()
    task = asyncio.create_task(watcher.run(stop))
    await asyncio.sleep(0.05)
    await state_store.config_put("global", 0, {"review": {"policy": "final"}}, {})
    async with asyncio.timeout(3):
        while not seen.seen:
            await asyncio.sleep(0.02)
    stop.set()
    await asyncio.wait_for(task, 2)
    assert seen.seen[-1].review.policy == "final"


async def test_the_watcher_survives_a_store_that_fails(tmp_path, state_store, monkeypatch):
    calls: list[int] = []

    async def down(_: Any) -> Any:
        calls.append(1)
        raise ConnectionError("redis down")

    watcher = await watcher_for(tmp_path, state_store, Recorder())
    monkeypatch.setattr(state_store, "config_layers", down)
    stop = asyncio.Event()
    task = asyncio.create_task(watcher.run(stop))
    async with asyncio.timeout(3):
        while len(calls) < 2:
            await asyncio.sleep(0.02)
    stop.set()
    await asyncio.wait_for(task, 2)


# --------------------------------------------------------------------------- where each hot field goes


def test_the_gateway_hook_swaps_client_limits(tmp_path):
    held = Live(ClientLimitsConfig())
    new = load_config(write(tmp_path, {"role": "gateway", "redis": {"url": "redis://r:6379/0"}}),
                      {"DAS__API_KEYS": "client-key-00000001"}, [{"client_limits": {"default": {"rate": 5}}}])
    cli._hot_apply("gateway", client_limits=held)(new)
    assert held.get().default.rate == 5


def test_the_worker_hook_retunes_the_executor_and_the_llm(tmp_path):
    llm = LLMProvider(FakeAdapter(default="ok"), PARAMS)
    executor = JobExecutor(llm, "w1", job_timeout=30, handoff_bytes=6144)
    new = load_config(write(tmp_path, WORKER), {}, [{"limits": {"job_timeout": 90},
                                                     "worker": {"handoff_bytes": 2048},
                                                     "llm": {"temperature": 0.9, "max_output_tokens": 128}}])
    cli._hot_apply("worker", llm=llm, executor=executor)(new)
    assert executor.job_timeout == 90 and executor._handoff_bytes == 2048
    assert (llm.params.temperature, llm.params.max_output_tokens, llm.params.model) == (0.9, 128, "m")


def test_retune_refuses_bad_values_and_keeps_the_old_ones():
    llm = LLMProvider(FakeAdapter(default="ok"), PARAMS)
    with pytest.raises(LLMInputError):
        llm.retune(temperature=5.0, max_output_tokens=10)
    assert llm.params == PARAMS
    executor = JobExecutor(llm, "w1", job_timeout=30)
    with pytest.raises(ValueError):
        executor.retune(job_timeout=0, handoff_bytes=None)
    assert executor.job_timeout == 30


async def test_the_manager_hook_reaches_new_request_drivers(tmp_path, state_store, fake_redis):
    env = await make_env(state_store, fake_redis)
    manager = env.agent
    before = manager.drivers.deps
    data = WORKER | {"role": "manager", "rabbitmq": {**WORKER["rabbitmq"], "management_url": "http://mq:15672"}}
    data.pop("worker")
    new = load_config(write(tmp_path, data), {}, [{"limits": {"max_jobs": 3, "max_attempts": 7},
                                                   "review": {"policy": "all", "max_request_chars": 5000},
                                                   "brief": {"full_goal_chars": 8000}}])
    cli._hot_apply("manager", agent=manager)(new)
    deps = manager.drivers.deps
    assert deps.planner_config.max_jobs == 3 and deps.machine_config.max_attempts == 7
    assert deps.machine_config.review == "all" and deps.full_goal_chars == 8000
    assert deps.store is before.store and deps.transport is before.transport
    if deps.reviewer is not None:
        assert deps.reviewer._request_limit == 5000
    await env.queue.close()
    await env.control.close()
