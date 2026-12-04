"""A cut-off reply fails the Job attempt (das-agent-collaboration P1.2; Phase 8 Req 6): every adapter maps its stop
reason into ``Completion.truncated``, the executor fails the attempt as ``output_truncated`` with the tokens it spent,
and the Worker counts it in ``das_job_truncated_total``."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import replace
from types import SimpleNamespace
from typing import Any

import pytest

from das.llm.adapters.anthropic import AnthropicAdapter
from das.llm.adapters.bedrock import BedrockAdapter
from das.llm.adapters.ollama import OllamaAdapter
from das.llm.adapters.openai import OpenAIAdapter
from das.llm.base import Completion, ModelParams
from das.llm.retry import LLMProvider
from das.models.results import JobDispatchPayload
from das.observability.metrics import CATALOG, WorkerMetrics
from das.worker.executor import OUTPUT_TRUNCATED, JobExecutor
from tests.fakes.llm_adapter import FakeAdapter, completion

PARAMS = ModelParams(model="fake-model", temperature=0.0, max_output_tokens=256)


def openai_resp(reason: str | None) -> Any:
    usage = SimpleNamespace(prompt_tokens=3, completion_tokens=4, total_tokens=7)
    choice = SimpleNamespace(message=SimpleNamespace(content="text"), finish_reason=reason)
    return SimpleNamespace(choices=[choice], usage=usage)


def anthropic_resp(reason: str | None) -> Any:
    usage = SimpleNamespace(input_tokens=3, output_tokens=4)
    return SimpleNamespace(content=[SimpleNamespace(type="text", text="text")], usage=usage, stop_reason=reason)


def bedrock_resp(reason: str | None) -> Any:
    return {"output": {"message": {"content": [{"text": "text"}]}}, "usage": {}, "stopReason": reason}


def ollama_resp(reason: str | None) -> Any:
    return {"message": {"content": "text"}, "done": True, "done_reason": reason}


@pytest.mark.parametrize(
    ("parse", "build", "cut", "normal"),
    [
        (OpenAIAdapter.parse_response, openai_resp, "length", "stop"),
        (AnthropicAdapter.parse_response, anthropic_resp, "max_tokens", "end_turn"),
        (BedrockAdapter.parse_response, bedrock_resp, "max_tokens", "end_turn"),
        (OllamaAdapter.parse_response, ollama_resp, "length", "stop"),
    ],
)
def test_each_adapter_maps_its_stop_reason(
    parse: Callable[[Any], Completion], build: Callable[[str | None], Any], cut: str, normal: str
) -> None:
    assert parse(build(cut)).truncated is True
    assert parse(build(normal)).truncated is False
    assert parse(build(None)).truncated is False  # a provider that does not say is not cut off


def job() -> JobDispatchPayload:
    return JobDispatchPayload(
        request_id="r", job_id="j", attempt=1, instruction="write", required_capabilities=["research"]
    )


def executor(*outcomes: object) -> JobExecutor:
    adapter = FakeAdapter(list(outcomes))  # type: ignore[arg-type]
    return JobExecutor(LLMProvider(adapter, PARAMS, retry_count=0, timeout=1), "w-1")


async def test_a_truncated_reply_fails_the_attempt_and_keeps_its_tokens() -> None:
    result = await executor(replace(completion("half an ans", 10, 256), truncated=True)).execute(job(), asyncio.Event())
    assert result.status == "Failed" and result.content == ""
    assert result.error is not None and result.error.startswith(OUTPUT_TRUNCATED)
    assert "max_output_tokens=256" in result.error
    assert result.usage.total_tokens == 266


async def test_a_complete_reply_still_succeeds() -> None:
    result = await executor(completion("whole answer")).execute(job(), asyncio.Event())
    assert (result.status, result.content, result.error) == ("Succeeded", "whole answer", None)


class Recorder:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, str] | None]] = []

    def inc(self, name: str, labels: dict[str, str] | None = None, amount: float = 1) -> None:
        self.calls.append((name, labels))


def test_the_metric_is_in_the_catalog_and_counted_per_capability() -> None:
    spec = next(s for s in CATALOG if s.name == "das_job_truncated_total")
    assert spec.kind == "counter" and spec.labels == ("capability",)
    recorder = Recorder()
    WorkerMetrics(recorder).job_truncated("research")  # type: ignore[arg-type]
    assert recorder.calls == [("das_job_truncated_total", {"capability": "research"})]
