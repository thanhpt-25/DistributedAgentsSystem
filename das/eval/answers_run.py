"""The I/O shell of ``das eval-answers`` (Phase 8 Req 2.1 to 2.4): get an answer per task, then ask the Judge.

DAS_Mode submits each prompt to a running Gateway and polls the Request; Single_Mode makes one completion with the
configured provider. Tasks run one after another, so a task's latency is not inflated by the tasks around it. Every
decision about the answers is made by the pure functions of :mod:`das.eval.answers`.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from datetime import date
from typing import Any, Final

import httpx

from das.clock import Clock
from das.eval.answers import (
    Answer,
    EvalTask,
    Grade,
    TaskResult,
    Tokens,
    from_request_view,
    graded,
    is_terminal,
    judge_messages,
    read_verdict,
    render,
    unanswered,
)
from das.llm.base import ChatMessage
from das.llm.errors import LLMError
from das.llm.retry import LLMProvider

DEFAULT_POLL_INTERVAL: Final = 2.0
DEFAULT_REQUEST_TIMEOUT: Final = 900.0
#: The Judge gets one more try after a reply that cannot be used (Req 2.4).
JUDGE_ATTEMPTS: Final = 2

AnswerFn = Callable[[EvalTask], Awaitable[Answer]]


class GatewayRefusedKey(Exception):
    """The Gateway answered 401 or 403: the key is wrong, so no task can run (exit 2, Req 2.9)."""


async def gateway_reachable(client: httpx.AsyncClient) -> bool:
    """Whether ``GET /healthz`` gets any HTTP answer (a 503 still means the Gateway is there)."""
    try:
        await client.get("/healthz")
    except httpx.HTTPError:
        return False
    return True


def _usage(usage: Any) -> Tokens:
    return Tokens(usage.input_tokens, usage.output_tokens, usage.total_tokens)


def single_answerer(provider: LLMProvider, clock: Clock, today: date | None = None) -> AnswerFn:
    """Single_Mode: the prompt as the only user message (Req 2.3). With ``today`` (Phase 8 Req 15.1) the system prompt
    gives today's date, as DAS gives it to its agents; without it there is no system prompt, as in P0."""
    system = f"Today's date is {today.isoformat()} (UTC)." if today is not None else ""

    async def answer(task: EvalTask) -> Answer:
        begun = clock.monotonic()
        try:
            completion = await provider.complete(system, [ChatMessage("user", task.sent_prompt)], operation="job")
        except LLMError as exc:
            return Answer(None, "Failed", Tokens(), 1, None, f"completion failed: {exc}")
        latency = (clock.monotonic() - begun) * 1000
        text = completion.content if completion.content.strip() else None
        return Answer(text, "Completed", _usage(completion.usage), 1, latency, None if text else "empty completion")

    return answer


def das_answerer(
    client: httpx.AsyncClient, clock: Clock, *, poll_interval: float, timeout: float, review: str | None = None
) -> AnswerFn:
    """DAS_Mode: submit the prompt as a Request and poll it until it is terminal (Req 2.2).

    ``review`` is sent as the Request's review policy (Req 12); ``None`` leaves it to the Manager.
    """
    extra: dict[str, str] = {} if review is None else {"review": review}

    async def answer(task: EvalTask) -> Answer:
        begun = clock.monotonic()
        try:
            response = await client.post("/v1/requests", json={"prompt": task.sent_prompt, **extra})
        except httpx.HTTPError as exc:
            return Answer(None, "submit_failed", Tokens(), 0, None, f"submit failed: {type(exc).__name__}")
        if response.status_code in (401, 403):
            raise GatewayRefusedKey(f"the Gateway refused the API key ({response.status_code})")
        if response.status_code != 202:
            return Answer(None, f"submit_{response.status_code}", Tokens(), 0, None, response.text[:200])
        try:
            request_id = response.json()["request_id"]
        except (ValueError, KeyError, TypeError):
            return Answer(None, "submit_unreadable", Tokens(), 0, None, "the submit answer has no request_id")

        last: dict[str, Any] = {}
        while clock.monotonic() - begun < timeout:
            await clock.sleep(poll_interval)
            try:
                polled = await client.get(f"/v1/requests/{request_id}")
            except httpx.HTTPError:
                continue  # a poll that cannot be answered is tried again until the deadline
            if polled.status_code != 200:
                continue
            try:
                body = polled.json()
            except ValueError:
                continue
            if isinstance(body, dict):
                last = body
                if is_terminal(body):
                    return from_request_view(body, (clock.monotonic() - begun) * 1000)
        partial = from_request_view(last, None)
        return Answer(None, "timeout", partial.tokens, partial.llm_calls, None, f"no terminal status in {timeout:g} s")

    return answer


async def judge(
    provider: LLMProvider, task: EvalTask, answer: str, today: date
) -> tuple[dict[str, Grade] | str, Tokens]:
    """Ask the Judge, once more after a reply that cannot be used (Req 2.4). Returns the verdict or the last error."""
    system, messages = judge_messages(task, answer, today)
    spent = Tokens()
    verdict: dict[str, Grade] | str = "no reply"
    for _ in range(JUDGE_ATTEMPTS):
        try:
            completion = await provider.complete(system, messages, operation="summarize")
        except LLMError as exc:
            return f"judge call failed: {exc}", spent
        spent = spent + _usage(completion.usage)
        verdict = read_verdict(completion.content, task)
        if not isinstance(verdict, str):
            return verdict, spent
        messages = [
            *messages,
            ChatMessage("assistant", completion.content[:4000]),
            ChatMessage("user", f"That reply cannot be used ({verdict}). Reply again with the JSON object only."),
        ]
    return verdict, spent


async def evaluate(
    tasks: Sequence[EvalTask], answer: AnswerFn, judge_provider: LLMProvider, today: date
) -> list[TaskResult]:
    """Answer and grade every task, one after the other."""
    results: list[TaskResult] = []
    for raw in tasks:
        task = render(raw, today)
        got = await answer(task)
        if got.text is None:
            results.append(unanswered(task, got))
            continue
        verdict, spent = await judge(judge_provider, task, got.text, today)
        results.append(graded(task, got, verdict, spent))
    return results


__all__ = [
    "DEFAULT_POLL_INTERVAL",
    "DEFAULT_REQUEST_TIMEOUT",
    "GatewayRefusedKey",
    "das_answerer",
    "evaluate",
    "gateway_reachable",
    "judge",
    "single_answerer",
]
