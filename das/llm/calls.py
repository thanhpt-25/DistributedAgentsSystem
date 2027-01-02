"""Notes of single LLM calls for whoever records them (Console v2 Phase C, das-trace-debug Req 6).

``LLMProvider`` tells the :class:`LLMCallLog` of the current context about every call it finishes. One provider serves
every Job of a Worker at once, so the log is looked up in a ``ContextVar`` that the Worker sets around one attempt; with
none set, nothing is noted. A note holds a kind, a model name, numbers and an outcome label, never a prompt, a reply, a
tool argument, a tool result or an error message (Req 6.6).
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Literal, Protocol

#: What a call was for (Req 6.1): a plain completion, one round of the tool loop, or a corrective completion.
LLMCallKind = Literal["completion", "tool_round", "correction"]


@dataclass(frozen=True, slots=True)
class LLMCallNote:
    """One finished call: the model that answered (or failed last), whether it was the Fallback_Model, the whole time
    with its retries, the tokens of the answer, and the outcome label of Phase 2 Req 4.1."""

    kind: LLMCallKind
    model: str
    fallback: bool
    duration_ms: int
    input_tokens: int
    output_tokens: int
    retries: int
    outcome: str
    tool_calls: int


class LLMCallLog(Protocol):
    def note_llm_call(self, provider: str, note: LLMCallNote) -> None: ...


_current: ContextVar[LLMCallLog | None] = ContextVar("das_llm_call_log", default=None)


def current_call_log() -> LLMCallLog | None:
    return _current.get()


@contextmanager
def noting_calls(call_log: LLMCallLog | None) -> Iterator[None]:
    """Note the calls made inside the block, and in tasks it starts, in ``call_log``."""
    token = _current.set(call_log)
    try:
        yield
    finally:
        _current.reset(token)


__all__ = ["LLMCallKind", "LLMCallLog", "LLMCallNote", "current_call_log", "noting_calls"]
