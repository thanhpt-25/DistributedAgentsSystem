"""What one attempt of a Job was handed, noted for the Console (Console v2 Phase C, das-trace-debug Req 5).

A :class:`JobDebugRecorder` is made per attempt when ``worker.report_debug`` is true and held in a ``ContextVar`` for
the attempt, because several Jobs run at once on one Worker: code that serves every Job (the LLM provider's hooks in
C4) looks it up there. It notes sizes and counts only, never text (Req 5.5).
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar

from das.llm.calls import LLMCallNote, noting_calls
from das.models.debug import HANDOFF_DEPS_LIMIT, LLM_CALLS_LIMIT, HandoffDep, HandoffReport, LLMCallSummary, ShownAs
from das.models.results import JobDispatchPayload
from das.worker.handoff import dependency_shown

_current: ContextVar[JobDebugRecorder | None] = ContextVar("das_job_debug_recorder", default=None)


def utf8_bytes(text: str) -> int:
    return len(text.encode())


class JobDebugRecorder:
    """Notes of one attempt: how each dependency result was shown (as ``render_dependency`` chose) and the pages the
    Job read with ``read_result`` and ``read_request``."""

    def __init__(self) -> None:
        self._deps: list[tuple[str, int, ShownAs, int]] = []
        self._reads: Counter[str] = Counter()
        self._request_reads = 0
        self._provider: str | None = None
        self._calls: list[LLMCallSummary] = []
        self._dropped = 0

    def note_llm_call(self, provider: str, note: LLMCallNote) -> None:
        """One finished LLM call (Req 6.1), in order; past :data:`LLM_CALLS_LIMIT` it is only counted (Req 6.2)."""
        self._provider = self._provider or provider
        if len(self._calls) >= LLM_CALLS_LIMIT:
            self._dropped += 1
            return
        self._calls.append(LLMCallSummary(
            kind=note.kind, model=note.model[:128] or "unknown", fallback=note.fallback, duration_ms=note.duration_ms,
            input_tokens=note.input_tokens, output_tokens=note.output_tokens, retries=note.retries,
            outcome=note.outcome,  # the provider's LLMOutcome label
            tool_calls=note.tool_calls,
        ))

    @property
    def provider(self) -> str | None:
        return self._provider

    def llm_calls(self) -> list[LLMCallSummary] | None:
        """The LLM_Call_Summaries of the attempt, ``None`` when it made no call."""
        return list(self._calls) if self._calls or self._dropped else None

    @property
    def llm_calls_dropped(self) -> int:
        return self._dropped

    def note_prompt(self, job: JobDispatchPayload, handoff_bytes: int | None) -> None:
        """Note how the prompt built from ``job`` with ``handoff_bytes`` shows each dependency result."""
        summaries: Mapping[str, str] = job.dependency_summaries or {}
        self._deps = []
        for dep_id in sorted(job.dependency_results)[:HANDOFF_DEPS_LIMIT]:
            content = job.dependency_results[dep_id]
            kind, part = dependency_shown(content, summaries.get(dep_id), handoff_bytes)
            self._deps.append((dep_id, utf8_bytes(content), kind, utf8_bytes(part)))

    def note_result_read(self, job_id: str) -> None:
        self._reads[job_id] += 1

    def note_request_read(self) -> None:
        self._request_reads += 1

    def handoff(self) -> HandoffReport | None:
        """The Handoff_Report (Req 5.1), ``None`` for an attempt without dependency results or whose prompt was never
        built."""
        if not self._deps:
            return None
        return HandoffReport(
            deps=[
                HandoffDep(job_id=dep_id, bytes=size, shown=kind, shown_bytes=shown, reads=self._reads[dep_id])
                for dep_id, size, kind, shown in self._deps
            ],
            request_reads=self._request_reads,
        )


def current_recorder() -> JobDebugRecorder | None:
    """The recorder of the attempt running in this context, ``None`` when none is recorded."""
    return _current.get()


@contextmanager
def recording(recorder: JobDebugRecorder | None) -> Iterator[JobDebugRecorder | None]:
    """Hold ``recorder`` for the attempt run inside the block; tasks it starts inherit it."""
    token = _current.set(recorder)
    try:
        with noting_calls(recorder):  # das-trace-debug Req 6.1: the provider notes its calls here
            yield recorder
    finally:
        _current.reset(token)


__all__ = ["JobDebugRecorder", "current_recorder", "recording", "utf8_bytes"]
