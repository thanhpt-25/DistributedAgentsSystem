"""Runs one Job attempt as one LLM completion (Requirements 5.4-5.8)."""
from __future__ import annotations

import asyncio
import json
from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

from das.clock import Clock, SystemClock
from das.llm.base import ChatMessage, Completion
from das.llm.errors import LLMCallFailed
from das.llm.retry import LLMProvider
from das.config.schema import MAX_OUTPUT_TOKENS
from das.models.results import (
    OUTPUT_TRUNCATED,
    JobDispatchPayload,
    JobResultPayload,
    JobResultStatus,
    TokenUsage,
)
from das.structured.schema import check_schema
from das.structured.validate import Valid, Violation, parse_and_validate
from das.sandbox.runner import REQUEST_FILE
from das.tools.loop import ToolLoop, ToolLoopAborted, ToolObserver, ToolRoundsExceeded
from das.tools.registry import Tool, ToolRegistry
from das.tools.types import ToolSpec, Turn
from das.worker.debug import JobDebugRecorder, current_recorder, recording
from das.worker.handoff import (
    DEFAULT_HANDOFF_BYTES,
    is_long,
    read_request_tool,
    read_result_tool,
    render_dependency,
    split_summary,
    summary_rule,
)

#: Transport headers naming the LLM that produced a Job_Result (design D2, Req 9.2).
#: They travel outside the codec bytes so a v1 Manager still decodes the payload.
PROVIDER_HEADER = "x-llm-provider"
MODEL_HEADER = "x-llm-model"

#: Phase 8 Req 9.2: a truncated attempt's retry runs with twice this Worker's limit, at most the schema's maximum.
TRUNCATION_RETRY_FACTOR = 2

SYSTEM_PROMPT = (
    "You are a worker agent in a distributed system. Complete the assigned job "
    "instruction. Results of the jobs it depends on are provided for context."
)


def request_note(job: JobDispatchPayload, can_read_request: bool) -> str | None:
    """What the brief says when the goal is cut (Phase 8 Req 19.3): the length, the part shown, and how to read more."""
    if not job.request_text or job.goal is None or len(job.goal) >= len(job.request_text):
        return None
    how = (
        "call read_request with an offset and a length to read any part of it"
        if can_read_request
        else "only this part is available"
    )
    return (
        f"[The overall request is {len(job.request_text)} characters; above are its first {len(job.goal)}; {how}.]"
    )


def build_brief(job: JobDispatchPayload, can_read_request: bool = False, request_file: bool = False) -> str | None:
    """The Job brief (Phase 8 Req 5) as a context block, or ``None`` for a dispatch that carries none. With
    ``request_file`` it says that code run with ``run_python`` can read the whole request as a file (Req 19.6)."""
    lines: list[str] = []
    if job.now:
        lines.append(f"Today's date (UTC): {job.now}")
    if job.role:
        lines.append(f"Your role: {job.role}")
    if job.goal:
        note = request_note(job, can_read_request)
        goal = job.goal + (f"\n{note}" if note else "")
        if request_file:
            size = len(job.request_text or job.goal)
            goal += f"\n[Code you run with run_python can read the whole request ({size} characters) from "
            goal += f"{REQUEST_FILE}.]"
        lines.append(f"Overall request (for context; do only your own job):\n{goal}")
    if job.plan_outline:
        steps = "\n".join(
            f"- {jid}: {text}" + (" (this job)" if jid == job.job_id else "")
            for jid, text in job.plan_outline.items()
        )
        lines.append(f"Plan:\n{steps}")
    if job.requirements:  # Phase 8 Req 13.3
        lines.append("Cover each of these requirements of the request in your result:\n"
                     + "\n".join(f"{n}. {item}" for n, item in enumerate(job.requirements, 1)))
    return "Context:\n" + "\n\n".join(lines) if lines else None


def build_user_message(
    job: JobDispatchPayload,
    handoff_bytes: int | None = None,
    can_read: bool = False,
    can_read_request: bool = False,
    request_file: bool = False,
) -> str:
    """The brief when there is one, then the instruction and every dependency result, labelled by its Job_ID (5.4).

    With ``handoff_bytes`` (Phase 8 Req 11), a longer dependency result is shown shortened (``can_read``: the
    ``read_result`` tool is offered), and a Job that is not a Structured_Job is asked to end a long result with a
    summary.
    """
    brief = build_brief(job, can_read_request, request_file)
    parts = ([brief] if brief else []) + [f"Instruction:\n{job.instruction}"]
    if job.review_feedback:  # Phase 8 Req 9.12
        parts.append(
            "A reviewer sent your previous result for this job back. Do the job again and fix this:\n"
            + job.review_feedback
        )
    if job.done_when:  # Phase 8 Req 9.6
        parts.append("Done when:\n" + "\n".join(f"- {check.strip()}" for check in job.done_when))
    summaries = job.dependency_summaries or {}
    for dep_id in sorted(job.dependency_results):
        parts.append(
            render_dependency(dep_id, job.dependency_results[dep_id], summaries.get(dep_id), handoff_bytes, can_read)
        )
    if handoff_bytes is not None and job.output_schema is None:
        parts.append(summary_rule(handoff_bytes))
    if job.output_schema is not None:  # Phase 6 Req 1.4: only a Structured_Job's prompt changes
        parts.append(
            "Reply with only a JSON value that matches this JSON Schema, and nothing else:\n"
            + json.dumps(job.output_schema, sort_keys=True)
        )
    return "\n\n".join(parts)


def build_correction_message(violation: Violation) -> str:
    """The one corrective request (Req 1.5): names the JSON path and the reason, never the rejected content."""
    return (
        f"Your previous reply did not match the required JSON Schema at {violation.path}: {violation.message}. "
        "Reply again with only a JSON value that matches the schema, and nothing else."
    )


def _llm_failure(provider: object, model: object, reason: object) -> str:
    return f"LLM call failed: provider={provider} model={model} reason={reason}"


class _AttemptFailed(Exception):
    """A structured attempt that fails after spending tokens, so the Job_Result still reports them (Req 1.5, 1.6)."""

    def __init__(self, error: str, usage: TokenUsage, model: str | None = None) -> None:
        super().__init__(error)
        self.error = error
        self.usage = usage
        self.model = model  # the model of the last completion; ``None`` is the provider's own


#: Results whose headers were never asked for (a publish that did not happen) must not pile up.
MAX_REMEMBERED_MODELS = 4096


class JobExecutor:
    """Executes a decoded Job dispatch and builds its Job_Result payload."""

    def __init__(
        self,
        provider: LLMProvider,
        worker_id: str,
        job_timeout: float = 300,
        clock: Clock | None = None,
        capability_models: Mapping[str, str] | None = None,
        tools: ToolRegistry | None = None,
        max_tool_rounds: int = 4,
        max_tool_result_bytes: int = 16_384,
        tool_observer: ToolObserver | None = None,
        handoff_bytes: int | None = DEFAULT_HANDOFF_BYTES,
        report_debug: bool = False,
    ) -> None:
        if not worker_id:
            raise ValueError("worker_id must be non-empty")
        if isinstance(job_timeout, bool) or not job_timeout > 0:
            raise ValueError("job_timeout must be a positive number of seconds")
        self._provider = provider
        #: Phase 6 Req 5: the tools this Worker enabled, and the loop that runs a conversation with them.
        self._tools = tools
        self._tool_loop = (
            ToolLoop(
                provider, tools, max_rounds=max_tool_rounds, max_result_bytes=max_tool_result_bytes,
                observer=tool_observer,
            )
            if tools
            else None
        )
        self._tool_limits = {"max_rounds": max_tool_rounds, "max_result_bytes": max_tool_result_bytes}
        self._tool_observer = tool_observer
        #: Phase 8 Req 11: dependency results longer than this are shortened; ``None`` shows them in full.
        self._handoff_bytes = handoff_bytes
        #: das-trace-debug Req 5.1: ``worker.report_debug``, add a Handoff_Report to the Job_Result.
        self._report_debug = report_debug
        self._worker_id = worker_id
        self._job_timeout = float(job_timeout)
        self._clock: Clock = clock or SystemClock()
        self._capability_models: dict[str, str] = dict(capability_models or {})  # Phase 6 Req 2.2
        #: The model that answered each attempt, until its result headers are built (Req 2.5).
        self._models: OrderedDict[tuple[str, str, int], str] = OrderedDict()

    def retune(self, *, job_timeout: float, handoff_bytes: int | None, report_debug: bool | None = None) -> None:
        """Apply new ``hot`` limits (Console v2 Phase D2b, das-config-store Req 5.3): a Job started after this call
        uses them; a running Job keeps the ones it started with."""
        if isinstance(job_timeout, bool) or not job_timeout > 0:
            raise ValueError("job_timeout must be a positive number of seconds")
        self._job_timeout = float(job_timeout)
        self._handoff_bytes = handoff_bytes
        if report_debug is not None:
            self._report_debug = report_debug

    @property
    def report_debug(self) -> bool:
        return self._report_debug

    @property
    def job_timeout(self) -> float:
        return self._job_timeout

    def result_headers(self) -> dict[str, str]:
        """Headers published with every Job_Result of this executor, whatever its status (D2).

        Token usage itself is already normalized by the adapter (``normalize_usage``,
        D13), so the payload never carries negative counts (Req 9.6).
        """
        return {
            PROVIDER_HEADER: str(self._provider.provider),
            MODEL_HEADER: str(self._provider.params.model),
        }

    def headers_for(self, result: JobResultPayload) -> dict[str, str]:
        """Headers for one Job_Result: the provider and the model that answered it (Phase 6 Req 2.5, D2).

        The model is remembered when the attempt ends and handed out once; a result this executor does not remember
        (it was already asked for, or the attempt never reached a model) gets the provider's own, as in Phase 5.
        """
        headers = self.result_headers()
        model = self._models.pop((result.request_id, result.job_id, result.attempt), None)
        if model is not None:
            headers[MODEL_HEADER] = model
        return headers

    def _remember(self, job: JobDispatchPayload, model: str | None) -> None:
        """Note which model answered ``job``'s attempt; ``None`` is the provider's own, which needs no note."""
        if model is None:
            return
        self._models[(job.request_id, job.job_id, job.attempt)] = model
        while len(self._models) > MAX_REMEMBERED_MODELS:
            self._models.popitem(last=False)

    async def execute(
        self, job: JobDispatchPayload, cancel: asyncio.Event, routing_capability: str | None = None
    ) -> JobResultPayload:
        """Run the attempt; with ``worker.report_debug``, inside its own :class:`JobDebugRecorder`
        (das-trace-debug Req 5.1)."""
        with recording(JobDebugRecorder() if self._report_debug else None):
            return await self._execute(job, cancel, routing_capability)

    async def _execute(
        self, job: JobDispatchPayload, cancel: asyncio.Event, routing_capability: str | None = None
    ) -> JobResultPayload:
        """Run the completion, racing it against the timeout and the cancel event.

        ``routing_capability`` is the Capability whose queue the dispatch came from; its Capability_Model, when one
        is configured, runs the Job (Phase 6 Req 2.2), otherwise the provider's own model does.

        If the calling task itself is cancelled (shutdown), the provider call is
        cancelled too and ``CancelledError`` propagates.
        """
        start = self._clock.monotonic()
        model = self._capability_models.get(routing_capability) if routing_capability is not None else None

        if cancel.is_set():
            return self._result(job, "Cancelled", start, error="job cancelled")

        if job.output_schema is not None:
            reason = check_schema(job.output_schema)  # a Manager validates plans, but never trust the wire (Req 1.1)
            if reason is not None:
                return self._result(job, "Failed", start, error=f"output_schema_invalid: {reason}")

        reader = self._reader(job)
        request_reader = self._request_reader(job)  # Phase 8 Req 19.3
        bound = self._bound_tools(job)  # Phase 8 Req 19.6
        content = build_user_message(
            job, self._handoff_bytes, can_read=reader is not None, can_read_request=request_reader is not None,
            request_file=bool(bound),
        )
        recorder = current_recorder()
        if recorder is not None:
            recorder.note_prompt(job, self._handoff_bytes)
        messages = [ChatMessage(role="user", content=content)]
        limit = self.output_limit(job)
        readers = (*bound, *(r for r in (reader, request_reader) if r is not None))
        call = asyncio.create_task(self._complete(job, messages, model, limit, readers))
        cancelled = asyncio.create_task(cancel.wait())
        try:
            try:
                async with asyncio.timeout(self._job_timeout):
                    done, _ = await asyncio.wait(
                        {call, cancelled}, return_when=asyncio.FIRST_COMPLETED
                    )
            except TimeoutError:
                return self._result(
                    job, "TimedOut", start,
                    error=f"job timed out after {self._job_timeout:g}s",
                )
            if cancelled in done:
                return self._result(job, "Cancelled", start, error="job cancelled")
            try:
                completion: Completion = call.result()
            except _AttemptFailed as exc:
                return self._result(job, "Failed", start, error=exc.error, usage=exc.usage, model=exc.model)
            except LLMCallFailed as exc:
                return self._result(
                    job, "Failed", start, error=_llm_failure(exc.provider, exc.model, exc.reason),
                    model=exc.model if exc.model != self._provider.params.model else None,
                )
            except Exception as exc:  # noqa: BLE001 - any other failure fails the attempt
                return self._result(
                    job, "Failed", start,
                    error=_llm_failure(
                        self._provider.provider, self._provider.params.model, f"{type(exc).__name__}: {exc}"
                    ),
                )
            if completion.truncated:  # a cut-off reply is not a result (Phase 8 Req 6)
                return self._result(
                    job, "Failed", start, usage=completion.usage, model=completion.model,
                    error=f"{OUTPUT_TRUNCATED}: the reply stopped at the output token limit "
                    f"(max_output_tokens={limit or self._provider.params.max_output_tokens})",
                )
            content, summary = (  # Req 11.2: a Structured_Job's content is its JSON value, never split
                split_summary(completion.content) if job.output_schema is None else (completion.content, None)
            )
            return self._result(
                job, "Succeeded", start, content=content, usage=completion.usage, model=completion.model,
                summary=summary,
            )
        finally:
            for task in (call, cancelled):
                if not task.done():
                    task.cancel()
            # Reap both tasks (retrieves any exception) without masking an
            # outer cancellation of this coroutine.
            await asyncio.gather(call, cancelled, return_exceptions=True)

    def _reader(self, job: JobDispatchPayload) -> Tool | None:
        """``read_result`` when a dependency result is shortened and the provider can call tools (Req 11.5)."""
        limit = self._handoff_bytes
        if limit is None or not self._provider.supports_tools:
            return None
        if not any(is_long(content, limit) for content in job.dependency_results.values()):
            return None
        recorder = current_recorder()
        return read_result_tool(job.dependency_results, recorder.note_result_read if recorder is not None else None)

    def _request_reader(self, job: JobDispatchPayload) -> Tool | None:
        """``read_request`` when the dispatch carries the whole Request and the provider can call tools (Req 19.3)."""
        if not job.request_text or not self._provider.supports_tools:
            return None
        recorder = current_recorder()
        return read_request_tool(job.request_text, recorder.note_request_read if recorder is not None else None)

    def _bound_tools(self, job: JobDispatchPayload) -> tuple[Tool, ...]:
        """The Job's tools that take the request text (``run_python``: as a file), bound to this Job's (Req 19.6): the
        whole request when the dispatch carries it, else the goal, which is then the whole request or all there is."""
        text = job.request_text or job.goal
        if not text or self._tools is None:
            return ()
        offered = {spec.name for spec in self._tools.specs_for(job.required_capabilities)}
        return tuple(t.bind(text) for t in self._tools.tools if t.bind is not None and t.spec.name in offered)

    def output_limit(self, job: JobDispatchPayload) -> int | None:
        """This attempt's output token limit: ``None`` (the provider's own) unless the previous attempt was cut off,
        then twice the provider's, at most :data:`MAX_OUTPUT_TOKENS` (Phase 8 Req 9.2)."""
        if not job.retry_after_truncation:
            return None
        return min(self._provider.params.max_output_tokens * TRUNCATION_RETRY_FACTOR, MAX_OUTPUT_TOKENS)

    async def _complete(
        self,
        job: JobDispatchPayload,
        messages: list[ChatMessage],
        model: str | None = None,
        limit: int | None = None,
        readers: tuple[Tool, ...] = (),
    ) -> Completion:
        """One completion, or for a Structured_Job up to two (Req 1.4 to 1.7).

        A reply that does not match gets exactly one corrective completion in the same attempt, on the model that
        answered the first (so a Fallback_Model that rescued it is not asked to fail again). The tokens of both are
        summed into the returned Completion, or into :class:`_AttemptFailed` when the Job fails.

        A Job that requires ``tool-<name>`` Capabilities this Worker enabled runs the tool loop instead (Req 5.5); any
        other Job is the single completion of Phase 5.
        """
        specs = self._tools.specs_for(job.required_capabilities) if self._tools is not None else ()
        if readers:  # Phase 8 Req 11.5, 19.3: this dispatch's own loop, its readers beside the Job's tools
            registry = ToolRegistry([*(self._tools.tools if self._tools is not None else ()), *readers])
            loop = ToolLoop(self._provider, registry, observer=self._tool_observer, **self._tool_limits)
            names = {r.spec.name for r in readers}  # a bound tool replaces the Job's own of the same name (Req 19.6)
            offered = (*(s for s in specs if s.name not in names), *(r.spec for r in readers))
            return await self._complete_with_tools(job, messages, offered, model, limit, loop)
        if specs:
            return await self._complete_with_tools(job, messages, specs, model, limit)
        first = await self._provider.complete(
            SYSTEM_PROMPT, messages, operation="job", model=model, max_output_tokens=limit
        )
        schema = job.output_schema
        if schema is None:
            return first
        verdict = parse_and_validate(first.content, schema)
        if isinstance(verdict, Valid):
            return replace(first, content=verdict.text)
        retry = [
            *messages,
            ChatMessage(role="assistant", content=first.content or "(empty reply)"),
            ChatMessage(role="user", content=build_correction_message(verdict)),
        ]
        try:
            second = await self._provider.complete(
                SYSTEM_PROMPT, retry, operation="job", model=first.model, max_output_tokens=limit, kind="correction"
            )
        except LLMCallFailed as exc:
            failed_model = exc.model if exc.model != self._provider.params.model else None
            raise _AttemptFailed(_llm_failure(exc.provider, exc.model, exc.reason), first.usage, failed_model) from exc
        usage = first.usage + second.usage
        final = parse_and_validate(second.content, schema)
        if isinstance(final, Violation):
            raise _AttemptFailed(f"output_schema_violation: {final.path}: {final.message}", usage, second.model)
        return replace(second, content=final.text, usage=usage)

    async def _complete_with_tools(
        self,
        job: JobDispatchPayload,
        messages: list[ChatMessage],
        specs: tuple[ToolSpec, ...],
        model: str | None,
        limit: int | None = None,
        loop: ToolLoop | None = None,
    ) -> Completion:
        """The tool loop (Req 5.6), then for a Structured_Job the same single corrective completion as without tools."""
        loop = loop or self._tool_loop
        assert loop is not None  # specs are only non-empty when there is a registry
        own_model = self._provider.params.model
        try:
            outcome = await loop.run(SYSTEM_PROMPT, messages, specs, model=model, max_output_tokens=limit)
        except ToolRoundsExceeded as exc:
            raise _AttemptFailed("tool_rounds_exceeded", exc.usage, exc.model) from exc
        except ToolLoopAborted as exc:
            cause = exc.cause
            failed_model = cause.model if cause.model != own_model else None
            error = _llm_failure(cause.provider, cause.model, cause.reason)
            raise _AttemptFailed(error, exc.usage, failed_model) from exc
        schema = job.output_schema
        if schema is None:
            return Completion(outcome.text, outcome.usage, model=outcome.model)
        verdict = parse_and_validate(outcome.text, schema)
        if isinstance(verdict, Valid):
            return Completion(verdict.text, outcome.usage, model=outcome.model)
        return await self._correct_with_tools(
            outcome.turns, specs, schema, verdict, outcome.usage, outcome.model, limit
        )

    async def _correct_with_tools(
        self,
        turns: tuple[Turn, ...],
        specs: tuple[ToolSpec, ...],
        schema: dict[str, Any],
        verdict: Violation,
        spent: TokenUsage,
        model: str | None,
        limit: int | None = None,
    ) -> Completion:
        """One corrective completion on the model that answered (Req 1.5). It is not a tool round: a reply that asks for
        tools again is a violation."""
        conversation: list[Turn] = [*turns, ChatMessage(role="user", content=build_correction_message(verdict))]
        try:
            reply = await self._provider.complete_with_tools(
                SYSTEM_PROMPT, conversation, specs, operation="job", model=model, max_output_tokens=limit,
                kind="correction",
            )
        except LLMCallFailed as exc:
            failed_model = exc.model if exc.model != self._provider.params.model else None
            raise _AttemptFailed(_llm_failure(exc.provider, exc.model, exc.reason), spent, failed_model) from exc
        usage = spent + reply.usage
        answered_by = reply.model if reply.model is not None else model
        final = parse_and_validate(reply.text, schema) if not reply.calls else verdict
        if isinstance(final, Violation):
            raise _AttemptFailed(f"output_schema_violation: {final.path}: {final.message}", usage, answered_by)
        return Completion(final.text, usage, model=answered_by)

    def _result(
        self,
        job: JobDispatchPayload,
        status: JobResultStatus,
        start: float,
        *,
        content: str = "",
        usage: TokenUsage | None = None,
        error: str | None = None,
        model: str | None = None,
        summary: str | None = None,
    ) -> JobResultPayload:
        self._remember(job, model)
        elapsed = self._clock.monotonic() - start
        recorder = current_recorder()
        return JobResultPayload(
            request_id=job.request_id,
            job_id=job.job_id,
            attempt=job.attempt,
            worker_id=self._worker_id,
            status=status,
            content=content,
            error=error,
            usage=usage or TokenUsage.zero(),
            duration_ms=max(0, int(round(elapsed * 1000))),
            summary=summary,
            handoff=recorder.handoff() if recorder is not None else None,  # das-trace-debug Req 5.1
            # das-trace-debug Req 6.1, 6.2: the attempt's LLM calls, as the provider noted them.
            provider=recorder.provider if recorder is not None else None,
            llm_calls=recorder.llm_calls() if recorder is not None else None,
            llm_calls_dropped=recorder.llm_calls_dropped if recorder is not None else 0,
        )


__all__ = [
    "MODEL_HEADER",
    "OUTPUT_TRUNCATED",
    "PROVIDER_HEADER",
    "SYSTEM_PROMPT",
    "JobExecutor",
    "build_brief",
    "build_user_message",
]
