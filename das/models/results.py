"""Message payloads, token usage, and Final_Result models (Req 5.5, 7.5)."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import Field, SerializerFunctionWrapHandler, model_serializer

from das.models.base import DasModel, WithOutputSchema
from das.models.debug import HandoffReport, LLMCallSummary
from das.models.job import JobState


class TokenUsage(DasModel):
    input_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)
    total_tokens: int = Field(default=0, ge=0)

    @classmethod
    def zero(cls) -> TokenUsage:
        return cls()

    def __add__(self, other: TokenUsage) -> TokenUsage:
        return TokenUsage(
            input_tokens=self.input_tokens + other.input_tokens,
            output_tokens=self.output_tokens + other.output_tokens,
            total_tokens=self.total_tokens + other.total_tokens,
        )


#: Error prefix of an attempt whose reply hit the output token limit (Phase 8 Req 6); the retry of such an attempt
#: carries ``retry_after_truncation`` (Req 9.2).
OUTPUT_TRUNCATED = "output_truncated"

#: Characters of a Job_Result summary (Phase 8 Req 11.2).
SUMMARY_LIMIT = 1_000

JobResultStatus = Literal["Succeeded", "Failed", "TimedOut", "Cancelled"]


class JobResultPayload(DasModel):
    """Job_Result published by a Worker for one attempt of a Job (Req 5.5)."""

    request_id: str = Field(min_length=1)
    job_id: str = Field(min_length=1)
    attempt: int = Field(ge=1)
    worker_id: str = Field(min_length=1)
    status: JobResultStatus
    content: str
    error: str | None = None
    usage: TokenUsage
    duration_ms: int = Field(ge=0)
    #: Phase 8 Req 11.2: the Worker's short summary of ``content``, moved out of it; left out of the bytes when unset.
    summary: str | None = Field(default=None, max_length=SUMMARY_LIMIT)
    #: Console v2 Phase C (das-trace-debug Req 5.1): sent only with ``worker.report_debug``; the Manager takes it out
    #: before storing the result (Req 5.3). Left out of the bytes when unset.
    handoff: HandoffReport | None = None
    #: das-trace-debug Req 6.1: with ``worker.report_debug``, the Worker's provider and one LLM_Call_Summary per LLM
    #: call of the attempt (at most 32; ``llm_calls_dropped`` counts the rest). Taken out like ``handoff``.
    provider: str | None = None
    llm_calls: list[LLMCallSummary] | None = None
    llm_calls_dropped: int = Field(default=0, ge=0)

    @model_serializer(mode="wrap")
    def _omit_absent_summary(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data: dict[str, Any] = handler(self)
        for name in ("summary", "handoff", "provider", "llm_calls"):
            if data.get(name) is None:
                data.pop(name, None)
        if not data.get("llm_calls_dropped"):
            data.pop("llm_calls_dropped", None)
        return data

    @property
    def has_debug(self) -> bool:
        """Whether the result carries what the Manager stores apart from it (Req 5.2, 6.3)."""
        return (self.handoff is not None or self.provider is not None or self.llm_calls is not None
                or self.llm_calls_dropped > 0)

    def without_debug(self) -> JobResultPayload:
        """The result as it is stored: without the Worker's debug fields (Req 5.3)."""
        if not self.has_debug:
            return self
        return self.model_copy(update={"handoff": None, "provider": None, "llm_calls": None, "llm_calls_dropped": 0})


class JobDispatchPayload(WithOutputSchema):
    """Job dispatch sent by a Manager; ``dependency_results`` maps dep Job_ID to content.

    ``output_schema`` (Phase 6 Req 1.3) is present only for a Structured_Job. The Job brief (Phase 8 Req 5: ``goal``,
    ``plan_outline``, ``role``, ``now``) is optional, and every unset field is left out of the bytes."""

    request_id: str = Field(min_length=1)
    job_id: str = Field(min_length=1)
    attempt: int = Field(ge=1)
    instruction: str = Field(min_length=1)
    required_capabilities: list[str] = Field(min_length=1)
    dependency_results: dict[str, str] = Field(default_factory=dict)
    goal: str | None = None
    plan_outline: dict[str, str] | None = None
    role: str | None = None
    now: str | None = None
    #: Phase 8 Req 9.2: the previous attempt was cut off at the output limit; this one runs with twice the limit.
    retry_after_truncation: bool = False
    #: Phase 8 Req 9.6: the planned Job's acceptance criteria.
    done_when: list[str] | None = None
    #: Phase 8 Req 9.12: a reviewer sent the previous result back with this feedback.
    review_feedback: str | None = None
    #: Phase 8 Req 11.3: the summaries of the dependency results that have one.
    dependency_summaries: dict[str, str] | None = None
    #: Phase 8 Req 13.3: the requirements this Job must cover (all of them for the final Job).
    requirements: list[str] | None = None
    #: Phase 8 Req 19.2: the whole Request prompt when ``goal`` is cut, for the ``read_request`` tool.
    request_text: str | None = None

    @model_serializer(mode="wrap")
    def _omit_absent_output_schema(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        # Same name as the base serializer, which this replaces: it also leaves out the unset brief fields.
        data: dict[str, Any] = handler(self)
        for name in ("output_schema", "goal", "plan_outline", "role", "now", "done_when", "review_feedback",
                     "dependency_summaries", "requirements", "request_text"):
            if data.get(name) is None:
                data.pop(name, None)
        if not data.get("retry_after_truncation"):
            data.pop("retry_after_truncation", None)
        return data


class ControlPayload(DasModel):
    command: Literal["cancel_job", "cancel_request"]
    request_id: str = Field(min_length=1)
    job_id: str | None = None


class HeartbeatPayload(DasModel):
    agent_id: str = Field(min_length=1)
    role: Literal["manager", "worker", "gateway"]
    capabilities: list[str] = Field(default_factory=list)


class JobReport(DasModel):
    """Per-Job entry of a Final_Result (Req 7.5). ``worker_id`` is None if no worker ran it."""

    job_id: str
    state: JobState
    worker_id: str | None = None
    input_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)


class FailureEntry(DasModel):
    """Entry for a Job that ended Failed, Skipped, or Cancelled (Req 7.2)."""

    job_id: str
    state: JobState
    reason: str


class FinalResult(DasModel):
    summary: str | None = None
    jobs: list[JobReport]
    failures: list[FailureEntry] = Field(default_factory=list)
    summarizer_usage: TokenUsage = Field(default_factory=TokenUsage)
    error: str | None = None
