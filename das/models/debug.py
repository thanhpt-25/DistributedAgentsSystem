"""What a Job was told and what it was handed (Console v2 Phase C, das-trace-debug Req 4, 5).

A Brief_Record is what the Manager notes about the brief of one dispatch; the Gateway rebuilds the brief's text from
the stored Request with it. A Handoff_Report is what the Worker notes about the dependency results of one attempt: how
large each was, how it was shown, and how often the Job read more. A Job_Debug_Record is what the Manager stores from a
Job_Result for one attempt. None of them holds text of a result, a summary or the Request (Req 5.5).
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import Field, SerializerFunctionWrapHandler, model_serializer

from das.models.base import DasModel
from das.models.plan import JOB_ID_PATTERN

#: Characters of the role a Brief_Record keeps: a Capability name (``CAPABILITY_PATTERN``) fits whole.
BRIEF_ROLE_LIMIT = 64
#: Bytes of a Brief_Record at most (Req 4.1).
BRIEF_RECORD_LIMIT = 512
#: Dependencies a Worker lists at most in a Handoff_Report: a plan holds at most 100 Jobs (``limits.max_jobs``).
HANDOFF_DEPS_LIMIT = 100
#: LLM_Call_Summaries a Worker sends at most per attempt (Req 6.2); it counts the rest in ``llm_calls_dropped``.
LLM_CALLS_LIMIT = 32
#: Bytes of a Job_Debug_Record at most (Req 6.2, 8.5): a Manager stores none that is larger.
JOB_DEBUG_RECORD_LIMIT = 8_192

#: How ``render_dependency`` showed a dependency result (Phase 8 Req 11.4).
ShownAs = Literal["full", "summary", "head"]


class BriefRecord(DasModel):
    """The brief of one dispatch, stored in ``das:req:{rid}:briefs`` under ``{job_id}:{attempt}`` (Req 4.1).

    ``goal_chars`` is the length of the goal that was sent; ``request_text_sent`` says the dispatch carried the whole
    prompt for ``read_request``; ``review_feedback`` says it carried the reviewer's feedback, which the Job record
    keeps."""

    job_id: str = Field(pattern=JOB_ID_PATTERN)
    attempt: int = Field(ge=1)
    role: str = Field(max_length=BRIEF_ROLE_LIMIT)
    now: str = Field(pattern=r"^\d{4}-\d{2}-\d{2}$")
    goal_chars: int = Field(ge=0)
    request_text_sent: bool = False
    review_feedback: bool = False
    retry_after_truncation: bool = False


class HandoffDep(DasModel):
    """One dependency result as the Job saw it (Req 5.1): sizes in UTF-8 bytes, never its text."""

    job_id: str = Field(pattern=JOB_ID_PATTERN)
    bytes: int = Field(ge=0)
    shown: ShownAs
    shown_bytes: int = Field(ge=0)
    reads: int = Field(default=0, ge=0)


class HandoffReport(DasModel):
    """The Worker's Handoff_Report of one attempt (Req 5.1): every dependency, and the calls of ``read_request``.

    No length limit here, so a Job_Result is never lost over its report: the Manager checks the size of the record it
    stores (Req 8.5)."""

    deps: list[HandoffDep] = Field(default_factory=list)
    request_reads: int = Field(default=0, ge=0)


#: What a Job's LLM call was for (Req 6.1).
LLMCallKindName = Literal["completion", "tool_round", "correction"]


class LLMCallSummary(DasModel):
    """One LLM call of an attempt, as the Worker saw it (Req 6.1): never a prompt, a reply, a tool argument, a tool
    result or an error message (Req 6.6). ``outcome`` is the label of Phase 2 Req 4.1."""

    kind: LLMCallKindName
    model: str = Field(min_length=1, max_length=128)
    fallback: bool = False
    duration_ms: int = Field(ge=0)
    input_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)
    retries: int = Field(default=0, ge=0)
    outcome: Literal["success", "rate_limited", "transient_error", "timeout", "non_transient_error"]
    tool_calls: int = Field(default=0, ge=0)


class JobDebugRecord(DasModel):
    """What the Manager stores from a Job_Result, in ``das:req:{rid}:debug`` under ``{job_id}:{attempt}`` (Req 5.2).

    Every unset field is left out of the bytes."""

    job_id: str = Field(pattern=JOB_ID_PATTERN)
    attempt: int = Field(ge=1)
    handoff: HandoffReport | None = None
    #: Req 6.1: the Worker's provider, once, and its calls in order.
    provider: str | None = Field(default=None, max_length=64)
    llm_calls: list[LLMCallSummary] | None = None
    llm_calls_dropped: int = Field(default=0, ge=0)

    @model_serializer(mode="wrap")
    def _omit_absent(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data: dict[str, Any] = handler(self)
        for name in ("handoff", "provider", "llm_calls"):
            if data.get(name) is None:
                data.pop(name, None)
        if not data.get("llm_calls_dropped"):
            data.pop("llm_calls_dropped", None)
        return data

    def refusal(self) -> str | None:
        """Why a Manager must not store this record (Req 6.2, 8.5), or ``None``; never its content."""
        if self.llm_calls is not None and len(self.llm_calls) > LLM_CALLS_LIMIT:
            return f"{len(self.llm_calls)} llm calls, over {LLM_CALLS_LIMIT}"
        size = len(self.model_dump_json().encode())
        if size > JOB_DEBUG_RECORD_LIMIT:
            return f"{size} bytes, over {JOB_DEBUG_RECORD_LIMIT}"
        return None


__all__ = [
    "BRIEF_RECORD_LIMIT",
    "BRIEF_ROLE_LIMIT",
    "HANDOFF_DEPS_LIMIT",
    "JOB_DEBUG_RECORD_LIMIT",
    "LLM_CALLS_LIMIT",
    "BriefRecord",
    "HandoffDep",
    "HandoffReport",
    "JobDebugRecord",
    "LLMCallKindName",
    "LLMCallSummary",
    "ShownAs",
]
