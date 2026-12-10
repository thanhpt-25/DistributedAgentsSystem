"""Planner: LLM decomposition of a Request into a Job_Plan (Requirement 3).

``Planner.plan`` never touches the State_Store. It returns a :data:`PlanOutcome` and
the Manager_Agent persists the plan (3.9) or fails the Request (3.6, 3.10, 3.11).

Flow:

1. No advertised Capabilities -> :class:`NoCapabilities`, with no LLM call (3.10).
2. Send the planning prompt: the Request prompt, the advertised Capability list, the
   Job_Plan JSON schema, and ``max_jobs`` (3.1, 3.3).
3. Parse and validate the output (3.4). On failure, send a corrected-plan request that
   names every failed check, keeping the conversation so the LLM sees its previous
   output (3.5). At most ``planning_retries + 1`` attempts in total.
4. Return :class:`PlanAccepted` or :class:`PlanRejected` with the last attempt's
   failed checks (3.6). A provider failure (``LLMCallFailed``) is returned as
   :class:`PlanLLMFailed` (3.11).

Every outcome carries ``usages``: one UsageRecord (operation ``plan``) for every
attempt whose LLM call returned a completion, including attempts whose output was
rejected (Phase 2 Req 9.1). The Manager persists them with the plan or the failure.
"""
from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Final, Protocol, Union

from das.config.schema import CODE_EXECUTION
from das.llm.base import ChatMessage, Completion
from das.llm.errors import LLMCallFailed
from das.manager.attempts import AttemptHook, no_attempt_hook
from das.manager.llm_usage import usage_record
from das.models.plan import JobPlan
from das.models.results import TokenUsage
from das.models.usage import LLMOperation, UsageRecord
from das.plan.codec import plan_json_schema_text
from das.observability import get_logger
from das.plan.replan import ReplanContext, job_definition, replan_issues
from das.plan.triage import direct_plan, single_plan
from das.plan.validate import (
    MAX_MAX_JOBS,
    MIN_MAX_JOBS,
    CheckFailure,
    CheckIssue,
    validate_plan_text,
)

log = get_logger("das.manager.planner")

#: Phase 8 Req 17.5: prompts shorter than this go straight to the direct answer when ``triage_fast`` is set.
TRIAGE_FAST_CHARS: Final = 300
#: Phase 8 Req 19.4: with ``triage_excerpt``, the first planning call for a prompt longer than ``TRIAGE_EXCERPT_MIN``
#: shows its first and last ``TRIAGE_EXCERPT_CHARS`` characters only.
TRIAGE_EXCERPT_CHARS: Final = 4_000
TRIAGE_EXCERPT_MIN: Final = 12_000
MIN_PLANNING_RETRIES: Final = 0
MAX_PLANNING_RETRIES: Final = 5
MIN_MAX_REPLANS: Final = 0
MAX_MAX_REPLANS: Final = 3
NO_CAPABILITIES_MESSAGE: Final = "no Worker_Agent Capabilities are available"
#: ``error.type`` of a planning attempt (and Request) whose plan was rejected (Req 6.10).
PLAN_REJECTED_CODE: Final = "PlanRejected"
#: Characters of a Job result or error shown to the Planner when it replans (Phase 6 Req 3.3): enough to see what
#: happened, bounded so a long result cannot fill the prompt.
RESULT_EXCERPT_LIMIT: Final = 2048
#: Phase 8 Req 9.5: the rule that asks for acceptance criteria.
DONE_WHEN_RULE: Final = (
    "- For each job whose result can be checked, add done_when: 1 to 3 short checks, one line each, that its result "
    "must meet (for example \"names the root cause\" or \"gives the corrected code\"). Omit it for trivial jobs.\n"
)
#: Phase 8 Req 13.2: the requirements checklist.
REQUIREMENTS_RULE: Final = (
    "- Add requirements to the plan: 1 to 8 short items, one line each, that together cover every part of the request "
    "(each question asked, each deliverable, each constraint such as a format, a length or a date). On each job that "
    "is not final, add serves: the numbers (from 1) of the requirements its result helps with. The final job is given "
    "the whole list.\n"
)


class CompletionClient(Protocol):
    """What the Planner needs from :class:`das.llm.retry.LLMProvider`."""

    async def complete(
        self, system: str, messages: Sequence[ChatMessage], *, operation: LLMOperation
    ) -> Completion: ...


@dataclass(frozen=True, slots=True)
class PlannerConfig:
    """Planning limits from the Agent_Config ``limits`` section (3.1, 3.5)."""

    max_jobs: int = 10
    planning_retries: int = 2
    #: How often the Manager may replace the Jobs that failed with a new plan (Phase 6 Req 3.1); 0 is off.
    max_replans: int = 0
    #: Phase 8 Req 10: the Planner may answer a one-step request with ``{"mode": "single", "capability": ...}``.
    triage: bool = True
    #: Phase 8 Req 17.5: with ``triage``, a prompt shorter than :data:`TRIAGE_FAST_CHARS` skips the planning call and
    #: is answered directly. Off here; the deployed default, ``planner.triage_fast``, is on (Req 19.7).
    triage_fast: bool = False
    #: Phase 8 Req 19.4: with ``triage``, the first planning call sees only the start and the end of a prompt longer
    #: than :data:`TRIAGE_EXCERPT_MIN`. Off by default (Req 19.5).
    triage_excerpt: bool = False

    def __post_init__(self) -> None:
        for name, value, lo, hi in (
            ("max_jobs", self.max_jobs, MIN_MAX_JOBS, MAX_MAX_JOBS),
            ("planning_retries", self.planning_retries, MIN_PLANNING_RETRIES, MAX_PLANNING_RETRIES),
            ("max_replans", self.max_replans, MIN_MAX_REPLANS, MAX_MAX_REPLANS),
        ):
            if isinstance(value, bool) or not isinstance(value, int):
                raise TypeError(f"{name} must be an int, got {type(value).__name__}")
            if not lo <= value <= hi:
                raise ValueError(f"{name} must be in {lo}..{hi}, got {value}")

    @property
    def max_attempts(self) -> int:
        return self.planning_retries + 1


# --------------------------------------------------------------------------- outcomes


@dataclass(frozen=True, slots=True)
class PlanAccepted:
    plan: JobPlan
    attempts: int
    usage: TokenUsage
    usages: tuple[UsageRecord, ...] = ()


@dataclass(frozen=True, slots=True)
class PlanRejected:
    """No valid plan after the final attempt; ``issues`` belong to the last attempt."""

    issues: tuple[CheckIssue, ...]
    attempts: int
    usage: TokenUsage
    usages: tuple[UsageRecord, ...] = ()

    @property
    def failed_checks(self) -> frozenset[CheckFailure]:
        return frozenset(issue.check for issue in self.issues)

    @property
    def error_message(self) -> str:
        """Request error text naming the checks the last attempt failed (3.6)."""
        checks = ", ".join(sorted(c.value for c in self.failed_checks))
        return (
            f"planning failed after {self.attempts} attempt(s); "
            f"last attempt failed checks: {checks}"
        )


@dataclass(frozen=True, slots=True)
class NoCapabilities:
    """The Agent_Registry advertised zero Capabilities; no LLM call was made (3.10)."""

    error_message: str = NO_CAPABILITIES_MESSAGE

    @property
    def usages(self) -> tuple[UsageRecord, ...]:
        return ()


def llm_failure_message(exc: LLMCallFailed) -> str:
    """Request error text with the provider, model, and reason (3.11)."""
    return f"planning LLM call failed: provider={exc.provider} model={exc.model} reason={exc.reason}"


@dataclass(frozen=True, slots=True)
class PlanLLMFailed:
    """The provider failed for good on some attempt (3.11).

    ``usages`` holds the UsageRecords of the earlier attempts that did return a
    completion (Phase 2 Req 9.1); the failed call itself has none.
    """

    error: LLMCallFailed
    usages: tuple[UsageRecord, ...] = field(default=())

    @property
    def error_message(self) -> str:
        return llm_failure_message(self.error)


PlanOutcome = Union[PlanAccepted, PlanRejected, NoCapabilities, PlanLLMFailed]


# --------------------------------------------------------------------------- prompts

SYSTEM_PROMPT: Final = (
    "You are the planner of a distributed agent system. You decompose a user's request "
    "into a small DAG of independent jobs that specialized workers execute in parallel. "
    "Reply with a single JSON object that conforms to the given JSON schema and nothing else."
)


def _today_line(today: str | None) -> str:
    """Today's date for the model (Phase 8 Req 5), or nothing when the caller has none."""
    return f"Today's date (UTC): {today}\n\n" if today else ""


def capability_lines(capabilities: frozenset[str], descriptions: Mapping[str, str] | None = None) -> str:
    """One line per advertised Capability, with its description when a Worker gave one (Phase 8 Req 8)."""
    known = descriptions or {}
    return "\n".join(f"- {c}: {known[c]}" if known.get(c) else f"- {c}" for c in sorted(capabilities))


TRIAGE_RULE: Final = (
    "\nOne-step requests: when the request can be answered well in a single step (a factual question, a short "
    "explanation, a calculation, a small rewrite or fix), do not plan. If it can be answered in one reply with no "
    'tools and no code to run, reply instead with exactly {"mode": "direct"} and nothing else; the request is then '
    "answered in one call. If it needs a worker capability (tools, running code), reply instead with exactly "
    '{"mode": "single", "capability": "<one advertised capability>"}; that worker then gets the request as written '
    "and its answer goes to the user. Plan jobs when the request has distinct parts, needs different capabilities, "
    "or asks for a deliverable built from several pieces.\n"
)


def build_planning_prompt(
    prompt: str,
    capabilities: frozenset[str],
    max_jobs: int,
    today: str | None = None,
    descriptions: Mapping[str, str] | None = None,
    triage: bool = False,
) -> str:
    """The first planning message: request, advertised Capabilities (with their cards), schema, max_jobs, date, and
    with ``triage`` the one-step rule (Phase 8 Req 10.1)."""
    caps = capability_lines(capabilities, descriptions)
    return (
        "Decompose the request below into a Job_Plan.\n\n"
        "Rules:\n"
        f"- The plan must contain between 1 and {max_jobs} jobs.\n"
        "- Each job_id must be unique within the plan.\n"
        "- Each instruction must be non-empty and self-contained.\n"
        "- Each job must require at least one capability, chosen only from the "
        "advertised capabilities listed below.\n"
        "- depends_on lists job_ids of jobs in this plan whose results the job needs; "
        "a job must not depend on itself and dependencies must not form a cycle.\n"
        "- Add output_schema only when the request explicitly requires machine-readable JSON matching a schema.\n"
        "- For prose, stories, reviews, summaries, or other ordinary text, omit "
        "output_schema, even if a string schema could be written.\n"
        "- When the request needs one synthesized deliverable (a memo, report, review or answer that combines the "
        "other jobs' results), make the job that writes it depend on them and set \"final\": true on it. Its result "
        "is delivered to the user as written, so its instruction must ask for the complete answer. Mark at most "
        "one job final; no job may depend on it. Omit final when no single job writes the answer.\n"
        f"{DONE_WHEN_RULE}"
        f"{REQUIREMENTS_RULE}"
        f"{TRIAGE_RULE if triage else ''}\n"
        f"Advertised capabilities:\n{caps}\n\n"
        f"Job_Plan JSON schema:\n{plan_json_schema_text()}\n\n"
        f"{_today_line(today)}"
        f"Request:\n{prompt}"
    )


def build_correction_prompt(
    issues: Sequence[CheckIssue], capabilities: frozenset[str], max_jobs: int
) -> str:
    """A corrected-plan request naming every failed check of the previous output (3.5)."""
    checks = sorted({i.check for i in issues}, key=lambda c: c.value)
    lines = "\n".join(f"- {c.value}" for c in checks)
    details = "\n".join(f"- {issue}" for issue in issues)
    caps = ", ".join(sorted(capabilities))
    return (
        "Your previous Job_Plan is invalid.\n\n"
        f"Failed checks:\n{lines}\n\n"
        f"Details:\n{details}\n\n"
        f"Return a corrected Job_Plan as a single JSON object conforming to the schema, "
        f"with between 1 and {max_jobs} jobs and capabilities only from: {caps}."
    )


def _excerpt(text: str) -> str:
    return text if len(text) <= RESULT_EXCERPT_LIMIT else text[:RESULT_EXCERPT_LIMIT] + "\n[truncated]"


#: ``error`` of a Job whose tool loop ran out of rounds (Worker ``executor``); retrying the same Job rarely helps.
TOOL_ROUNDS_EXCEEDED: Final = "tool_rounds_exceeded"


def escalation_rule(capabilities: frozenset[str], context: ReplanContext) -> str:
    """Req 20.1, Worker escalation: tell the Planner what a ``tool_rounds_exceeded`` failure means and where to send
    the work instead; empty when no failed Job ran out of tool rounds."""
    if not any((f.error or "").startswith(TOOL_ROUNDS_EXCEEDED) for f in context.failed):
        return ""
    if CODE_EXECUTION in capabilities:
        return (
            f"- A job that failed with {TOOL_ROUNDS_EXCEEDED} needed more tool calls than a job is allowed. Give its "
            f"work to a job that requires {CODE_EXECUTION}, which computes it in one program, instead of "
            "repeating it.\n"
        )
    return (
        f"- A job that failed with {TOOL_ROUNDS_EXCEEDED} needed more tool calls than a job is allowed. Split its "
        "work into smaller jobs instead of repeating it.\n"
    )


def build_replan_prompt(
    prompt: str,
    capabilities: frozenset[str],
    max_jobs: int,
    context: ReplanContext,
    today: str | None = None,
    descriptions: Mapping[str, str] | None = None,
) -> str:
    """The first replanning message (Phase 6 Req 3.3): the Request, what succeeded and what failed, and the rules."""
    caps = capability_lines(capabilities, descriptions)
    succeeded = "\n\n".join(
        f"{json.dumps(job_definition(s.job), ensure_ascii=False)}\nResult:\n{_excerpt(s.result)}"
        for s in context.succeeded
    ) or "(none)"
    failed = "\n\n".join(
        f"job_id {json.dumps(f.job.job_id)}: {f.job.instruction}\n"
        f"Capabilities: {', '.join(f.job.capabilities)}\n"
        f"Error: {_excerpt(f.error or 'it did not run, because a job it depends on failed')}"
        for f in context.failed
    ) or "(none)"
    return (
        "The request below was planned and executed, but some jobs failed. "
        "Produce a new Job_Plan that finishes the work.\n\n"
        "Rules:\n"
        "- Keep every succeeded job exactly as given below (same job_id, instruction, capabilities, depends_on "
        "and output_schema) and list it once.\n"
        "- Replace every failed job with new jobs. Give each new job a job_id that was not used before by any "
        "job of this request, failed jobs included.\n"
        "- Include at least one new job. New jobs may depend on succeeded jobs and on each other.\n"
        f"- The whole plan, succeeded jobs included, must contain between 1 and {max_jobs} jobs.\n"
        "- New jobs must require only capabilities from the advertised list below.\n"
        f"{DONE_WHEN_RULE}"
        f"{escalation_rule(capabilities, context)}\n"
        f"Advertised capabilities:\n{caps}\n\n"
        f"Succeeded jobs (keep exactly), with their results:\n{succeeded}\n\n"
        f"Failed jobs (replace):\n{failed}\n\n"
        f"Job_Plan JSON schema:\n{plan_json_schema_text()}\n\n"
        f"{_today_line(today)}"
        f"Request:\n{prompt}"
    )


def excerpt(prompt: str) -> str:
    """The start and the end of a long prompt for the triage call (Req 19.4), with its total length; a prompt of at
    most :data:`TRIAGE_EXCERPT_MIN` characters is returned whole."""
    if len(prompt) <= TRIAGE_EXCERPT_MIN:
        return prompt
    omitted = len(prompt) - 2 * TRIAGE_EXCERPT_CHARS
    return (
        f"{prompt[:TRIAGE_EXCERPT_CHARS]}\n\n[... {omitted} characters omitted here. The request is {len(prompt)} "
        f"characters long; only its first and last {TRIAGE_EXCERPT_CHARS} are shown to you. A direct answer and every "
        f"job receive the whole request, so decide from what it asks, not from what is missing here ...]\n\n"
        f"{prompt[-TRIAGE_EXCERPT_CHARS:]}"
    )


# --------------------------------------------------------------------------- planner


def _add_usage(a: TokenUsage, b: TokenUsage) -> TokenUsage:
    return TokenUsage(
        input_tokens=a.input_tokens + b.input_tokens,
        output_tokens=a.output_tokens + b.output_tokens,
        total_tokens=a.total_tokens + b.total_tokens,
    )


class Planner:
    def __init__(self, llm: CompletionClient) -> None:
        self._llm = llm

    async def plan(
        self,
        prompt: str,
        capabilities: frozenset[str],
        cfg: PlannerConfig,
        *,
        on_attempt: AttemptHook = no_attempt_hook,
        today: str | None = None,
        descriptions: Mapping[str, str] | None = None,
    ) -> PlanOutcome:
        """Plan ``prompt`` against the advertised ``capabilities`` (Req 3.1-3.6, 3.10, 3.11).

        A provider failure after its own retries is returned as :class:`PlanLLMFailed`.
        ``on_attempt`` wraps every planning attempt (the driver's ``manager.plan`` Span,
        Phase 2 Req 6.3); a rejected or failed attempt is reported through
        ``observer.fail`` (Req 6.10).
        """
        advertised = frozenset(capabilities)
        if not advertised:
            return NoCapabilities()
        if cfg.triage and cfg.triage_fast and len(prompt) < TRIAGE_FAST_CHARS:  # Phase 8 Req 17.5
            log.info("request_triaged", mode="direct", fast=True)
            return PlanAccepted(direct_plan(advertised), 0, TokenUsage.zero())
        shown = excerpt(prompt) if cfg.triage and cfg.triage_excerpt else prompt  # Phase 8 Req 19.4
        return await self._converse(
            build_planning_prompt(shown, advertised, cfg.max_jobs, today, descriptions, cfg.triage),
            advertised,
            advertised,
            cfg,
            on_attempt,
            None,
            (lambda text: single_plan(text, prompt, advertised)) if cfg.triage else None,
        )

    async def replan(
        self,
        prompt: str,
        capabilities: frozenset[str],
        context: ReplanContext,
        cfg: PlannerConfig,
        *,
        on_attempt: AttemptHook = no_attempt_hook,
        today: str | None = None,
        descriptions: Mapping[str, str] | None = None,
    ) -> PlanOutcome:
        """Plan again after Jobs failed: keep every Succeeded Job exactly, replace the rest (Phase 6 Req 3.3).

        The same attempts and correction loop as :meth:`plan`. A candidate must also pass
        :func:`das.plan.replan.replan_issues`: it keeps each Succeeded Job unchanged, gives the new Jobs fresh ids and
        advertised Capabilities, and has at least one new Job. The Capabilities of the Succeeded Jobs are accepted
        as they are, even when no Worker advertises them any more.
        """
        advertised = frozenset(capabilities)
        if not advertised:
            return NoCapabilities()
        return await self._converse(
            build_replan_prompt(prompt, advertised, cfg.max_jobs, context, today, descriptions),
            advertised,
            advertised | context.kept_capabilities,
            cfg,
            on_attempt,
            lambda plan: replan_issues(plan, context, advertised),
        )

    async def _converse(
        self,
        first_message: str,
        advertised: frozenset[str],
        allowed: frozenset[str],
        cfg: PlannerConfig,
        on_attempt: AttemptHook,
        extra_issues: Callable[[JobPlan], list[CheckIssue]] | None,
        single: Callable[[str], JobPlan | tuple[CheckIssue, ...] | None] | None = None,
    ) -> PlanOutcome:
        """The attempts: ask, validate (``allowed`` Capabilities, then ``extra_issues``), correct, up to the limit."""
        messages: list[ChatMessage] = [ChatMessage("user", first_message)]
        usage = TokenUsage.zero()
        usages: list[UsageRecord] = []
        issues: tuple[CheckIssue, ...] = ()
        for attempt in range(1, cfg.max_attempts + 1):
            with on_attempt(attempt) as observer:
                try:
                    reply = await self._llm.complete(SYSTEM_PROMPT, messages, operation="plan")
                except LLMCallFailed as exc:
                    observer.fail(type(exc).__name__)
                    return PlanLLMFailed(exc, tuple(usages))
                usage = _add_usage(usage, reply.usage)
                usages.append(usage_record(self._llm, "plan", reply))
                triaged = single(reply.content) if single is not None else None  # Phase 8 Req 10.2, 10.3
                if isinstance(triaged, JobPlan):
                    job = triaged.jobs[0]
                    log.info("request_triaged", mode="direct" if job.direct else "single",
                             capability=job.capabilities[0])
                    return PlanAccepted(triaged, attempt, usage, tuple(usages))
                result = validate_plan_text(reply.content, allowed, cfg.max_jobs)
                found = result.issues if triaged is None else triaged
                if triaged is None and result.plan is not None and extra_issues is not None:
                    found = tuple(extra_issues(result.plan))
                if not found:
                    assert result.plan is not None
                    return PlanAccepted(result.plan, attempt, usage, tuple(usages))
                observer.fail(PLAN_REJECTED_CODE)
            issues = found
            if attempt < cfg.max_attempts:
                messages.append(ChatMessage("assistant", reply.content))
                messages.append(
                    ChatMessage("user", build_correction_prompt(issues, advertised, cfg.max_jobs))
                )
        return PlanRejected(issues, cfg.max_attempts, usage, tuple(usages))


__all__ = [
    "NO_CAPABILITIES_MESSAGE",
    "TRIAGE_EXCERPT_CHARS",
    "TRIAGE_EXCERPT_MIN",
    "PLAN_REJECTED_CODE",
    "RESULT_EXCERPT_LIMIT",
    "TOOL_ROUNDS_EXCEEDED",
    "SYSTEM_PROMPT",
    "CompletionClient",
    "NoCapabilities",
    "PlanAccepted",
    "PlanLLMFailed",
    "PlanOutcome",
    "PlanRejected",
    "Planner",
    "PlannerConfig",
    "excerpt",
    "build_correction_prompt",
    "capability_lines",
    "build_planning_prompt",
    "build_replan_prompt",
    "escalation_rule",
    "llm_failure_message",
]
