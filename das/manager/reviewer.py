"""The reviewer (das-agent-collaboration P2.1; Phase 8 Req 9.7 to 9.16): a clean-context second look at a Job result.

``reviewed_jobs``, ``build_review_prompt`` and ``read_verdict`` are pure. :class:`Reviewer` makes one LLM call
(operation ``review``) on the Manager's provider. It sees the Job's instruction, its ``done_when`` checks and the
result, plus (Phase 8 Req 13.4) the Request, today's date and, for the final Job, the requirements checklist; never
the plan, a Worker's conversation or another Job's result.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Final, Literal

from das.llm.base import ChatMessage
from das.llm.errors import LLMCallFailed
from das.llm.retry import LLMProvider
from das.manager.llm_usage import usage_record
from das.models.plan import JobPlan
from das.models.usage import UsageRecord
from das.structured.validate import Valid, parse_and_validate

ReviewPolicy = Literal["off", "final", "all"]
REVIEW_POLICIES: Final[tuple[ReviewPolicy, ...]] = ("off", "final", "all")
Verdict = Literal["pass", "rework", "fail", "error"]
VERDICTS: Final[tuple[Verdict, ...]] = ("pass", "rework", "fail", "error")

#: Characters of the result shown to the reviewer; a longer one is cut and the reviewer is told.
RESULT_LIMIT: Final = 24_000
#: Phase 8 Req 19.1: default of ``review.max_request_chars``, the characters of the Request shown as context.
REQUEST_LIMIT: Final = 400_000
#: Characters of feedback kept (it travels in the rework dispatch and in a failure reason).
FEEDBACK_LIMIT: Final = 2_000

VERDICT_SCHEMA: Final[dict[str, Any]] = {
    "type": "object",
    "required": ["verdict", "feedback"],
    "properties": {
        "verdict": {"enum": ["pass", "rework", "fail"]},
        "feedback": {"type": "string"},
    },
}

SYSTEM_PROMPT: Final = (
    "You review one result produced by a worker for one instruction. Judge only whether the result does what the "
    "instruction asks and meets the listed checks; do not redo the work. Reply with a single JSON object and nothing "
    'else: {"verdict": "pass" | "rework" | "fail", "feedback": "<what is wrong and how to fix it, or empty>"}. '
    "Use pass when the result is usable as it is, rework when it is on the right track but misses a check or has a "
    "fixable error, and fail only when it is wrong or off-task so that redoing it with feedback will not help."
)


def reviewed_jobs(plan: JobPlan, policy: ReviewPolicy) -> frozenset[str]:
    """The Job_IDs a policy reviews (Req 9.8): all, none, or the final Job (else every Job nothing depends on)."""
    if policy == "all":
        return frozenset(plan.job_ids())
    if policy != "final":
        return frozenset()
    finals = [j.job_id for j in plan.jobs if j.final]
    if finals:
        return frozenset(finals)
    needed = {dep for j in plan.jobs for dep in j.depends_on}
    return frozenset(j.job_id for j in plan.jobs if j.job_id not in needed)


@dataclass(frozen=True, slots=True)
class ReviewContext:
    """What a review sees beyond the Job (Phase 8 Req 13.4): the Request, today's date, the final Job's checklist."""

    request: str
    today: str
    requirements: tuple[str, ...] | None = None


def _cut(text: str, what: str) -> str:
    return text if len(text) <= RESULT_LIMIT else text[:RESULT_LIMIT] + f"\n[{what} cut for review]"


def _request_part(request: str, limit: int) -> str:
    """The Request as review context (Req 19.1): whole up to ``limit``, else its start, where it was cut, and the rule
    that the unseen part is no reason to send a result back."""
    if len(request) <= limit:
        return "Original request (context; judge the result against its own instruction):\n" + request
    return (
        "Original request (context; judge the result against its own instruction). It is cut: shown are characters "
        f"0 to {limit} of {len(request)}:\n{request[:limit]}\n[request cut for review at character {limit} of "
        f"{len(request)}]\nThe result may rely on the part of the request you cannot see. Do not choose rework or "
        "fail only because a claim cannot be checked against the part shown."
    )


def build_review_prompt(
    instruction: str,
    done_when: Sequence[str] | None,
    content: str,
    context: ReviewContext | None = None,
    request_limit: int = REQUEST_LIMIT,
) -> str:
    """The one user message of a review: the instruction, the checks, and the result (cut at :data:`RESULT_LIMIT`);
    with ``context``, first the Request (whole up to ``request_limit``, Req 19.1) and today's date, and the
    requirements the result must cover."""
    checks = "\n".join(f"- {c.strip()}" for c in done_when) if done_when else "(none given)"
    parts: list[str] = []
    if context is not None:
        parts.append(
            f"Today's date (UTC): {context.today}. Any date or year the result gives as current, or works out from "
            "today, must agree with it; if one does not, the verdict is rework and the feedback says so."
        )
        parts.append(_request_part(context.request, request_limit))
    parts.append(f"Instruction:\n{instruction}\n\nChecks:\n{checks}")
    if context is not None and context.requirements:
        items = "\n".join(f"{n}. {item}" for n, item in enumerate(context.requirements, 1))
        parts.append(
            "This result is the final answer to the request. It must cover every requirement below; if any is "
            f"missing or only partly covered, the verdict is rework and the feedback names it:\n{items}"
        )
    parts.append(f"Result:\n<<<\n{_cut(content, "result")}\n>>>")
    return "\n\n".join(parts)


def read_verdict(text: str) -> tuple[Verdict, str]:
    """The verdict and feedback of a reply; anything that does not match :data:`VERDICT_SCHEMA` is ``error``."""
    checked = parse_and_validate(text, VERDICT_SCHEMA)
    if not isinstance(checked, Valid):
        return "error", f"invalid review reply: {checked.message}"
    verdict: Verdict = checked.value["verdict"]
    return verdict, str(checked.value["feedback"]).strip()[:FEEDBACK_LIMIT]


@dataclass(frozen=True, slots=True)
class ReviewOutcome:
    verdict: Verdict
    feedback: str
    #: ``None`` when the provider failed and no completion came back.
    usage: UsageRecord | None


class Reviewer:
    """Runs one review call through the Manager's ``LLMProvider``."""

    def __init__(self, llm: LLMProvider, max_request_chars: int = REQUEST_LIMIT) -> None:
        self._llm = llm
        self._request_limit = max_request_chars

    async def review(
        self, instruction: str, done_when: Sequence[str] | None, content: str, context: ReviewContext | None = None
    ) -> ReviewOutcome:
        """One call; a provider failure or a reply that does not match is verdict ``error`` (Req 9.10)."""
        prompt = build_review_prompt(instruction, done_when, content, context, self._request_limit)
        messages = (ChatMessage(role="user", content=prompt),)
        try:
            reply = await self._llm.complete(SYSTEM_PROMPT, messages, operation="review")
        except LLMCallFailed as exc:
            return ReviewOutcome("error", f"review call failed: {exc.reason}", None)
        verdict, feedback = read_verdict(reply.content)
        return ReviewOutcome(verdict, feedback, usage_record(self._llm, "review", reply))


__all__ = [
    "FEEDBACK_LIMIT",
    "REQUEST_LIMIT",
    "RESULT_LIMIT",
    "REVIEW_POLICIES",
    "SYSTEM_PROMPT",
    "VERDICTS",
    "VERDICT_SCHEMA",
    "ReviewContext",
    "ReviewOutcome",
    "ReviewPolicy",
    "Reviewer",
    "Verdict",
    "build_review_prompt",
    "read_verdict",
    "reviewed_jobs",
]
