"""The reviewer (das-agent-collaboration P2.1; Phase 8 Req 9.7 to 9.16): a clean-context second look at a Job result.

``reviewed_jobs``, ``build_review_prompt`` and ``read_verdict`` are pure. :class:`Reviewer` makes one LLM call
(operation ``review``) on the Manager's provider. It sees only the Job's instruction, its ``done_when`` checks and the
result, never the plan, the other Jobs or the Request, so its verdict is about this result alone.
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


def build_review_prompt(instruction: str, done_when: Sequence[str] | None, content: str) -> str:
    """The one user message of a review: the instruction, the checks, and the result (cut at :data:`RESULT_LIMIT`)."""
    checks = "\n".join(f"- {c.strip()}" for c in done_when) if done_when else "(none given)"
    shown = content if len(content) <= RESULT_LIMIT else content[:RESULT_LIMIT] + "\n[result cut for review]"
    return f"Instruction:\n{instruction}\n\nChecks:\n{checks}\n\nResult:\n<<<\n{shown}\n>>>"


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

    def __init__(self, llm: LLMProvider) -> None:
        self._llm = llm

    async def review(self, instruction: str, done_when: Sequence[str] | None, content: str) -> ReviewOutcome:
        """One call; a provider failure or a reply that does not match is verdict ``error`` (Req 9.10)."""
        messages = (ChatMessage(role="user", content=build_review_prompt(instruction, done_when, content)),)
        try:
            reply = await self._llm.complete(SYSTEM_PROMPT, messages, operation="review")
        except LLMCallFailed as exc:
            return ReviewOutcome("error", f"review call failed: {exc.reason}", None)
        verdict, feedback = read_verdict(reply.content)
        return ReviewOutcome(verdict, feedback, usage_record(self._llm, "review", reply))


__all__ = [
    "FEEDBACK_LIMIT",
    "RESULT_LIMIT",
    "REVIEW_POLICIES",
    "SYSTEM_PROMPT",
    "VERDICTS",
    "VERDICT_SCHEMA",
    "ReviewOutcome",
    "ReviewPolicy",
    "Reviewer",
    "Verdict",
    "build_review_prompt",
    "read_verdict",
    "reviewed_jobs",
]
