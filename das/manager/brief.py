"""The Job brief: what a Worker is told beyond its instruction (das-agent-collaboration P1.1; Phase 8 Req 5).

Pure: built by the Manager from the Request and its plan at dispatch time, never stored. Every field travels as an
optional field of the Job dispatch, so a dispatch without a brief keeps exactly its Phase 7 bytes.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Final

from das.models.plan import JobPlan

#: Phase 8 Req 19.2: default of ``brief.full_goal_chars``, the characters of the prompt sent whole as the goal; a longer
#: prompt is cut there and the whole one travels in ``request_text`` for the Worker's ``read_request`` tool.
FULL_GOAL_CHARS: Final = 32_000
#: Characters of one Job's purpose line in the plan outline.
PURPOSE_LIMIT: Final = 160
CUT_MARK: Final = " [cut]"


@dataclass(frozen=True, slots=True)
class JobBrief:
    goal: str
    plan_outline: dict[str, str]
    role: str
    now: str
    #: Phase 8 Req 13.3: the requirements the Job covers, ``None`` when it covers none.
    requirements: tuple[str, ...] | None = None
    #: Phase 8 Req 19.2: the whole prompt when ``goal`` is cut, else ``None``.
    request_text: str | None = None


def utc_date(epoch_seconds: float) -> str:
    """The UTC calendar date, ISO 8601 (``YYYY-MM-DD``)."""
    return datetime.fromtimestamp(epoch_seconds, UTC).date().isoformat()


def _cut(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[: limit - len(CUT_MARK)] + CUT_MARK


def purpose(instruction: str) -> str:
    """The first non-blank line of an instruction, cut to :data:`PURPOSE_LIMIT`."""
    line = next((ln.strip() for ln in instruction.splitlines() if ln.strip()), instruction.strip())
    return _cut(line, PURPOSE_LIMIT)


def job_requirements(plan: JobPlan, job_id: str | None) -> tuple[str, ...] | None:
    """Every requirement for the final Job, the ones it serves for another Job (Phase 8 Req 13.3)."""
    job = plan.by_id().get(job_id) if job_id is not None else None
    if not plan.requirements or job is None:
        return None
    if job.final:
        return tuple(plan.requirements)
    served = tuple(plan.requirements[n - 1] for n in job.serves or () if 1 <= n <= len(plan.requirements))
    return served or None


def job_brief(
    prompt: str,
    plan: JobPlan,
    role: str,
    epoch_seconds: float,
    job_id: str | None = None,
    full_goal_chars: int = FULL_GOAL_CHARS,
) -> JobBrief:
    """The brief of Job ``job_id`` of ``plan``: the Request's goal, every Job's purpose, the Job's role, today's date
    and its requirements. The goal is the whole prompt for the final Job (Phase 8 Req 13.3) and for any prompt of at
    most ``full_goal_chars`` characters (Req 19.2); a longer one is cut there and ``request_text`` carries it whole."""
    job = plan.by_id().get(job_id) if job_id is not None else None
    whole = (job is not None and job.final) or len(prompt) <= full_goal_chars
    return JobBrief(
        goal=prompt if whole else prompt[:full_goal_chars],
        plan_outline={job.job_id: purpose(job.instruction) for job in plan.jobs},
        role=role,
        now=utc_date(epoch_seconds),
        requirements=job_requirements(plan, job_id),
        request_text=None if whole else prompt,
    )


__all__ = [
    "CUT_MARK", "FULL_GOAL_CHARS", "PURPOSE_LIMIT", "JobBrief", "job_brief", "job_requirements", "purpose", "utc_date",
]
