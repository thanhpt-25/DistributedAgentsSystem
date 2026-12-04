"""The Job brief: what a Worker is told beyond its instruction (das-agent-collaboration P1.1; Phase 8 Req 5).

Pure: built by the Manager from the Request and its plan at dispatch time, never stored. Every field travels as an
optional field of the Job dispatch, so a dispatch without a brief keeps exactly its Phase 7 bytes.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Final

from das.models.plan import JobPlan

#: Characters of the original prompt sent as the goal; a longer prompt is cut and marked.
GOAL_LIMIT: Final = 4096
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


def job_brief(prompt: str, plan: JobPlan, role: str, epoch_seconds: float, job_id: str | None = None) -> JobBrief:
    """The brief of Job ``job_id`` of ``plan``: the Request's goal, every Job's purpose, the Job's role, today's date
    and its requirements. The final Job gets the whole prompt (Phase 8 Req 13.3), any other one its first
    :data:`GOAL_LIMIT` characters."""
    job = plan.by_id().get(job_id) if job_id is not None else None
    return JobBrief(
        goal=prompt if job is not None and job.final else _cut(prompt, GOAL_LIMIT),
        plan_outline={job.job_id: purpose(job.instruction) for job in plan.jobs},
        role=role,
        now=utc_date(epoch_seconds),
        requirements=job_requirements(plan, job_id),
    )


__all__ = [
    "CUT_MARK", "GOAL_LIMIT", "PURPOSE_LIMIT", "JobBrief", "job_brief", "job_requirements", "purpose", "utc_date",
]
