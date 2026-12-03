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


def utc_date(epoch_seconds: float) -> str:
    """The UTC calendar date, ISO 8601 (``YYYY-MM-DD``)."""
    return datetime.fromtimestamp(epoch_seconds, UTC).date().isoformat()


def _cut(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[: limit - len(CUT_MARK)] + CUT_MARK


def purpose(instruction: str) -> str:
    """The first non-blank line of an instruction, cut to :data:`PURPOSE_LIMIT`."""
    line = next((ln.strip() for ln in instruction.splitlines() if ln.strip()), instruction.strip())
    return _cut(line, PURPOSE_LIMIT)


def job_brief(prompt: str, plan: JobPlan, role: str, epoch_seconds: float) -> JobBrief:
    """The brief of a Job of ``plan``: the Request's goal, every Job's purpose, the Job's role, and today's date."""
    return JobBrief(
        goal=_cut(prompt, GOAL_LIMIT),
        plan_outline={job.job_id: purpose(job.instruction) for job in plan.jobs},
        role=role,
        now=utc_date(epoch_seconds),
    )


__all__ = ["CUT_MARK", "GOAL_LIMIT", "PURPOSE_LIMIT", "JobBrief", "job_brief", "purpose", "utc_date"]
