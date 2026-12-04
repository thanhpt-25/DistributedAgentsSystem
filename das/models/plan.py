"""Job_Plan models and the plan equivalence helper (Req 3.2, 3.8)."""

from __future__ import annotations

from typing import Any

from pydantic import Field, SerializerFunctionWrapHandler, model_serializer

from das.models.base import DasModel, WithOutputSchema

JOB_ID_PATTERN = r"^[A-Za-z0-9_-]{1,64}$"
MAX_INSTRUCTION_LENGTH = 8000
#: Bounds of ``done_when`` (Phase 8 Req 9.4).
MAX_DONE_WHEN = 3
MAX_CHECK_LENGTH = 200
#: Bounds of the plan's ``requirements`` (Phase 8 Req 13.1).
MAX_REQUIREMENTS = 8
MAX_REQUIREMENT_LENGTH = 200


class PlannedJob(WithOutputSchema):
    """One Job of a Job_Plan. ``capabilities`` and ``depends_on`` are compared as sets.

    ``output_schema`` (Phase 6) is validated by ``das.plan.validate``, not here: the model only carries it."""

    job_id: str = Field(pattern=JOB_ID_PATTERN)
    instruction: str = Field(min_length=1, max_length=MAX_INSTRUCTION_LENGTH)
    capabilities: list[str] = Field(min_length=1)
    depends_on: list[str] = Field(default_factory=list)
    #: The one Job whose result is the Request's answer (Phase 8 Req 7): the Summarizer is skipped when it succeeds.
    final: bool = False
    #: Acceptance criteria (Phase 8 Req 9.4): 1 to 3 one-line checks, validated by ``das.plan.validate``.
    done_when: list[str] | None = None
    #: The 1-based numbers of the plan's requirements this Job serves (Phase 8 Req 13.1).
    serves: list[int] | None = None
    #: Phase 8 Req 17.1: the Manager answers this Job itself with one plain completion; no Worker runs it. Set only
    #: by triage, never by a Planner reply (the plan schema has no such key).
    direct: bool = False

    @model_serializer(mode="wrap")
    def _omit_absent_output_schema(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        # Replaces the base serializer of the same name: a plan without a final Job keeps its Phase 7 bytes.
        data: dict[str, Any] = handler(self)
        if data.get("output_schema") is None:
            data.pop("output_schema", None)
        if not data.get("final"):
            data.pop("final", None)
        if data.get("done_when") is None:
            data.pop("done_when", None)
        if data.get("serves") is None:
            data.pop("serves", None)
        if not data.get("direct"):
            data.pop("direct", None)
        return data


class JobPlan(DasModel):
    """A DAG of Jobs. Structural checks (unique ids, acyclicity, …) live in ``das.plan.validate``."""

    jobs: list[PlannedJob]
    #: What the answer must cover, extracted from the Request by the Planner (Phase 8 Req 13.1).
    requirements: list[str] | None = None

    @model_serializer(mode="wrap")
    def _omit_absent_requirements(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        # A plan without requirements keeps its earlier bytes.
        data: dict[str, Any] = handler(self)
        if data.get("requirements") is None:
            data.pop("requirements", None)
        return data

    def job_ids(self) -> list[str]:
        return [job.job_id for job in self.jobs]

    def by_id(self) -> dict[str, PlannedJob]:
        """Map Job_ID to Job. Assumes unique ids (a validated plan); later duplicates win."""
        return {job.job_id: job for job in self.jobs}


NormalizedJob = tuple[str, str, frozenset[str], frozenset[str]]


def normalize_plan(plan: JobPlan) -> list[NormalizedJob]:
    """Order- and duplicate-insensitive canonical form used for equivalence.

    Each Job becomes ``(job_id, instruction, capability set, dependency set)``; the list
    is sorted so Job order in the plan doesn't matter. Duplicate Job_IDs are preserved
    as separate entries so that two plans with different duplicates are not equivalent.
    """
    return sorted(
        (
            (job.job_id, job.instruction, frozenset(job.capabilities), frozenset(job.depends_on))
            for job in plan.jobs
        ),
        key=lambda t: (t[0], t[1], sorted(t[2]), sorted(t[3])),
    )


def plans_equivalent(a: JobPlan, b: JobPlan) -> bool:
    """True when both plans have the same Job_ID set and, per Job_ID, the same
    instruction, the same Capability set, and the same dependency set (Req 3.8)."""
    return normalize_plan(a) == normalize_plan(b)
