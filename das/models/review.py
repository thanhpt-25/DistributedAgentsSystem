"""Review_Record: what the reviewer decided about one attempt of one Job (Console v2 Phase C, das-trace-debug Req 2)."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import Field, SerializerFunctionWrapHandler, field_validator, model_serializer

from das.models.base import DasModel, to_utc_ms

#: Characters of feedback a Review_Record keeps: the Phase 8 limit (``das.manager.reviewer.FEEDBACK_LIMIT``).
REVIEW_FEEDBACK_LIMIT = 2_000

ReviewVerdictName = Literal["pass", "rework", "fail", "error"]
#: What the verdict did to the Job (Req 2.1): a second ``rework`` and an ``error`` verdict count as a pass.
ReviewEffect = Literal["succeeded", "rework", "failed"]


class ReviewRecord(DasModel):
    """One verdict, stored in ``das:req:{rid}:reviews`` under ``{job_id}:{attempt}``.

    ``at`` is set by ``apply_transition`` from Redis ``TIME``; a record handed to the store has none. ``model`` is the
    model of the review call, ``None`` when the provider failed and no completion came back."""

    job_id: str = Field(min_length=1)
    attempt: int = Field(ge=1)
    verdict: ReviewVerdictName
    effect: ReviewEffect
    feedback: str = Field(default="", max_length=REVIEW_FEEDBACK_LIMIT)
    model: str | None = None
    at: datetime | None = None

    @model_serializer(mode="wrap")
    def _omit_absent_at(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data: dict[str, Any] = handler(self)
        if data.get("at") is None:
            data.pop("at", None)
        return data

    @field_validator("at")
    @classmethod
    def _utc_ms(cls, value: datetime | None) -> datetime | None:
        return None if value is None else to_utc_ms(value)


__all__ = ["REVIEW_FEEDBACK_LIMIT", "ReviewEffect", "ReviewRecord", "ReviewVerdictName"]
