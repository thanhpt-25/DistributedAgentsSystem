"""Typed handoffs (das-agent-collaboration P2.4; Phase 8 Req 11): long dependency results as a summary the Worker can
expand.

``split_summary`` moves a reply's closing ``<summary>`` block into the Job_Result's ``summary``. ``render_dependency``
shows a dependency result in full when it fits ``handoff_bytes``, else its summary (or its first bytes and a cut
marker) and a note. ``read_result_tool`` pages through the full text of this dispatch's dependencies only.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Final

from das.models.results import SUMMARY_LIMIT
from das.tools.registry import Tool
from das.tools.types import ToolError, ToolSpec

#: Default of ``worker.handoff_bytes`` (Req 11.4).
DEFAULT_HANDOFF_BYTES: Final = 6_144
#: Characters ``read_result`` returns per call.
PAGE: Final = 4_000
OPEN: Final = "<summary>"
CLOSE: Final = "</summary>"
CUT_MARKER: Final = "[... cut]"

READ_RESULT: Final = ToolSpec(
    "read_result",
    "Read the full text of a dependency job's result, one page at a time, starting at a character offset.",
    {
        "type": "object",
        "properties": {
            "job_id": {"type": "string", "description": "The dependency job whose result to read"},
            "offset": {"type": "integer", "minimum": 0, "description": "Character offset to start at, 0 first"},
        },
        "required": ["job_id"],
        "additionalProperties": False,
    },
)


def summary_rule(handoff_bytes: int) -> str:
    """The prompt line asking for a summary (Req 11.1)."""
    return (
        f"If your result is longer than {handoff_bytes} bytes, end it with a summary of at most 3 sentences between "
        f"{OPEN} and {CLOSE}."
    )


def split_summary(text: str) -> tuple[str, str | None]:
    """``(content, summary)``: a ``<summary>`` block that ends the text is moved out of it (Req 11.2).

    The summary is cut to :data:`SUMMARY_LIMIT` characters; a text without such a block, or that is nothing but the
    block, is returned unchanged with no summary.
    """
    body = text.rstrip()
    if not body.endswith(CLOSE):
        return text, None
    start = body.rfind(OPEN)
    if start < 0:
        return text, None
    summary = body[start + len(OPEN):-len(CLOSE)].strip()[:SUMMARY_LIMIT]
    content = body[:start].rstrip()
    if not content or not summary:
        return text, None
    return content, summary


def is_long(content: str, limit: int) -> bool:
    return len(content.encode()) > limit


def render_dependency(dep_id: str, content: str, summary: str | None, limit: int | None, can_read: bool) -> str:
    """One dependency's part of the prompt (Req 11.4): in full when it fits ``limit`` (or there is no limit)."""
    if limit is None or not is_long(content, limit):
        return f"Result of dependency job {dep_id}:\n{content}"
    if summary:
        shown, what = summary, "its summary"
    else:
        shown, what = content.encode()[:limit].decode(errors="ignore") + f"\n{CUT_MARKER}", f"its first {limit} bytes"
    how = (
        f'call read_result with job_id "{dep_id}" and an offset to read it'
        if can_read
        else "only this part is available"
    )
    return (
        f"Result of dependency job {dep_id} (shortened):\n{shown}\n"
        f"[The full result is {len(content)} characters; above is {what}; {how}.]"
    )


def read_result_tool(dependency_results: Mapping[str, str]) -> Tool:
    """``read_result(job_id, offset)`` over this dispatch's dependencies; any other Job_ID is refused (Req 11.5)."""
    results = dict(dependency_results)

    async def run(arguments: dict[str, Any]) -> str:
        job_id = arguments.get("job_id")
        if not isinstance(job_id, str) or job_id not in results:
            raise ToolError("not a dependency of this job")
        offset = arguments.get("offset", 0)
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            raise ToolError("offset must be an integer >= 0")
        text = results[job_id]
        page = text[offset:offset + PAGE]
        end = offset + len(page)
        tail = f"\n[next offset {end} of {len(text)}]" if end < len(text) else f"\n[end of result, {len(text)}]"
        return page + tail

    return Tool(READ_RESULT, run)


__all__ = [
    "CUT_MARKER",
    "DEFAULT_HANDOFF_BYTES",
    "PAGE",
    "READ_RESULT",
    "is_long",
    "read_result_tool",
    "render_dependency",
    "split_summary",
    "summary_rule",
]
