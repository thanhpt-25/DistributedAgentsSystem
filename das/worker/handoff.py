"""Typed handoffs (das-agent-collaboration P2.4; Phase 8 Req 11): long dependency results as a summary the Worker can
expand.

``split_summary`` moves a reply's closing ``<summary>`` block into the Job_Result's ``summary``. ``render_dependency``
shows a dependency result in full when it fits ``handoff_bytes``, else its summary (or its first bytes and a cut
marker) and a note. ``read_result_tool`` pages through the full text of this dispatch's dependencies only,
``read_request_tool`` (Req 19.3) through the full text of its own Request.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any, Final

from das.models.debug import ShownAs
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


#: Phase 8 Req 19.3: characters ``read_request`` returns when no length is given, and the most it returns per call.
REQUEST_PAGE: Final = 8_000
REQUEST_PAGE_MAX: Final = 16_000

READ_REQUEST: Final = ToolSpec(
    "read_request",
    "Read part of the full original request of this job, starting at a character offset.",
    {
        "type": "object",
        "properties": {
            "offset": {"type": "integer", "minimum": 0, "description": "Character offset to start at, 0 first"},
            "length": {"type": "integer", "minimum": 1, "maximum": REQUEST_PAGE_MAX,
                       "description": f"Characters to read, at most {REQUEST_PAGE_MAX} (default {REQUEST_PAGE})"},
        },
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


def dependency_shown(content: str, summary: str | None, limit: int | None) -> tuple[ShownAs, str]:
    """How a dependency result reaches the Job (Req 11.4), and the part of it shown: in full when it fits ``limit``
    (or there is no limit), else its summary, else its first ``limit`` bytes."""
    if limit is None or not is_long(content, limit):
        return "full", content
    if summary:
        return "summary", summary
    return "head", content.encode()[:limit].decode(errors="ignore")


def render_dependency(dep_id: str, content: str, summary: str | None, limit: int | None, can_read: bool) -> str:
    """One dependency's part of the prompt (Req 11.4): in full when it fits ``limit`` (or there is no limit)."""
    kind, part = dependency_shown(content, summary, limit)
    if kind == "full":
        return f"Result of dependency job {dep_id}:\n{content}"
    if kind == "summary":
        shown, what = part, "its summary"
    else:
        shown, what = part + f"\n{CUT_MARKER}", f"its first {limit} bytes"
    how = (
        f'call read_result with job_id "{dep_id}" and an offset to read it'
        if can_read
        else "only this part is available"
    )
    return (
        f"Result of dependency job {dep_id} (shortened):\n{shown}\n"
        f"[The full result is {len(content)} characters; above is {what}; {how}.]"
    )


def read_result_tool(
    dependency_results: Mapping[str, str], on_read: Callable[[str], None] | None = None
) -> Tool:
    """``read_result(job_id, offset)`` over this dispatch's dependencies; any other Job_ID is refused (Req 11.5).
    ``on_read`` is told the Job_ID of every page read (das-trace-debug Req 5.1)."""
    results = dict(dependency_results)

    async def run(arguments: dict[str, Any]) -> str:
        job_id = arguments.get("job_id")
        if not isinstance(job_id, str) or job_id not in results:
            raise ToolError("not a dependency of this job")
        offset = arguments.get("offset", 0)
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            raise ToolError("offset must be an integer >= 0")
        if on_read is not None:
            on_read(job_id)
        text = results[job_id]
        page = text[offset:offset + PAGE]
        end = offset + len(page)
        tail = f"\n[next offset {end} of {len(text)}]" if end < len(text) else f"\n[end of result, {len(text)}]"
        return page + tail

    return Tool(READ_RESULT, run)


def _int_argument(arguments: dict[str, Any], name: str, default: int, lo: int, hi: int | None = None) -> int:
    value = arguments.get(name, default)
    if isinstance(value, bool) or not isinstance(value, int) or value < lo or (hi is not None and value > hi):
        raise ToolError(f"{name} must be an integer from {lo}" + (f" to {hi}" if hi is not None else ""))
    return value


def read_request_tool(request_text: str, on_read: Callable[[], None] | None = None) -> Tool:
    """``read_request(offset, length)`` over this dispatch's own Request prompt (Req 19.3): no argument names a Request,
    so no other one can be read. ``on_read`` is told of every page read (das-trace-debug Req 5.1)."""
    text = request_text

    async def run(arguments: dict[str, Any]) -> str:
        offset = _int_argument(arguments, "offset", 0, 0)
        length = _int_argument(arguments, "length", REQUEST_PAGE, 1, REQUEST_PAGE_MAX)
        if on_read is not None:
            on_read()
        page = text[offset:offset + length]
        end = offset + len(page)
        tail = f"\n[next offset {end} of {len(text)}]" if end < len(text) else f"\n[end of request, {len(text)}]"
        return page + tail

    return Tool(READ_REQUEST, run)


__all__ = [
    "CUT_MARKER",
    "DEFAULT_HANDOFF_BYTES",
    "PAGE",
    "READ_REQUEST",
    "READ_RESULT",
    "REQUEST_PAGE",
    "REQUEST_PAGE_MAX",
    "dependency_shown",
    "is_long",
    "read_request_tool",
    "read_result_tool",
    "render_dependency",
    "split_summary",
    "summary_rule",
]
