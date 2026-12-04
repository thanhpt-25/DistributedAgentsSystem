"""The Answerer (Phase 8 Req 17.2, 17.3): the one plain completion that answers a ``direct`` Job.

:func:`build_answer_messages` is pure. :class:`Answerer` makes one LLM call (operation ``answer``) on the Manager's
provider: an answer-focused system prompt with today's date, and the Request prompt as the user message. A rework
(Req 17.3) adds the previous answer and the reviewer's feedback, and asks again.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

from das.llm.base import ChatMessage
from das.llm.errors import LLMCallFailed
from das.llm.retry import LLMProvider
from das.manager.llm_usage import usage_record
from das.models.usage import UsageRecord


def system_prompt(today: str) -> str:
    """The answer-focused system prompt, with today's date (Req 17.2)."""
    return (
        f"Today's date is {today} (UTC). Answer the user's request directly and completely, as the user should read "
        "it. Give the result first, then only the explanation it needs. Answer every part of the request and keep "
        "any format, length or language it asks for."
    )


REWORK_PROMPT: Final = (
    "A reviewer checked your answer and asked for changes:\n{feedback}\n\n"
    "Write the complete corrected answer to the original request, as the user should read it."
)


def build_answer_messages(prompt: str, feedback: str | None = None, previous: str | None = None) -> list[ChatMessage]:
    """The conversation of one answer call: the Request, and for a rework the previous answer and the feedback."""
    messages = [ChatMessage("user", prompt)]
    if feedback is not None:
        if previous is not None:
            messages.append(ChatMessage("assistant", previous))
        messages.append(ChatMessage("user", REWORK_PROMPT.format(feedback=feedback)))
    return messages


@dataclass(frozen=True, slots=True)
class AnswerOutcome:
    #: ``None`` when the call failed or the completion was empty.
    content: str | None
    #: ``None`` when the provider failed and no completion came back.
    usage: UsageRecord | None
    error: str | None = None


class Answerer:
    """Runs one answer call through the Manager's ``LLMProvider``."""

    def __init__(self, llm: LLMProvider) -> None:
        self._llm = llm

    async def answer(
        self, prompt: str, today: str, feedback: str | None = None, previous: str | None = None
    ) -> AnswerOutcome:
        """One call; a provider failure or an empty completion is an outcome with no content and an error."""
        try:
            reply = await self._llm.complete(
                system_prompt(today), build_answer_messages(prompt, feedback, previous), operation="answer"
            )
        except LLMCallFailed as exc:
            return AnswerOutcome(None, None, f"answer call failed: {exc.reason}")
        usage = usage_record(self._llm, "answer", reply)
        if not reply.content.strip():
            return AnswerOutcome(None, usage, "empty answer")
        return AnswerOutcome(reply.content, usage)


__all__ = ["REWORK_PROMPT", "AnswerOutcome", "Answerer", "build_answer_messages", "system_prompt"]
