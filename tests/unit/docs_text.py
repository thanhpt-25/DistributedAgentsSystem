"""The user documentation as one text, for the tests that check the docs say what the code does.

The README is the entry point and the guides under ``docs/`` hold the details; the drift tests read them together, so
a section can move between these files without the checks losing it. ``DAS_README_UNDER_TEST`` points the checks at
one other file instead (a draft, or a deliberately broken copy)."""

from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

#: The files, in reading order. Each starts with a level-1 title, so a section never runs into the next file.
GUIDES = (
    "README.md",
    "docs/api.md",
    "docs/tenancy.md",
    "docs/operations.md",
    "docs/configuration.md",
    "docs/agents.md",
    "docs/upgrading.md",
    "docs/development.md",
)


def user_docs() -> str:
    override = os.environ.get("DAS_README_UNDER_TEST")
    if override:
        return Path(override).read_text(encoding="utf-8")
    return "\n\n".join((ROOT / name).read_text(encoding="utf-8") for name in GUIDES)
