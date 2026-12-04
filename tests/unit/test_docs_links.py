"""Every relative link in the README and the guides under docs/ points at a file that exists, and every ``#anchor``
at a heading of that file, so moving a section between files cannot leave a dead link behind."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from tests.unit.docs_text import GUIDES, ROOT

LINK = re.compile(r"\]\((?P<url>[^)\s]+)\)")
HEADING = re.compile(r"^#{1,6} (?P<title>.+)$", re.MULTILINE)
FILES = [
    *GUIDES,
    "docs/benchmarks/eval-baseline/README.md",
    "docs/benchmarks/gemma-local.md",
    "docs/security/code-execution.md",
    "docs/capacity/README.md",
]


def prose(text: str) -> str:
    """The text without fenced code blocks, where ``#`` starts a comment, not a heading."""
    return re.sub(r"^```.*?^```", "", text, flags=re.MULTILINE | re.DOTALL)


def anchor(title: str) -> str:
    """GitHub's heading anchor: lower case, punctuation other than ``-`` and ``_`` dropped, spaces as ``-``."""
    return re.sub(r"[^\w\- ]", "", title.strip().lower()).replace(" ", "-")


def anchors(path: Path) -> set[str]:
    return {anchor(m["title"]) for m in HEADING.finditer(prose(path.read_text(encoding="utf-8")))}


def links(name: str) -> list[str]:
    return [m["url"] for m in LINK.finditer(prose((ROOT / name).read_text(encoding="utf-8")))]


@pytest.mark.parametrize("name", FILES)
def test_every_relative_link_resolves(name: str) -> None:
    source = ROOT / name
    broken = []
    for url in links(name):
        if re.match(r"^[a-z]+:", url):
            continue
        target, _, fragment = url.partition("#")
        path = (source.parent / target).resolve() if target else source
        if not path.exists():
            broken.append(f"{url} (no such file)")
        elif fragment and path.suffix == ".md" and fragment not in anchors(path):
            broken.append(f"{url} (no heading #{fragment})")
    assert not broken, f"{name} has broken links: {broken}"
