"""MkDocs hooks for servicebus-lite documentation.

Keeps docs/*.md files valid for direct browsing on GitHub while rewriting
links that escape docs/ to canonical GitHub blob/tree URLs and converting
GitHub-style blockquote alerts into Material admonitions during site builds.
"""

from __future__ import annotations

import os
import posixpath
import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
DOCS_ROOT = REPO_ROOT / "docs"
REPO_URL = "https://github.com/tombiddulph/servicebus-lite"

_LINK_RE = re.compile(r"(?<!!)\[([^\]]+)\]\(([^)\s]+)\)")
_FENCE_RE = re.compile(r"^([ \t]*)(`{3,}|~{3,})")
_ALERT_RE = re.compile(r"^>\s*\[!(NOTE|TIP|IMPORTANT|WARNING|CAUTION)\]\s*$")
_ALERT_MAP = {
    "NOTE": ("note", None),
    "TIP": ("tip", None),
    "IMPORTANT": ("info", "Important"),
    "WARNING": ("warning", None),
    "CAUTION": ("danger", "Caution"),
}


def _rewrite_link(match: re.Match[str], page_rel_dir: str) -> str:
    label, raw_target = match.group(1), match.group(2)
    if raw_target.startswith(("http://", "https://", "mailto:", "#", "/")):
        return match.group(0)

    path_part, sep, fragment = raw_target.partition("#")
    if not path_part:
        return match.group(0)

    resolved_from_docs = posixpath.normpath(posixpath.join(page_rel_dir, path_part))
    if not resolved_from_docs.startswith(".."):
        return match.group(0)

    repo_rel = posixpath.normpath(posixpath.join("docs", resolved_from_docs))
    if repo_rel == "README.md":
        index_rel = posixpath.relpath("index.md", page_rel_dir)
        return f"[{label}]({index_rel}{sep}{fragment})"

    disk_target = REPO_ROOT / repo_rel
    kind = "tree" if disk_target.is_dir() else "blob"
    return f"[{label}]({REPO_URL}/{kind}/main/{repo_rel}{sep}{fragment})"


def on_page_markdown(markdown: str, page, config, files) -> str:  # noqa: ARG001
    page_rel_dir = posixpath.dirname(page.file.src_uri)
    lines = markdown.splitlines(keepends=True)
    out: list[str] = []
    in_fence = False
    fence_char = ""
    fence_len = 0
    i = 0

    while i < len(lines):
        line = lines[i]
        stripped = line.rstrip("\r\n")

        fence_match = _FENCE_RE.match(stripped)
        if fence_match:
            marker = fence_match.group(2)
            if not in_fence:
                in_fence = True
                fence_char = marker[0]
                fence_len = len(marker)
            elif marker[0] == fence_char and len(marker) >= fence_len and stripped.strip() == marker:
                in_fence = False
            out.append(line)
            i += 1
            continue

        if in_fence:
            out.append(line)
            i += 1
            continue

        alert_match = _ALERT_RE.match(stripped)
        if alert_match:
            kind, title = _ALERT_MAP[alert_match.group(1)]
            header = f'!!! {kind} "{title}"\n' if title else f"!!! {kind}\n"
            out.append(header)
            i += 1
            while i < len(lines) and lines[i].lstrip().startswith(">"):
                body = re.sub(r"^\s*>\s?", "", lines[i])
                body = _LINK_RE.sub(lambda m: _rewrite_link(m, page_rel_dir), body)
                out.append("    " + body if body.strip() else "\n")
                i += 1
            continue

        out.append(_LINK_RE.sub(lambda m: _rewrite_link(m, page_rel_dir), line))
        i += 1

    return "".join(out)
