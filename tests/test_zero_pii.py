"""Strict Zero-PII & Secret Scan across all repository text files."""

from __future__ import annotations

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
ALLOWED_EMAILS = {"flashevangelist@gmail.com"}
FORBIDDEN_PATTERNS = [
    re.compile(r"spaces/[A-Za-z0-9_-]{8,}"),
    re.compile(r"[A-Za-z]:\\\\?Users\\\\(?!<)[A-Za-z0-9._-]+"),
    re.compile(r"/Users/(?!<)[A-Za-z0-9._-]+"),
    re.compile(r"\b(?:ghp|gho|glpat)_[A-Za-z0-9]{16,}"),
    re.compile(r"\bAIza[0-9A-Za-z\-_]{20,}"),
    re.compile(r"\brsh_[A-Za-z0-9_\-]{20,}"),
]
EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
TEXT_EXTS = {".py", ".md", ".json", ".toml", ".yml", ".yaml", ".ps1", ".sh", ".html", ".css", ".txt"}


def test_repository_zero_pii_and_zero_secrets() -> None:
    hits: list[str] = []
    for path in REPO_ROOT.rglob("*"):
        if not path.is_file():
            continue
        rel = path.relative_to(REPO_ROOT).as_posix()
        if any(seg in rel.split("/") for seg in (".git", ".venv", "__pycache__", ".pytest_cache", "dist", "build", ".egg-info")) or ".egg-info/" in rel:
            continue
        if path.suffix.lower() not in TEXT_EXTS:
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        for pat in FORBIDDEN_PATTERNS:
            if pat.search(text):
                hits.append(f"{rel}: matched {pat.pattern}")
        for m in EMAIL_RE.findall(text):
            low = m.lower()
            if low in ALLOWED_EMAILS or low.endswith("@example.com") or low.endswith("@example.org"):
                continue
            hits.append(f"{rel}: non-synthetic email {m}")
    assert not hits, "Zero-PII scan failed:\n" + "\n".join(hits)
