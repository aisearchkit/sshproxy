#!/usr/bin/env python3
"""Check that relative Markdown links point to files in this checkout."""

from __future__ import annotations

import re
import sys
from pathlib import Path
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
SKIP_PARTS = {".git", "target", "vendor"}
LINK = re.compile(r"!?\[[^\]]*\]\(([^)]+)\)")


def markdown_files() -> list[Path]:
    return [
        path
        for path in ROOT.rglob("*.md")
        if not (SKIP_PARTS & set(path.relative_to(ROOT).parts))
    ]


def check(path: Path) -> list[str]:
    errors: list[str] = []
    content = path.read_text(encoding="utf-8")
    content = re.sub(r"```.*?```|~~~.*?~~~", "", content, flags=re.DOTALL)
    for match in LINK.finditer(content):
        target = match.group(1).strip().split(maxsplit=1)[0].strip("<>")
        parsed = urlsplit(target)
        if parsed.scheme or parsed.netloc or not parsed.path:
            continue
        resolved = (path.parent / unquote(parsed.path)).resolve()
        if not resolved.exists():
            line = content.count("\n", 0, match.start()) + 1
            errors.append(f"{path.relative_to(ROOT)}:{line}: missing {parsed.path}")
    return errors


def main() -> int:
    errors = [error for path in markdown_files() for error in check(path)]
    if errors:
        print("Broken local Markdown links:", file=sys.stderr)
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(f"Checked local Markdown links in {len(markdown_files())} files: OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
