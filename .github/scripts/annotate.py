"""Shows the end of a log on the GitHub run page, so nobody has to open the full log.

Usage: python annotate.py LEVEL TITLE LOG_FILE [LINES]
LEVEL is notice, warning or error.
"""

import sys
from pathlib import Path

# GitHub cuts long annotations, so a long text is sent in several parts.
PART_SIZE = 3500
MAX_PARTS = 8


def escape(text: str) -> str:
    """Escape the characters that have a meaning in a GitHub command."""
    return text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def main() -> None:
    """Print the annotations."""
    level, title, path = sys.argv[1:4]
    count = int(sys.argv[4]) if len(sys.argv) > 4 else 60
    if level not in ("notice", "warning", "error"):
        raise SystemExit(f"unknown level: {level}")
    log = Path(path)
    if not log.exists():
        print(f"::warning title={title}::{path} does not exist")
        return
    text = "\n".join(log.read_text(encoding="utf-8", errors="replace").splitlines()[-count:])
    parts = [text[i : i + PART_SIZE] for i in range(0, len(text), PART_SIZE)][-MAX_PARTS:]
    for number, part in enumerate(parts, start=1):
        suffix = f" ({number}/{len(parts)})" if len(parts) > 1 else ""
        print(f"::{level} title={title}{suffix}::{escape(part)}")


if __name__ == "__main__":
    main()
