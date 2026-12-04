"""Builds dist/shield.zip, the Python code sent to Spark with --py-files.

The files are sorted and get a fixed date, so the same code always gives the
same zip file.
"""

import zipfile
from pathlib import Path

PACKAGES = ("contracts", "streaming")
FILE_TYPES = {".py", ".json", ".yaml"}


def build(root: Path) -> Path:
    """Build the zip file and return its path."""
    target = root / "dist" / "shield.zip"
    target.parent.mkdir(exist_ok=True)
    with zipfile.ZipFile(target, "w", zipfile.ZIP_DEFLATED) as archive:
        for package in PACKAGES:
            for path in sorted((root / package).rglob("*")):
                if path.suffix in FILE_TYPES and "__pycache__" not in path.parts:
                    name = path.relative_to(root).as_posix()
                    entry = zipfile.ZipInfo(name, date_time=(2026, 1, 1, 0, 0, 0))
                    entry.compress_type = zipfile.ZIP_DEFLATED
                    archive.writestr(entry, path.read_bytes())
    return target


if __name__ == "__main__":
    print(f"built {build(Path(__file__).resolve().parents[1])}")
