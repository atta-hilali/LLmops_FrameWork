"""Copies downloaded jars into Spark, skipping libraries Spark already has.

Two versions of the same library in one folder cause errors that are hard to
explain, because Java may load either of them. Spark's own version is kept.

Usage: python3 add_jars.py DOWNLOAD_FOLDER SPARK_JARS_FOLDER
"""

import re
import shutil
import sys
from pathlib import Path


def library_name(file_name: str) -> str:
    """Return the name without its version, for example ``slf4j-api``."""
    return re.sub(r"-\d[\w.\-]*\.jar$", "", file_name)


def main() -> None:
    """Copy the new jars."""
    downloads, target = Path(sys.argv[1]), Path(sys.argv[2])
    existing = {library_name(jar.name) for jar in target.glob("*.jar")}
    for jar in sorted(downloads.glob("*.jar")):
        # The downloader names files "<group>_<library>-<version>.jar".
        name = jar.name.split("_", 1)[1]
        if library_name(name) in existing:
            print(f"already in Spark: {name}")
        else:
            shutil.copyfile(jar, target / name)
            print(f"added: {name}")


if __name__ == "__main__":
    main()
