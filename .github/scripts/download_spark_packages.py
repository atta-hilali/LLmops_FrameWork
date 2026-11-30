"""Downloads the Spark packages used by the tests, before the tests start.

Maven Central sometimes refuses a download. Without this step, that stops every
Spark test. The workflow runs this again if it fails, and keeps the files in a cache.
"""

import tempfile

from streaming.common.spark import build_session
from tests.conftest import DELTA_PACKAGE


def main() -> None:
    """Start Spark once, which downloads the packages, then use a small Delta table.

    Java's Class.forName cannot be used as a check: it does not look in the place
    where Spark loads its packages, so it never finds them.
    """
    spark = build_session(
        "download",
        {
            "spark.master": "local[1]",
            "spark.ui.enabled": "false",
            "spark.jars.packages": DELTA_PACKAGE,
        },
    )
    with tempfile.TemporaryDirectory() as folder:
        spark.range(3).write.format("delta").save(f"{folder}/table")
        count = spark.read.format("delta").load(f"{folder}/table").count()
    spark.stop()
    if count != 3:
        raise SystemExit(f"the Delta table has {count} rows instead of 3")
    print(f"ready: {DELTA_PACKAGE}")


if __name__ == "__main__":
    main()
