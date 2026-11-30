"""Downloads the Spark packages used by the tests, before the tests start.

Maven Central sometimes refuses a download. Without this step, that stops every
Spark test. The workflow runs this again if it fails, and keeps the files in a cache.
"""

from streaming.common.spark import build_session
from tests.conftest import DELTA_PACKAGE


def main() -> None:
    """Start Spark once, which downloads the packages, and check that Delta works."""
    spark = build_session(
        "download",
        {
            "spark.master": "local[1]",
            "spark.ui.enabled": "false",
            "spark.jars.packages": DELTA_PACKAGE,
        },
    )
    spark._jvm.java.lang.Class.forName("io.delta.sql.DeltaSparkSessionExtension")
    spark.stop()
    print(f"ready: {DELTA_PACKAGE}")


if __name__ == "__main__":
    main()
