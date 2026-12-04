"""Shared test setup."""

import os
import sys
from pathlib import Path

import pytest

# Let every test import the cahier's example messages.
sys.path.insert(0, str(Path(__file__).parent / "unit"))

# Must match SPARK_VERSION and DELTA_VERSION in .env.example
# (checked by tests/unit/test_project.py).
DELTA_PACKAGE = "io.delta:delta-spark_4.1_2.13:4.4.1"


def pytest_collection_modifyitems(items):
    """Mark every test in tests/spark, and skip it on Windows.

    On Windows, Spark needs extra Hadoop programs (winutils) that have no
    official download. These tests run on Linux, in CI.
    """
    skip = pytest.mark.skip(reason="Spark tests run on Linux, in CI")
    for item in items:
        if "spark" in item.path.parts:
            item.add_marker(pytest.mark.spark)
            if sys.platform == "win32":
                item.add_marker(skip)


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """Start one small Spark session, with the same settings as the real jobs."""
    from streaming.common.spark import build_session

    os.environ["PYSPARK_PYTHON"] = sys.executable
    extra = {
        "spark.master": "local[2]",
        "spark.ui.enabled": "false",
        "spark.sql.shuffle.partitions": "2",
        "spark.sql.warehouse.dir": str(tmp_path_factory.mktemp("warehouse")),
    }
    if not os.environ.get("SHIELD_JARS_INSTALLED"):
        extra["spark.jars.packages"] = DELTA_PACKAGE
    session = build_session("tests", extra)
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def lake(spark, tmp_path, monkeypatch):
    """Create every table in an empty folder."""
    from contracts import tables
    from streaming.common.tables import create_table_sql, table_uri

    monkeypatch.setenv("LAKE_ROOT", str(tmp_path / "lake"))
    for name in tables():
        if not name.startswith("truth."):
            spark.sql(create_table_sql(name, table_uri(name)))
    return lambda name: spark.read.format("delta").load(table_uri(name))
