"""Creates every Delta table. Run it once, before any job starts.

If two jobs created the same table at the same time, one could overwrite the
other (see streaming/common/tables.py). Running this again changes nothing.
truth.claim_labels is left out: only the simulators may use it.
"""

from __future__ import annotations

from contracts import tables
from streaming.common.spark import build_session
from streaming.common.tables import create_table_sql, table_uri


def main() -> None:
    """Create the tables that do not exist yet."""
    spark = build_session("create-tables")
    for name in tables():
        if not name.startswith("truth."):
            spark.sql(create_table_sql(name, table_uri(name)))
            print(f"ready: {name} at {table_uri(name)}", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
