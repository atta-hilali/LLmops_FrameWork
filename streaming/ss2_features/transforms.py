"""SS2 logic: the windowed features of contracts/features.yaml.

Every feature is computed at points of a fixed grid (each day, or each hour for the
1-hour feature) from the events of the window that ends at that point. SS2 writes
the latest point; the risk-model training computes every point, so a claim gets
the values that SS3 saw when it scored the claim (see ``values_at_points``).

Times are simulated times (``event_time``). An answer counts from the moment the
payer released it, so the features never contain an answer from the future.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from contracts import features

VERSION: str = features()["version"]

_WINDOW = re.compile(
    r"^(?P<length>\d+) (?P<unit>hour|day)s? "
    r"(?:tumbling|sliding every (?P<step>\d+) (?P<step_unit>hour|day)s?)$"
)
_SECONDS = {"hour": 3600, "day": 86400}

# How each feature turns its events into one value. "rate" and "average" are the
# mean of ``x``; "count" is the number of events.
AGGREGATION = {
    "payer_proc_denial_rate_7d": "mean",
    "payer_carc_count_1d": "count",
    "provider_error_rate_30d": "mean",
    "payer_claim_volume_1h": "count",
    "patient_claims_30d": "count",
    "avg_days_to_answer_7d": "mean",
}


@dataclass(frozen=True)
class Window:
    """A window from features.yaml: its length and the step of its grid, in seconds."""

    length: int
    step: int
    unit: str  # "day" or "hour": the grid is aligned on whole days or hours

    @property
    def points(self) -> int:
        """Return how many grid points one event counts in."""
        return self.length // self.step

    def point_before(self, epoch: int) -> int:
        """Return the last grid point at or before ``epoch`` (seconds, UTC)."""
        return epoch - epoch % _SECONDS[self.unit]


def parse_window(text: str) -> Window:
    """Read a window such as ``7 days sliding every 1 day`` or ``1 hour tumbling``."""
    match = _WINDOW.match(text.strip())
    if not match:
        raise ValueError(f"cannot read the window {text!r}")
    length = int(match["length"]) * _SECONDS[match["unit"]]
    if match["step"]:
        step = int(match["step"]) * _SECONDS[match["step_unit"]]
        unit = match["step_unit"]
    else:
        step, unit = length, match["unit"]
    if length % step:
        raise ValueError(f"the window {text!r} is not a whole number of steps")
    return Window(length, step, unit)


def windows() -> dict[str, Window]:
    """Return the window of every streaming feature."""
    found = {
        name: parse_window(f["window"]) for name, f in features()["streaming_features"].items()
    }
    missing = set(found) - set(AGGREGATION)
    if missing:
        raise ValueError(f"no aggregation for {sorted(missing)}: add it to AGGREGATION")
    return found


def entity_key(feature: str) -> Column:
    """Join the parts of the feature's entity, in the order of the contract."""
    parts = features()["streaming_features"][feature]["entity_key"]
    return F.concat_ws("|", *[F.col(part).cast("string") for part in parts])


# --- events --------------------------------------------------------------------------
# Each builder returns: feature_name, entity_key, t (simulated time), x (DOUBLE).


def _events(df: DataFrame, feature: str, time: str, value: Column) -> DataFrame:
    return df.select(
        F.lit(feature).alias("feature_name"),
        entity_key(feature).alias("entity_key"),
        F.col(time).alias("t"),
        value.cast("double").alias("x"),
    )


def answered_lines(claims: DataFrame, lines: DataFrame, responses: DataFrame) -> DataFrame:
    """Return one row per answered line, with the claim's payer and provider.

    A payer may send the same answer twice: each (claim, line) is kept once, with
    the first answer.
    """
    first = (
        responses.groupBy("claim_id", "line_id")
        .agg(F.min_by(F.struct("line_status", "carc", "event_time"), "event_time").alias("r"))
        .select("claim_id", "line_id", "r.*")
        .withColumnRenamed("event_time", "response_time")
    )
    claim_info = claims.select(
        "claim_id", "payer_id", "provider_id", F.col("event_time").alias("claim_time")
    )
    procedures = lines.select("claim_id", "line_id", "procedure_code")
    return first.join(claim_info, "claim_id").join(procedures, ["claim_id", "line_id"], "left")


def feature_events(claims: DataFrame, lines: DataFrame, responses: DataFrame) -> DataFrame:
    """Return the events of every feature in one DataFrame."""
    answered = answered_lines(claims, lines, responses)
    denied = (F.col("line_status") == "DENIED").cast("double")
    per_claim = answered.groupBy("claim_id", "payer_id", "provider_id", "claim_time").agg(
        F.max(denied).alias("any_denied"), F.min("response_time").alias("response_time")
    )
    days_to_answer = (
        F.col("response_time").cast("double") - F.col("claim_time").cast("double")
    ) / 86400.0
    parts = [
        _events(
            answered.where(F.col("procedure_code").isNotNull()),
            "payer_proc_denial_rate_7d",
            "response_time",
            denied,
        ),
        _events(
            answered.where((F.col("line_status") == "DENIED") & F.col("carc").isNotNull()),
            "payer_carc_count_1d",
            "response_time",
            F.lit(1.0),
        ),
        _events(per_claim, "provider_error_rate_30d", "response_time", F.col("any_denied")),
        _events(claims, "payer_claim_volume_1h", "event_time", F.lit(1.0)),
        _events(claims, "patient_claims_30d", "event_time", F.lit(1.0)),
        _events(per_claim, "avg_days_to_answer_7d", "response_time", days_to_answer),
    ]
    events = parts[0]
    for part in parts[1:]:
        events = events.unionByName(part)
    return events.where(F.col("t").isNotNull() & F.col("entity_key").isNotNull())


# --- values ----------------------------------------------------------------------------


def _aggregate(grouped_events: DataFrame, keys: list[str]) -> DataFrame:
    """Aggregate ``x`` per feature with its own rule."""
    value = F.when(
        F.col("feature_name").isin(
            *[name for name, kind in AGGREGATION.items() if kind == "count"]
        ),
        F.count(F.lit(1)).cast("double"),
    ).otherwise(F.avg("x"))
    return grouped_events.groupBy(*keys).agg(value.alias("value"))


def values_at(events: DataFrame, now_epoch: int) -> DataFrame:
    """Return the value of every feature for the window that ends at the last grid point.

    ``now_epoch`` is the current simulated time, in seconds. Columns: feature_name,
    entity_key, value, window_start, window_end. Only entities with at least one
    event in their window get a row.
    """
    results = None
    for name, window in windows().items():
        end = F.timestamp_seconds(F.lit(window.point_before(now_epoch)))
        start = F.timestamp_seconds(F.lit(window.point_before(now_epoch) - window.length))
        rows = _aggregate(
            events.where(
                (F.col("feature_name") == name) & (F.col("t") >= start) & (F.col("t") < end)
            ),
            ["feature_name", "entity_key"],
        ).select(
            "feature_name",
            "entity_key",
            "value",
            start.alias("window_start"),
            end.alias("window_end"),
        )
        results = rows if results is None else results.unionByName(rows)
    assert results is not None
    return results


def grid_point(time: Column, unit: str) -> Column:
    """Return the last grid point at or before ``time``."""
    return F.date_trunc(unit, time)


def values_at_points(events: DataFrame) -> DataFrame:
    """Return the value of every feature at every grid point, for training.

    Columns: feature_name, entity_key, window_end, value. An event at time t counts
    in the windows that end at the grid points after t, up to the window length.
    """
    results = None
    for name, window in windows().items():
        first_point = grid_point(F.col("t"), window.unit) + F.make_dt_interval(
            secs=F.lit(window.step)
        )
        rows = (
            events.where(F.col("feature_name") == name)
            .withColumn("k", F.explode(F.sequence(F.lit(0), F.lit(window.points - 1))))
            .withColumn(
                "window_end",
                first_point + F.make_dt_interval(secs=F.col("k") * F.lit(window.step)),
            )
        )
        rows = _aggregate(rows, ["feature_name", "entity_key", "window_end"])
        results = rows if results is None else results.unionByName(rows)
    assert results is not None
    return results


def feature_rows(values: DataFrame) -> DataFrame:
    """Add the version and the update time: the gold.features_current columns."""
    return values.select(
        "feature_name",
        "entity_key",
        "value",
        "window_start",
        "window_end",
        F.lit(VERSION).alias("features_version"),
        F.current_timestamp().alias("updated_at"),
    )


def merge_features_sql(target: str, source: str) -> str:
    """Return the MERGE that keeps one row per (feature_name, entity_key).

    An entity without events in its window goes back to its default value, so SS3
    never uses an old window. Rows already at their default are not rewritten.
    """
    default = (
        "CASE t.feature_name "
        + " ".join(
            f"WHEN '{name}' THEN {float(f['default'])}"
            for name, f in features()["streaming_features"].items()
        )
        + " ELSE 0.0 END"
    )
    return (
        f"MERGE INTO {target} t USING {source} s "
        "ON t.feature_name = s.feature_name AND t.entity_key = s.entity_key "
        "WHEN MATCHED THEN UPDATE SET t.value = s.value, t.window_start = s.window_start, "
        "t.window_end = s.window_end, t.features_version = s.features_version, "
        "t.updated_at = s.updated_at "
        "WHEN NOT MATCHED THEN INSERT * "
        f"WHEN NOT MATCHED BY SOURCE AND t.value <> {default} "
        f"THEN UPDATE SET t.value = {default}, t.updated_at = current_timestamp()"
    )
