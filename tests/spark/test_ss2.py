"""SS2 writes one row per feature and entity, for the window that ends at the grid point."""

from datetime import UTC, datetime

import pytest
from lake_data import claim, response, save_claims, save_responses
from pyspark.sql import functions as F

from streaming.common.tables import table_uri
from streaming.ss2_features import job, transforms


def features(lake):
    rows = lake("gold.features_current").collect()
    return {(row["feature_name"], row["entity_key"]): row for row in rows}


@pytest.fixture
def history(spark, lake):
    """Two MRI claims for PAYER-B; the first one is denied on day 4."""
    save_claims(
        spark,
        claim("C-1", "2026-03-01T10:00:00Z", procedures=("72148", "99213")),
        claim("C-2", "2026-03-02T10:00:00Z", patient="PT-0002"),
        claim("C-3", "2026-03-05T12:30:00Z", payer="PAYER-A", provider="PRV-02"),
    )
    save_responses(spark, response("C-1", "2026-03-04T00:00:00Z", {"L1": "DENIED", "L2": "PAID"}))


def test_features_use_the_window_that_ends_at_the_last_grid_point(spark, history, lake):
    assert job.update_features(spark, history_days=50) > 0
    found = features(lake)
    rate = found[("payer_proc_denial_rate_7d", "PAYER-B|72148")]
    assert rate["value"] == 1.0
    # The day of the newest claim. Spark returns local times: compare in UTC.
    assert rate["window_end"].astimezone(UTC) == datetime(2026, 3, 5, tzinfo=UTC)
    assert rate["features_version"] == transforms.VERSION
    assert found[("payer_proc_denial_rate_7d", "PAYER-B|99213")]["value"] == 0.0
    assert found[("payer_carc_count_1d", "PAYER-B|197")]["value"] == 1.0  # window: day 4
    assert found[("provider_error_rate_30d", "PRV-07")]["value"] == 1.0
    assert found[("avg_days_to_answer_7d", "PAYER-B")]["value"] == pytest.approx(14 / 24 + 2)
    assert found[("patient_claims_30d", "PT-5521")]["value"] == 1.0


def test_running_twice_keeps_one_row_per_feature_and_entity(spark, history, lake):
    job.update_features(spark, history_days=50)
    first = {key: row["value"] for key, row in features(lake).items()}
    job.update_features(spark, history_days=50)
    table = lake("gold.features_current")
    assert table.count() == table.select("feature_name", "entity_key").distinct().count()
    assert {key: row["value"] for key, row in features(lake).items()} == first


def test_an_entity_without_events_goes_back_to_its_default(spark, history, lake):
    job.update_features(spark, history_days=50)
    assert features(lake)[("payer_proc_denial_rate_7d", "PAYER-B|72148")]["value"] == 1.0
    save_claims(spark, claim("C-9", "2026-03-30T10:00:00Z", payer="PAYER-C"))
    job.update_features(spark, history_days=50)
    assert features(lake)[("payer_proc_denial_rate_7d", "PAYER-B|72148")]["value"] == 0.0


def test_training_points_give_the_same_values_as_the_live_window(spark, history, lake):
    read = lambda name: spark.read.format("delta").load(table_uri(name))  # noqa: E731
    events = transforms.feature_events(
        read("silver.claims"), read("silver.service_lines"), read("silver.responses")
    )
    now = int(datetime(2026, 3, 5, 12, 30, tzinfo=UTC).timestamp())
    live = {
        (r["feature_name"], r["entity_key"]): r["value"]
        for r in transforms.values_at(events, now).collect()
    }
    points = transforms.values_at_points(events)
    for (name, key), value in live.items():
        end = transforms.windows()[name].point_before(now)
        at_point = points.where(
            (F.col("feature_name") == name)
            & (F.col("entity_key") == key)
            & (F.col("window_end") == F.timestamp_seconds(F.lit(end)))
        ).collect()
        assert [row["value"] for row in at_point] == [value], (name, key)


def test_every_feature_of_the_contract_has_a_window_and_an_aggregation():
    assert set(transforms.windows()) == set(transforms.AGGREGATION)
    assert transforms.parse_window("1 hour tumbling").length == 3600
    assert transforms.parse_window("7 days sliding every 1 day").points == 7
