"""The drift checks find real changes, and only justified ones start retraining."""

import json
import random
from datetime import UTC, datetime, timedelta

import httpx
import numpy as np
import pandas as pd
import pytest
from scipy.spatial.distance import jensenshannon

import contracts
from monitoring.drift import decisions, detectors
from monitoring.drift.__main__ import (
    Data,
    count_new_labels,
    first_category,
    last_complete_day,
    run_check,
)
from monitoring.drift.decisions import State
from monitoring.drift.detectors import Limits, Measurement
from monitoring.drift.prefect import PrefectClient
from monitoring.drift.stats import js_distance, psi
from simulators.claim_generator.generator import GeneratorSettings

END = datetime(2026, 3, 11, tzinfo=UTC)
DAY = timedelta(days=1)
LIMITS = Limits()


# --- Measures ---


def test_psi_gives_the_value_calculated_by_hand():
    before = pd.Series(["a"] * 50 + ["b"] * 50)
    after = pd.Series(["a"] * 80 + ["b"] * 20)
    # (0.8 - 0.5) * ln(0.8 / 0.5) + (0.2 - 0.5) * ln(0.2 / 0.5)
    assert psi(before, after) == pytest.approx(0.41589, abs=1e-4)
    assert psi(before, before) == 0.0


def test_psi_on_numbers():
    rng = np.random.default_rng(1)
    before = pd.Series(rng.normal(100, 20, 5000))
    assert psi(before, pd.Series(rng.normal(100, 20, 2000))) < 0.02
    assert psi(before, pd.Series(rng.normal(130, 20, 2000))) > 0.2
    # Values far outside the reference also count.
    assert psi(before, pd.Series([10_000.0] * 500)) > 0.2


def test_psi_handles_new_missing_and_constant_values():
    numbers = pd.Series(range(1000), dtype=float)
    half_missing = numbers.where(numbers % 2 == 0)
    assert psi(numbers, half_missing) > 0.2
    constant = pd.Series([1.0] * 100)
    assert psi(constant, constant) == 0.0
    assert psi(pd.Series(["a"] * 100), pd.Series(["new"] * 100)) > 1
    with pytest.raises(ValueError, match="both samples"):
        psi(pd.Series(dtype=float), constant)


def test_js_distance_goes_from_0_to_1():
    same = pd.Series(["a", "b"] * 50)
    assert js_distance(same, same) == 0.0
    assert js_distance(pd.Series(["a"] * 9), pd.Series(["b"] * 9)) == pytest.approx(1.0)


def test_js_distance_gives_the_same_values_as_scipy():
    rng = random.Random(0)
    for _ in range(50):
        before = [rng.choice("abcdef") for _ in range(rng.randint(5, 300))]
        after = [rng.choice("cdefgh") for _ in range(rng.randint(5, 300))]
        labels = sorted({*before, *after})
        expected = jensenshannon(
            [before.count(x) / len(before) for x in labels],
            [after.count(x) / len(after) for x in labels],
            base=2,
        )
        assert js_distance(pd.Series(before), pd.Series(after)) == pytest.approx(expected)


# --- Checks ---


def make_claims(days=8, per_day=1000, spike_provider=None, spike=1.0, seed=1):
    """Build claims with the generator's own provider weights."""
    rng = random.Random(seed)
    normal = GeneratorSettings.load().provider_weights
    rows = []
    for day in range(days):
        start = END - (days - day) * DAY
        weights = dict(normal)
        if day == days - 1 and spike_provider:
            weights[spike_provider] *= spike
        count = round(per_day * sum(weights.values()) / sum(normal.values()))
        for provider in rng.choices(list(weights), list(weights.values()), k=count):
            rows.append(
                {
                    "event_time": start + timedelta(seconds=rng.randrange(86_400)),
                    "payer_id": rng.choice(["PAYER-A", "PAYER-B"]),
                    "provider_id": provider,
                    "plan_type": rng.choice(["PPO", "HMO"]),
                    "total_charge": rng.uniform(50, 1000),
                    "line_count": rng.randint(1, 6),
                    "note_length": float(rng.randint(40, 200)),
                }
            )
    return pd.DataFrame(rows)


def lines_for(claims):
    lines = claims[["event_time", "payer_id"]].copy()
    lines["procedure_code"] = np.where(np.arange(len(lines)) % 3 == 0, "99213", "85025")
    return lines


def exceeded(measurements):
    return {(m.payer_id, m.feature) for m in measurements if m.exceeded}


def test_stable_data_raises_no_input_alert():
    claims = make_claims()
    results = detectors.input_drift(claims, lines_for(claims), END, LIMITS)
    results += detectors.provider_volume(claims, END, LIMITS)
    assert exceeded(results) == set()
    measured = {(m.payer_id, m.feature) for m in results}
    for feature in ("provider_id", "plan_type", "total_charge", "line_count",
                    "note_length", "procedure_code"):  # fmt: skip
        assert {("ALL", feature), ("PAYER-A", feature), ("PAYER-B", feature)} <= measured
    assert ("ALL", "payer_id") in measured


def test_a_change_names_the_right_payer_and_feature():
    claims = make_claims(per_day=2000)
    changed = (claims["event_time"] >= END - DAY) & (claims["payer_id"] == "PAYER-B")
    claims.loc[changed, "note_length"] += 150
    results = detectors.input_drift(claims, lines_for(claims), END, LIMITS)
    assert ("PAYER-B", "note_length") in exceeded(results)
    assert ("PAYER-A", "note_length") not in exceeded(results)
    assert {feature for _, feature in exceeded(results)} == {"note_length"}


def test_scenario_s3_is_found_by_volume_although_psi_misses_it():
    claims = make_claims(per_day=2400, spike_provider="PRV-03", spike=3.0)
    volume = detectors.provider_volume(claims, END, LIMITS)
    assert exceeded(volume) == {("ALL", "claim_volume:PRV-03")}
    provider_psi = [
        m
        for m in detectors.input_drift(claims, lines_for(claims), END, LIMITS)
        if (m.payer_id, m.feature) == ("ALL", "provider_id")
    ]
    assert 0.1 < provider_psi[0].value < LIMITS.psi


def test_more_claims_from_every_provider_is_not_a_spike_of_one():
    quiet, busy = make_claims(per_day=1000), make_claims(per_day=3000, seed=2)
    claims = pd.concat(
        [quiet[quiet["event_time"] < END - DAY], busy[busy["event_time"] >= END - DAY]]
    )
    assert exceeded(detectors.provider_volume(claims, END, LIMITS)) == set()


def test_small_samples_are_not_measured():
    claims = make_claims(per_day=20)
    assert detectors.input_drift(claims, lines_for(claims), END, LIMITS) == []
    assert detectors.provider_volume(claims, END, LIMITS) == []
    assert detectors.provider_volume(claims.iloc[:0], END, LIMITS) == []


def make_predictions(high_before, high_now, version_now="shield-risk:1", per_day=500):
    rng = random.Random(3)
    rows = []
    for day in range(8):
        today = day == 7
        for _ in range(per_day):
            high = rng.random() < (high_now if today else high_before)
            rows.append(
                {
                    "event_time": END - (8 - day) * DAY + timedelta(minutes=rng.randrange(1440)),
                    "payer_id": "PAYER-A",
                    "risk_level": "high" if high else "low",
                    "risk_model_version": version_now if today else "shield-risk:1",
                    "category": "coding" if high else None,
                }
            )
    return pd.DataFrame(rows)


def test_prediction_drift():
    stable = detectors.prediction_drift(make_predictions(0.2, 0.2), END, LIMITS)
    assert stable
    assert exceeded(stable) == set()
    changed = detectors.prediction_drift(make_predictions(0.2, 0.5), END, LIMITS)
    assert ("PAYER-A", "high_risk_share") in exceeded(changed)


def test_a_new_model_is_not_prediction_drift():
    frame = make_predictions(0.2, 0.9, version_now="shield-risk:2")
    assert detectors.prediction_drift(frame, END, LIMITS) == []


def make_answers(before, now, lines_before=200, lines_now=100):
    def rows(rate, count, start, days):
        return [
            {
                "event_time": start + timedelta(hours=24 * days * i / count),
                "payer_id": "PAYER-B",
                "procedure_code": "72148",
                "denied": float(i < rate * count),
            }
            for i in range(count)
        ]

    week = END - 7 * DAY
    return pd.DataFrame(
        rows(before, lines_before, week - 28 * DAY, 28) + rows(now, lines_now, week, 7)
    )


@pytest.mark.parametrize(
    ("before", "now", "alert"),
    [(0.10, 0.40, True), (0.10, 0.20, False), (0.40, 0.10, False)],
)
def test_label_drift_is_a_rise_of_more_than_15_points(before, now, alert):
    result = detectors.label_drift(make_answers(before, now), END, LIMITS)
    assert len(result) == 1
    assert result[0].exceeded is alert
    assert result[0].change == pytest.approx(now - before, abs=0.01)
    assert (result[0].payer_id, result[0].feature) == ("PAYER-B", "denial_rate:72148")


def test_label_drift_needs_enough_lines_in_both_periods():
    assert detectors.label_drift(make_answers(0.1, 0.9, lines_now=20), END, LIMITS) == []
    assert detectors.label_drift(make_answers(0.1, 0.9, lines_before=20), END, LIMITS) == []


def make_metrics(recalls, labels=100, skip=(), version="shield-risk:1"):
    first = pd.Timestamp(END) - len(recalls) * DAY
    return pd.DataFrame(
        [
            {
                "window_start": first + i * DAY,
                "window_end": first + (i + 1) * DAY,
                "payer_id": "PAYER-B",
                "risk_model_version": version,
                "labeled_count": labels,
                "recall": recall,
                "precision": 0.8,
            }
            for i, recall in enumerate(recalls)
            if i not in skip
        ]
    )


@pytest.mark.parametrize(
    ("recalls", "alert"),
    [
        ([0.8, 0.8, 0.8, 0.8, 0.6, 0.6], True),
        ([0.8, 0.8, 0.8, 0.8, 0.8, 0.5], False),  # one bad window
        ([0.8, 0.8, 0.8, 0.5, 0.8, 0.5], False),  # two, but not in a row
        ([0.8, 0.8, 0.8, 0.8, 0.72, 0.72], False),  # less than 10 points
        ([0.8, 0.8, 0.8, 0.8, None, 0.5], False),  # unknown is not bad
    ],
)
def test_quality_drift_needs_two_bad_windows_in_a_row(recalls, alert):
    result = detectors.quality_drift(make_metrics(recalls), LIMITS)
    found = {feature for _, feature in exceeded(result)}
    assert found == ({"recall:shield-risk:1"} if alert else set())


def test_quality_drift_ignores_gaps_small_windows_and_new_models():
    bad = [0.8, 0.8, 0.8, 0.8, 0.5, 0.5, 0.5]
    assert exceeded(detectors.quality_drift(make_metrics(bad), LIMITS))
    # Without the window before the last one, the two that remain are not in a row.
    assert not exceeded(detectors.quality_drift(make_metrics(bad, skip=(5,)), LIMITS))
    assert detectors.quality_drift(make_metrics(bad, labels=10), LIMITS) == []
    assert detectors.quality_drift(make_metrics([0.8, 0.8, 0.5, 0.5]), LIMITS) == []
    assert detectors.quality_drift(make_metrics(bad).iloc[:0], LIMITS) == []


# --- Decisions ---


def alert(kind, payer="PAYER-B", feature="f", is_exceeded=True, window_end=END):
    return Measurement(
        kind, payer, feature, 0.5, 0.2, 0.3, window_end, is_exceeded, "text", 0.2, 100
    )


@pytest.mark.parametrize(
    ("kind", "labels", "expected"),
    [
        ("input_drift", 10_000, False),
        ("prediction_drift", 10_000, False),
        ("quality_drift", 0, True),
        ("label_drift", 199, False),
        ("label_drift", 200, True),
        ("data_volume", 2000, True),
    ],
)
def test_only_justified_alerts_ask_for_retraining(kind, labels, expected):
    measurement = alert(kind)
    assert decisions.asks_for_retraining(measurement, {"PAYER-B": labels}) is expected
    quiet = alert(kind, is_exceeded=False)
    assert decisions.asks_for_retraining(quiet, {"PAYER-B": labels}) is False


def test_labels_of_another_payer_do_not_count():
    labels = {"PAYER-A": 5000, "PAYER-B": 10}
    assert not decisions.asks_for_retraining(alert("label_drift"), labels)


@pytest.mark.parametrize(("count", "expected"), [(1999, False), (2000, True)])
def test_data_volume_limit(count, expected):
    assert decisions.data_volume({"A": count - 5, "B": 5}, END).exceeded is expected


def test_every_alert_message_follows_the_contract():
    for kind in ("input_drift", "prediction_drift", "label_drift", "quality_drift"):
        measurement = alert(kind)
        retrain = decisions.asks_for_retraining(measurement, {"PAYER-B": 500})
        message = decisions.to_message(measurement, retrain)
        assert contracts.validation_errors("alert", message) == []
    volume = decisions.to_message(decisions.data_volume({"A": 2500}, END), True)
    assert contracts.validation_errors("alert", volume) == []


def test_an_alert_is_sent_once_for_each_day():
    state = State()
    first = decisions.new_alerts([alert("input_drift")], {}, state, END)
    decisions.remember(state, first)
    assert len(first) == 1
    assert decisions.new_alerts([alert("input_drift")], {}, state, END) == []
    tomorrow = alert("input_drift", window_end=END + DAY)
    assert len(decisions.new_alerts([tomorrow], {}, state, END + DAY)) == 1


def test_label_drift_is_sent_again_when_there_are_enough_labels():
    state, measurement = State(), alert("label_drift")
    sent = []
    for labels in (50, 100, 250, 300):
        alerts = decisions.new_alerts([measurement], {"PAYER-B": labels}, state, END)
        decisions.remember(state, alerts)
        sent.append([a["retrain_requested"] for a in alerts])
    assert sent == [[False], [], [True], []]
    assert len(state.pending) == 1


def test_there_is_no_second_retraining_during_the_cooldown():
    state = State(last_retraining=END)
    soon = decisions.new_alerts([alert("quality_drift")], {}, state, END + timedelta(hours=23))
    later = decisions.new_alerts([alert("quality_drift")], {}, state, END + DAY)
    assert [a["retrain_requested"] for a in soon + later] == [False, True]


def test_state_survives_a_restart(tmp_path):
    path = tmp_path / "drift" / "state.json"
    assert State.load(path) == State()
    state = State(["A-1"], END, ["A-2"])
    state.save(path)
    assert State.load(path) == state
    assert [file.name for file in path.parent.iterdir()] == ["state.json"]


# --- Whole check ---


def make_data(labels=0, **changes):
    claims = make_claims()
    values = {
        "claims": claims,
        "lines": lines_for(claims),
        "predictions": make_predictions(0.2, 0.2),
        "answered_lines": make_answers(0.1, 0.1),
        "labels": pd.DataFrame(
            {
                "payer_id": ["PAYER-B"] * labels,
                "outcome": ["denied"] * labels,
                "response_event_time": pd.to_datetime([END - DAY] * labels, utc=True),
            }
        ),
        "metrics": make_metrics([0.8] * 6),
    }
    return Data(**{**values, **changes})


class FakePrefect:
    def __init__(self, error=None):
        self.error = error
        self.calls = []

    def start_retraining(self, key, parameters):
        self.calls.append((key, parameters))
        if self.error:
            raise self.error
        return "run-1"


def test_scenario_s1_starts_one_retraining():
    state, sent, prefect = State(), [], FakePrefect()
    data = make_data(metrics=make_metrics([0.8, 0.8, 0.8, 0.8, 0.5, 0.5]))
    for _ in range(3):
        run_check(data, END, state, sent.extend, prefect)
    assert [a["alert_type"] for a in sent] == ["quality_drift"]
    assert len(prefect.calls) == 1
    assert prefect.calls[0][1]["alert_ids"] == [sent[0]["alert_id"]]
    assert (state.pending, state.last_retraining) == ([], END)


def test_scenario_s3_sends_an_alert_but_never_retrains():
    state, sent, prefect = State(), [], FakePrefect()
    spike = make_claims(per_day=2400, spike_provider="PRV-03", spike=3.0)
    run_check(
        make_data(labels=500, claims=spike, lines=lines_for(spike)),
        END,
        state,
        sent.extend,
        prefect,
    )
    assert {a["alert_type"] for a in sent} == {"input_drift"}
    assert not any(a["retrain_requested"] for a in sent)
    assert prefect.calls == []


def test_retraining_is_tried_again_with_the_same_key_until_it_starts():
    state, sent = State(), []
    data = make_data(labels=2500)
    run_check(data, END, state, sent.extend, None)  # Prefect is not set up
    failing = FakePrefect(httpx.ConnectError("down"))
    run_check(data, END, state, sent.extend, failing)
    assert len(state.pending) == 1
    assert state.last_retraining is None
    working = FakePrefect()
    run_check(data, END, state, sent.extend, working)
    assert [a["alert_type"] for a in sent] == ["data_volume"]
    assert failing.calls[0][0] == working.calls[0][0]
    assert state.pending == []


def test_alert_is_not_forgotten_when_kafka_fails():
    state = State()

    def fail(alerts):
        raise RuntimeError("Kafka is down")

    with pytest.raises(RuntimeError, match="Kafka"):
        run_check(make_data(labels=2500), END, state, fail, FakePrefect())
    assert state == State()


def test_new_labels_are_counted_since_the_last_retraining():
    labels = pd.DataFrame(
        {
            "payer_id": ["A", "A", "A", "B", None],
            "outcome": ["denied", "paid", "no_response", "denied", None],
            "response_event_time": pd.to_datetime(
                [END - 3 * DAY, END, None, END, None], utc=True
            ),
        }
    )
    assert count_new_labels(labels, None) == {"A": 2, "B": 1}
    assert count_new_labels(labels, END - DAY) == {"A": 1, "B": 1}


def test_only_complete_days_are_checked():
    claims = pd.DataFrame({"event_time": pd.to_datetime(["2026-03-11T15:00:00Z"])})
    assert last_complete_day(claims) == END


def test_first_category_handles_empty_lists():
    assert first_category(np.array([{"category": "coding"}], dtype=object)) == "coding"
    assert first_category(np.array([])) is None
    assert first_category(None) is None


def test_prefect_client_uses_the_right_deployment_and_key():
    requests = []

    def handler(request):
        requests.append((request.url.path, request.content))
        return httpx.Response(200, json={"id": "abc"})

    client = PrefectClient("http://prefect:4200/api/", httpx.MockTransport(handler))
    assert client.start_retraining("key-1", {"reason": "drift"}) == "abc"
    client.close()
    assert requests[0][0] == "/api/deployments/name/retrain/default"
    assert requests[1][0] == "/api/deployments/abc/create_flow_run"
    assert json.loads(requests[1][1]) == {
        "parameters": {"reason": "drift"},
        "idempotency_key": "key-1",
    }
