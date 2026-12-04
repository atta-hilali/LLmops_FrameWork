"""The contracts accept the cahier's examples, reject bad messages and agree with each other."""

import copy
import re

import cahier_examples as examples
import pytest
from jsonschema import Draft202012Validator

import contracts
from simulators.claim_generator.errors import ERROR_TYPES

SCHEMAS = [
    "claim", "response", "prediction", "feedback", "alert",
    "model_event", "dlq", "evaluation_report", "release_bundle",
]  # fmt: skip


@pytest.mark.parametrize("name", SCHEMAS)
def test_schema_is_valid_json_schema(name):
    Draft202012Validator.check_schema(contracts.load_schema(name))


@pytest.mark.parametrize(
    ("name", "message"),
    [
        ("claim", examples.CLAIM),
        ("response", examples.RESPONSE),
        ("prediction", examples.PREDICTION),
        ("feedback", examples.FEEDBACK),
    ],
)
def test_cahier_example_is_valid(name, message):
    assert contracts.validation_errors(name, message) == []


@pytest.mark.parametrize(
    ("name", "example", "change"),
    [
        ("claim", examples.CLAIM, {"schema_version": "2.0"}),
        ("claim", examples.CLAIM, {"service_lines": []}),
        ("claim", examples.CLAIM, {"event_time": "2026-03-02 10:15"}),
        ("claim", examples.CLAIM, {"patient": {"patient_id": "PT-1", "age": "54"}}),
        ("response", examples.RESPONSE, {"claim_status": "MAYBE"}),
        (
            "response",
            examples.RESPONSE,
            {"lines": [{"line_id": "L1", "status": "DENIED", "paid": 0.0}]},
        ),
        ("prediction", examples.PREDICTION, {"risk_score": 1.2}),
        ("feedback", examples.FEEDBACK, {"decision": "maybe"}),
    ],
)
def test_bad_message_is_rejected(name, example, change):
    assert contracts.validation_errors(name, {**example, **change})


def test_optional_claim_fields_may_be_missing_or_null():
    claim = copy.deepcopy(examples.CLAIM)
    for name in ("prior_auth", "attachments", "clinical_note"):
        assert contracts.validation_errors("claim", {**claim, name: None}) == []
        assert contracts.validation_errors(
            "claim", {key: value for key, value in claim.items() if key != name}
        ) == []


def test_new_optional_field_is_accepted():
    assert contracts.validation_errors("claim", {**examples.CLAIM, "new_field": 1}) == []


def test_abstained_prediction_cannot_carry_an_explanation():
    abstained = {**examples.PREDICTION, "abstained": True, "explained_by": "none"}
    assert contracts.validation_errors("prediction", abstained)
    assert contracts.validation_errors("prediction", {**abstained, "issues": []}) == []


def test_llm_explanation_needs_an_issue_and_its_versions():
    assert contracts.validation_errors("prediction", {**examples.PREDICTION, "issues": []})
    versions = {**examples.PREDICTION["versions"], "llm": None}
    assert contracts.validation_errors(
        "prediction", {**examples.PREDICTION, "versions": versions}
    )


@pytest.mark.parametrize("alert_type", ["input_drift", "prediction_drift"])
def test_input_or_prediction_drift_can_never_ask_for_retraining(alert_type):
    alert = {
        "schema_version": "1.0",
        "alert_id": "A-1",
        "alert_type": alert_type,
        "event_time": "2026-03-02T10:15:00Z",
        "payer_id": "ALL",
        "feature": "total_charge",
        "value": 0.3,
        "threshold": 0.2,
        "change": 0.3,
        "message": "PSI is above the limit",
        "retrain_requested": False,
    }
    assert contracts.validation_errors("alert", alert) == []
    assert contracts.validation_errors("alert", {**alert, "retrain_requested": True})


def test_every_schema_uses_the_taxonomy_categories():
    expected = contracts.categories()
    issue = contracts.load_schema("prediction")["$defs"]["issue"]
    feedback = contracts.load_schema("feedback")["properties"]["corrected_category"]
    assert issue["properties"]["category"]["enum"] == expected
    assert feedback["enum"] == [*expected, None]


def test_every_injected_error_has_a_known_category():
    injected = contracts.taxonomy()["injected_errors"]
    assert set(injected) == set(ERROR_TYPES)
    assert set(injected.values()) <= set(contracts.categories())


def test_topics_match_the_cahier():
    topics = contracts.topics()["topics"]
    assert {
        name: (t["key"], t["partitions"], t["retention_days"]) for name, t in topics.items()
    } == {
        "claims.submitted": ("claim_id", 6, 7),
        "payer.responses": ("claim_id", 6, 7),
        "predictions": ("claim_id", 6, 7),
        "review.feedback": ("claim_id", 3, 30),
        "alerts": ("alert_type", 1, 30),
        "model.events": ("model_name", 1, None),
    }
    dead_letter = contracts.topics()["dead_letter"]
    assert set(dead_letter["sources"]) <= set(topics)
    assert {t["schema"] for t in topics.values()} | {dead_letter["schema"]} <= set(SCHEMAS)


def test_topic_keys_are_message_fields():
    for topic in contracts.topics()["topics"].values():
        assert topic["key"] in contracts.load_schema(topic["schema"])["required"]


def test_model_inputs_include_every_streaming_feature_used_for_scoring():
    features = contracts.features()
    used = {
        name
        for name, feature in features["streaming_features"].items()
        if feature.get("used_by_scoring", True)
    }
    assert len(features["streaming_features"]) == 6
    assert used <= set(features["model_inputs"])
    assert len(features["model_inputs"]) == len(set(features["model_inputs"]))


def test_table_keys_are_columns_and_types_are_known():
    simple_type = re.compile(r"(STRING|BINARY|INT|BIGINT|DOUBLE|BOOLEAN|DATE|TIMESTAMP)")
    for name, table in contracts.tables().items():
        assert re.fullmatch(r"(bronze|silver|gold|truth)\.[a-z_]+", name)
        assert set(table["key"]) <= set(table["columns"]), name
        for column_type in table["columns"].values():
            assert simple_type.fullmatch(column_type) or column_type.startswith("ARRAY<")
