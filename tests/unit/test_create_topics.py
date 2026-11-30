"""Unit tests for scripts/create_topics.py planning logic (no Kafka needed)."""

import importlib.util
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("create_topics", ROOT / "scripts/create_topics.py")
ct = importlib.util.module_from_spec(_spec)
sys.modules["create_topics"] = ct  # dataclasses look the module up while the class is built
_spec.loader.exec_module(ct)

CONFIG = yaml.safe_load((ROOT / "config/kafka_topics.yaml").read_text())
SEVEN_DAYS = str(7 * 24 * 3600 * 1000)
THIRTY_DAYS = str(30 * 24 * 3600 * 1000)


def _by_name():
    return {s.name: s for s in ct.load_specs(CONFIG)}


def test_config_matches_spec_3_1():
    specs = _by_name()
    expected = {
        "claims.submitted": (6, SEVEN_DAYS),
        "payer.responses": (6, SEVEN_DAYS),
        "predictions": (6, SEVEN_DAYS),
        "review.feedback": (3, THIRTY_DAYS),
        "alerts": (1, THIRTY_DAYS),
    }
    for name, (partitions, retention) in expected.items():
        assert specs[name].partitions == partitions
        assert specs[name].configs == {"cleanup.policy": "delete", "retention.ms": retention}
    assert specs["model.events"].partitions == 1
    assert specs["model.events"].configs == {"cleanup.policy": "compact"}


def test_every_topic_has_a_dlq():
    specs = _by_name()
    main = [n for n in specs if not n.endswith(".dlq")]
    assert len(main) == 6
    for name in main:
        assert f"{name}.dlq" in specs
        assert specs[f"{name}.dlq"].configs["cleanup.policy"] == "delete"


def test_plan_on_empty_cluster_creates_everything():
    desired = ct.load_specs(CONFIG)
    plan = ct.make_plan(desired, {})
    assert len(plan.create) == 12
    assert not plan.errors


def test_plan_is_empty_when_cluster_matches():
    desired = ct.load_specs(CONFIG)
    existing = {s.name: ct.ExistingTopic(s.partitions, dict(s.configs)) for s in desired}
    plan = ct.make_plan(desired, existing)
    assert plan.is_empty
    assert not plan.errors


def test_plan_fixes_drift_and_reports_too_many_partitions():
    desired = [
        ct.TopicSpec("a", 6, {"cleanup.policy": "delete", "retention.ms": SEVEN_DAYS}),
        ct.TopicSpec("b", 3, {"cleanup.policy": "delete"}),
    ]
    existing = {
        "a": ct.ExistingTopic(3, {"cleanup.policy": "delete", "retention.ms": "1"}),
        "b": ct.ExistingTopic(6, {"cleanup.policy": "delete"}),
    }
    plan = ct.make_plan(desired, existing)
    assert plan.add_partitions == {"a": 6}
    assert plan.alter_configs == {"a": {"retention.ms": SEVEN_DAYS}}
    assert len(plan.errors) == 1 and plan.errors[0].startswith("b:")


def test_duplicate_topic_names_rejected():
    config = {**CONFIG, "topics": CONFIG["topics"] + [CONFIG["topics"][0]]}
    with pytest.raises(ValueError, match="duplicate"):
        ct.load_specs(config)


def test_replication_factor_env_overrides_config():
    assert ct.replication_factor(CONFIG, {}) == 1
    assert ct.replication_factor(CONFIG, {"KAFKA_REPLICATION_FACTOR": "3"}) == 3
