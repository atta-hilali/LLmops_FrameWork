"""Promotion keeps a rollback target, and only versions that passed the gates are promoted."""

from types import SimpleNamespace

import pytest

import contracts
from pipelines import promote
from pipelines.gates import InvalidInputError
from pipelines.register import GateFailedError
from streaming.ss3_scoring.registry import STAGE_TAG


class NotFound(Exception):
    error_code = "RESOURCE_DOES_NOT_EXIST"


class Registry:
    """The MLflow calls promote.py makes, kept in memory."""

    def __init__(self, passed=("1", "2", "3")):
        self.aliases = {}
        self.tags = {version: {"bundle.gate_decision": "pass"} for version in passed}

    def get_model_version(self, name, version):
        return SimpleNamespace(version=version, tags=self.tags.get(version, {}))

    def get_model_version_by_alias(self, name, alias):
        if alias not in self.aliases:
            raise NotFound(alias)
        version = self.aliases[alias]
        return SimpleNamespace(version=version, tags=self.tags.get(version, {}))

    def set_registered_model_alias(self, name, alias, version):
        self.aliases[alias] = version

    def delete_registered_model_alias(self, name, alias):
        del self.aliases[alias]

    def set_model_version_tag(self, name, version, key, value):
        self.tags.setdefault(version, {})[key] = value


def test_first_promotion_has_no_previous():
    registry, events = Registry(), []
    promote.promote(registry, events.append, "1", "first release")
    assert registry.aliases == {"champion": "1"}
    assert events[0]["event_type"] == "promoted"
    assert contracts.validation_errors("model_event", events[0]) == []


def test_promotion_moves_previous_first_and_removes_the_challenger():
    registry, events = Registry(), []
    registry.aliases = {"champion": "1", "challenger": "2"}
    registry.tags["2"][STAGE_TAG] = "canary"
    promote.promote(registry, events.append, "2", "shadow passed")
    assert registry.aliases == {"champion": "2", "previous": "1"}


def test_rollback_goes_back_to_previous_and_stops_a_canary():
    registry, events = Registry(), []
    registry.aliases = {"champion": "2", "previous": "1", "challenger": "3"}
    registry.tags["3"][STAGE_TAG] = "canary"
    promote.rollback(registry, events.append, "recall dropped")
    assert registry.aliases["champion"] == "1"
    assert registry.tags["3"][STAGE_TAG] == "shadow"
    assert (events[0]["event_type"], events[0]["model_version"]) == ("rolled_back", "1")


def test_a_version_without_the_gates_is_refused():
    registry = Registry(passed=("1",))
    with pytest.raises(GateFailedError):
        promote.promote(registry, [].append, "2", "skip the gates")
    assert registry.aliases == {}


def test_nothing_to_roll_back_to():
    with pytest.raises(InvalidInputError):
        promote.rollback(Registry(), [].append, "no previous")


def test_status_shows_every_alias():
    registry = Registry()
    registry.aliases = {"champion": "2"}
    assert promote.status(registry) == {"champion": "2", "challenger": None, "previous": None}
