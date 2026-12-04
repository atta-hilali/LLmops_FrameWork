"""The dashboards match their script and only use metrics that exist."""

import json
import re

import pytest
import yaml

import contracts
from monitoring.drift.__main__ import push_metrics
from monitoring.grafana import build_dashboards as builder
from streaming.common.health import METRICS, PREFIX

DASHBOARDS = {name: json.loads(text) for name, text in builder.build().items()}
PANELS = [
    pytest.param(panel, id=f"{name}:{panel['title'] or 'text'}")
    for name, dashboard in DASHBOARDS.items()
    for panel in dashboard["panels"]
]


def known_metrics():
    """List the metrics that our code and the Pushgateway really create."""
    from prometheus_client import REGISTRY

    import models.llm.service  # noqa: F401 (creates the LLM metrics)

    llm = {sample.name for metric in REGISTRY.collect() for sample in metric.samples}
    llm |= {name + "_total" for name in ("shield_llm_requests", "shield_llm_tokens")}
    llm |= {"shield_llm_latency_seconds_bucket"}
    drift = {f"shield_drift_{name}" for name in ("value", "change", "threshold", "exceeded")}
    assert callable(push_metrics)
    return {PREFIX + name for name in METRICS} | llm | drift


def test_files_match_the_script():
    for name, content in builder.build().items():
        saved = (builder.OUTPUT / name).read_text(encoding="utf-8")
        assert saved == content, f"run: python -m monitoring.grafana.build_dashboards ({name})"
    assert len(DASHBOARDS) == len(list(builder.OUTPUT.glob("*.json"))) == 3


def test_ids_are_unique():
    assert len({dashboard["uid"] for dashboard in DASHBOARDS.values()}) == 3
    for dashboard in DASHBOARDS.values():
        ids = [panel["id"] for panel in dashboard["panels"]]
        assert len(ids) == len(set(ids))


def test_panels_never_overlap_and_stay_on_the_page():
    for dashboard in DASHBOARDS.values():
        used = set()
        for panel in dashboard["panels"]:
            p = panel["gridPos"]
            assert p["x"] + p["w"] <= 24
            cells = {
                (x, y)
                for x in range(p["x"], p["x"] + p["w"])
                for y in range(p["y"], p["y"] + p["h"])
            }
            assert not used & cells, panel["title"]
            used |= cells


@pytest.mark.parametrize("panel", PANELS)
def test_every_chart_explains_itself(panel):
    if panel["type"] != "text":
        assert panel["title"]
        assert panel["description"]


@pytest.mark.parametrize("panel", PANELS)
def test_charts_only_use_metrics_that_exist(panel):
    for target in panel["targets"]:
        for metric in re.findall(r"\bshield_[a-z0-9_]+", target.get("expr", "")):
            assert metric in known_metrics(), metric


@pytest.mark.parametrize("panel", PANELS)
def test_charts_with_several_lines_have_a_legend_with_values(panel):
    if panel["type"] in ("timeseries", "trend"):
        legend = panel["options"]["legend"]
        several = len(panel["fieldConfig"]["overrides"]) > 1
        assert legend["showLegend"] is several
        if several:
            assert legend["displayMode"] == "table"
            assert legend["calcs"]


@pytest.mark.parametrize("panel", PANELS)
def test_no_chart_has_two_vertical_scales(panel):
    assert "axisPlacement" not in json.dumps(panel)


def test_colors_follow_the_query_and_the_payer():
    for dashboard in DASHBOARDS.values():
        colors = {}
        for panel in dashboard["panels"]:
            for override in panel["fieldConfig"]["overrides"]:
                for item in override["properties"]:
                    if item["id"] == "color" and "fixedColor" in item["value"]:
                        name, color = override["matcher"]["options"], item["value"]["fixedColor"]
                        assert colors.setdefault(name, color) == color
    assert len(set(builder.PAYER_COLORS.values())) == len(builder.PAYER_COLORS)
    ss1 = [color for name, color in builder.QUERY_COLORS.items() if name.startswith("ss1")]
    assert len(set(ss1)) == len(ss1)


def test_sql_uses_the_table_of_the_contract():
    columns = set(contracts.tables()["gold.metrics_windowed"]["columns"])
    queries = [
        target["rawSql"]
        for dashboard in DASHBOARDS.values()
        for panel in dashboard["panels"]
        for target in panel["targets"]
        if "rawSql" in target
    ]
    assert len(queries) == 2
    for query in queries:
        used = set(re.findall(r"max\((\w+)\)", query)) | {"window_start", "risk_model_version"}
        assert used <= columns
        # Simulated dates are far from today, so Grafana's time range would hide them.
        assert "$__timeFilter" not in query


def test_every_data_source_exists():
    path = builder.OUTPUT.parent / "provisioning" / "datasources" / "datasources.yml"
    sources = yaml.safe_load(path.read_text(encoding="utf-8"))["datasources"]
    known = {(source["type"], source["uid"]) for source in sources}
    for dashboard in DASHBOARDS.values():
        for panel in dashboard["panels"]:
            for target in panel["targets"]:
                source = target["datasource"]
                assert (source["type"], source["uid"]) in known
