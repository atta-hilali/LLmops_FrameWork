"""Builds the three Grafana dashboards.

    python -m monitoring.grafana.build_dashboards

Never edit the JSON files by hand: change this script and run it again.
tests/unit/test_dashboards.py fails if the files do not match the script.

Design rules:
- A query or a payer has the same color in every chart. The colors were checked
  for color blindness on Grafana's dark and light panels.
- Charts with several lines have a legend table with values, so nothing depends
  on color alone. A chart never has two different vertical scales.
- The state of every query is in a table, because one chart with a line for each
  query would be unreadable.
- Model quality uses simulated days. Its windows have simulated dates, so a
  Grafana time range such as "last hour" would hide them.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

OUTPUT = Path(__file__).resolve().parent / "dashboards"

PROMETHEUS = {"type": "prometheus", "uid": "prometheus"}
POSTGRES = {"type": "grafana-postgresql-datasource", "uid": "postgres"}

# In this order, neighbouring colors are also different for color-blind readers.
BLUE, ORANGE, AQUA, YELLOW, MAGENTA = "#338ced", "#e76624", "#00a888", "#d28e05", "#e24d8b"
GOOD, WARNING, CRITICAL = "#0aac23", "#fbb315", "#dc3c3d"

# Only one job is shown at a time, so two jobs can use the same color.
QUERY_COLORS = {
    "ss1_claims_bronze": BLUE,
    "ss1_claims_silver": ORANGE,
    "ss1_responses_bronze": AQUA,
    "ss1_responses_silver": YELLOW,
    "ss3_scoring": BLUE,
    "ss5_feedback": BLUE,
}
PAYER_COLORS = {
    "ALL": BLUE,
    "PAYER-A": ORANGE,
    "PAYER-B": AQUA,
    "PAYER-C": YELLOW,
    "PAYER-D": MAGENTA,
}

# The Pushgateway keeps the values of stopped jobs, so old values are hidden.
FRESH = "and on (job, query) (time() - push_time_seconds < 120)"

Json = dict[str, Any]


def fixed(color: str) -> Json:
    """Return a color setting that never changes."""
    return {"mode": "fixed", "fixedColor": color}


def steps(*limits: tuple[float | None, str]) -> Json:
    """Return color limits. Each color starts at its value."""
    return {
        "mode": "absolute",
        "steps": [{"value": value, "color": color} for value, color in limits],
    }


def color_by_name(colors: dict[str, str]) -> list[Json]:
    """Give each series its own color, whatever its position in the chart."""
    return [
        {
            "matcher": {"id": "byName", "options": name},
            "properties": [{"id": "color", "value": fixed(color)}],
        }
        for name, color in colors.items()
    ]


def prom(expr: str, legend: str = "", **extra: Any) -> Json:
    """Return a Prometheus query."""
    return {"datasource": PROMETHEUS, "expr": expr, "legendFormat": legend, **extra}


def sql(query: str) -> Json:
    """Return a Postgres query."""
    return {
        "datasource": POSTGRES,
        "rawQuery": True,
        "editorMode": "code",
        "format": "table",
        "rawSql": query,
    }


def panel(
    kind: str,
    title: str,
    targets: list[Json],
    size: tuple[int, int],
    description: str = "",
    unit: str = "none",
    options: Json | None = None,
    defaults: Json | None = None,
    overrides: list[Json] | None = None,
    **extra: Any,
) -> Json:
    """Return a panel. ``size`` is its width (24 is a whole row) and its height."""
    for index, target in enumerate(targets):
        target["refId"] = chr(ord("A") + index)
    result = {
        "type": kind,
        "title": title,
        "description": description,
        "gridPos": {"w": size[0], "h": size[1]},
        "targets": targets,
        "options": options or {},
        "fieldConfig": {
            "defaults": {"unit": unit, **(defaults or {})},
            "overrides": overrides or [],
        },
        **extra,
    }
    if targets:
        result["datasource"] = targets[0]["datasource"]
    return result


def stat(
    title: str,
    expr: str,
    unit: str,
    limits: Json,
    width: int = 4,
    description: str = "",
    decimals: int | None = None,
    empty: str = "No data",
) -> Json:
    """Return one large number."""
    defaults: Json = {"color": {"mode": "thresholds"}, "thresholds": limits, "noValue": empty}
    if decimals is not None:
        defaults["decimals"] = decimals
    return panel(
        "stat",
        title,
        [prom(expr, title)],
        (width, 4),
        description,
        unit,
        options={
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
            "colorMode": "value",
            "graphMode": "area",
            "textMode": "value",
        },
        defaults=defaults,
    )


def lines(
    title: str,
    targets: list[Json],
    unit: str,
    colors: dict[str, str] | None = None,
    width: int = 12,
    description: str = "",
    limit: float | None = None,
    maximum: float | None = None,
    kind: str = "timeseries",
    options: Json | None = None,
) -> Json:
    """Return a line chart. ``limit`` draws a dashed line at the alert limit."""
    custom: Json = {"drawStyle": "line", "lineWidth": 2, "fillOpacity": 0, "showPoints": "auto"}
    defaults: Json = {"custom": custom, "min": 0, "color": fixed(BLUE)}
    if maximum is not None:
        defaults["max"] = maximum
    if limit is not None:
        custom["thresholdsStyle"] = {"mode": "dashed"}
        defaults["thresholds"] = steps((None, "transparent"), (limit, CRITICAL))
    several = colors is not None and len(colors) > 1
    legend = (
        {"displayMode": "table", "placement": "bottom", "showLegend": True,
         "calcs": ["lastNotNull", "max"]}
        if several
        else {"showLegend": False, "displayMode": "list", "placement": "bottom", "calcs": []}
    )  # fmt: skip
    return panel(
        kind,
        title,
        targets,
        (width, 8),
        description,
        unit,
        options={
            "legend": legend,
            "tooltip": {"mode": "multi" if several else "single", "sort": "desc"},
            **(options or {}),
        },
        defaults=defaults,
        overrides=color_by_name(colors or {}),
    )


def note(text: str) -> Json:
    """Return a short explanation, as wide as the dashboard."""
    return panel("text", "", [], (24, 3), options={"mode": "markdown", "content": text})


def variable(name: str, label: str, query: Json | str, datasource: Json) -> Json:
    """Return a menu that chooses one value."""
    return {
        "type": "query",
        "name": name,
        "label": label,
        "datasource": datasource,
        "query": query,
        "refresh": 2,
        "sort": 1,
        "includeAll": False,
        "multi": False,
    }


def label_values(query: str) -> Json:
    """Return a Prometheus query that lists label values."""
    return {"query": query, "refId": "Variable"}


def dashboard(
    uid: str,
    title: str,
    description: str,
    panels: list[Json],
    variables: list[Json] | None = None,
) -> Json:
    """Place the panels from left to right, in rows, and build the dashboard."""
    x = y = row_height = 0
    for number, item in enumerate(panels, start=1):
        position = item["gridPos"]
        if x + position["w"] > 24:
            x, y, row_height = 0, y + row_height, 0
        position.update(x=x, y=y)
        x += position["w"]
        row_height = max(row_height, position["h"])
        item["id"] = number
    return {
        "uid": uid,
        "title": title,
        "description": description,
        "tags": ["denial-shield"],
        "schemaVersion": 41,
        "version": 1,
        "editable": False,
        "graphTooltip": 1,
        "refresh": "5s",
        "time": {"from": "now-30m", "to": "now"},
        "timezone": "utc",
        "templating": {"list": variables or []},
        "links": [
            {
                "type": "dashboards",
                "tags": ["denial-shield"],
                "title": "Denial Shield",
                "asDropdown": False,
                "includeVars": False,
                "keepTime": True,
            }
        ],
        "panels": panels,
    }


def query_table() -> Json:
    """Return the table with the state of every query."""
    columns = [
        ("input_rows_per_second", "Input rows/s", "none", 1),
        ("processed_rows_per_second", "Processed rows/s", "none", 1),
        ("batch_duration_seconds", "Batch duration", "s", 1),
        ("kafka_lag", "Kafka lag", "short", 0),
        ("state_rows", "State rows", "short", 0),
        ("state_memory_bytes", "State memory", "bytes", 0),
        ("batches_behind", "Batches behind", "none", 0),
    ]
    targets = [
        prom(f"shield_stream_{metric} {FRESH}", format="table", instant=True)
        for metric, *_ in columns
    ]
    names = {f"Value #{chr(ord('A') + i)}": column[1] for i, column in enumerate(columns)}
    overrides: list[Json] = [
        {
            "matcher": {"id": "byName", "options": title},
            "properties": [
                {"id": "unit", "value": unit},
                {"id": "decimals", "value": decimals},
            ],
        }
        for _, title, unit, decimals in columns
    ]
    overrides[-1]["properties"] += [
        {"id": "thresholds", "value": steps((None, GOOD), (1, WARNING), (3, CRITICAL))},
        {"id": "color", "value": {"mode": "thresholds"}},
        {"id": "custom.cellOptions", "value": {"type": "color-text"}},
    ]
    return panel(
        "table",
        "State of every query",
        targets,
        (24, 8),
        "Only queries that sent values in the last 2 minutes. There is an alert at "
        "3 batches behind.",
        options={"showHeader": True, "cellHeight": "sm"},
        overrides=overrides,
        transformations=[
            {"id": "joinByField", "options": {"byField": "query", "mode": "outer"}},
            {
                "id": "filterFieldsByName",
                "options": {"include": {"names": ["query", *names]}},
            },
            {"id": "organize", "options": {"renameByName": {"query": "Query", **names}}},
        ],
    )


def streaming_health() -> Json:
    """Return the dashboard of the streaming jobs."""

    def by_query(metric: str) -> list[Json]:
        return [prom(f'shield_stream_{metric}{{job="$job"}} {FRESH}', "{{query}}")]

    return dashboard(
        "shield-streaming",
        "Streaming health",
        "Speed, delay and memory of the streaming jobs (cahier 5.6).",
        [
            stat(
                "Active queries",
                'count(time() - push_time_seconds{query!=""} < 120)',
                "none",
                steps((None, CRITICAL), (1, GOOD)),
                description="Queries that sent values in the last 2 minutes. SS1, SS3 and "
                "SS5 have 6 in total. A query without new data also becomes inactive.",
                empty="0",
            ),
            stat(
                "Messages waiting in Kafka",
                f"sum(shield_stream_kafka_lag {FRESH})",
                "short",
                steps((None, GOOD), (2000, WARNING), (20000, CRITICAL)),
                description="The total for all queries. SS1 reads each topic with two queries, "
                "so a message can count twice.",
            ),
            stat(
                "Slowest batch / its interval",
                "max(shield_stream_batch_duration_seconds "
                f"/ shield_stream_trigger_interval_seconds {FRESH})",
                "none",
                steps((None, GOOD), (1, WARNING), (3, CRITICAL)),
                description="How long a batch takes, compared with its interval. "
                "There is an alert above 3.",
                decimals=1,
            ),
            stat(
                "Largest state / 1 GB limit",
                f"max(sum by (job) (shield_stream_state_memory_bytes {FRESH})) / 1073741824",
                "percentunit",
                steps((None, GOOD), (0.6, WARNING), (0.8, CRITICAL)),
                description="For the job with the largest state. There is an alert above 80%.",
                decimals=1,
            ),
            stat(
                "Late rows, last 5 minutes",
                "sum(increase(shield_stream_late_rows[5m]))",
                "short",
                steps((None, GOOD), (1, WARNING)),
                description="Rows dropped because they arrived after the watermark.",
                decimals=0,
            ),
            stat(
                "Streaming alerts",
                'count(ALERTS{alertstate="firing", alertname=~"Streaming.+"})',
                "none",
                steps((None, GOOD), (1, CRITICAL)),
                description="Open http://localhost:9090/alerts to see them.",
                empty="0",
            ),
            query_table(),
            lines(
                "Rows arriving per second",
                by_query("input_rows_per_second"),
                "none",
                QUERY_COLORS,
                description="Choose a job at the top of the page.",
            ),
            lines(
                "Rows processed per second",
                by_query("processed_rows_per_second"),
                "none",
                QUERY_COLORS,
                description="A healthy query processes rows at least as fast as they arrive.",
            ),
            lines(
                "Batch duration",
                by_query("batch_duration_seconds"),
                "s",
                QUERY_COLORS,
                description="Dashed line: 15 s, which is 3 times the 5 s interval of SS1 to SS5. "
                "The limit of SS6 is 90 s.",
                limit=15,
            ),
            lines(
                "Messages waiting in Kafka, by query",
                by_query("kafka_lag"),
                "short",
                QUERY_COLORS,
                description="After a burst, it must return to normal within 5 minutes "
                "(cahier 5.7).",
            ),
            lines(
                "State memory",
                by_query("state_memory_bytes"),
                "bytes",
                QUERY_COLORS,
                description="The state of each query. The 1 GB limit is for a whole job.",
            ),
            lines(
                "Late rows dropped since the job started",
                by_query("late_rows"),
                "short",
                QUERY_COLORS,
                description="It starts again at 0 when the job restarts.",
            ),
        ],
        [
            variable(
                "job",
                "Job",
                label_values("label_values(shield_stream_batch_id, job)"),
                PROMETHEUS,
            )
        ],
    )


def by_simulated_day(title: str, column: str, description: str) -> Json:
    """Return a chart with one line for each payer, by simulated day."""
    payers = ", ".join(
        f"max({column}) FILTER (WHERE payer_id = '{payer}') AS \"{payer}\""
        for payer in PAYER_COLORS
    )
    # Days are counted from the first window of all versions, so day 10 is the
    # same day whichever version is shown.
    query = (
        "SELECT (EXTRACT(EPOCH FROM window_start - "
        "(SELECT min(window_start) FROM metrics_windowed)) / 86400 + 1)::float8 "
        f'AS "Simulated day", {payers} FROM metrics_windowed '
        "WHERE risk_model_version = '$version' GROUP BY window_start ORDER BY 1"
    )
    return lines(
        title,
        [sql(query)],
        "percentunit",
        PAYER_COLORS,
        description=description,
        maximum=1,
        kind="trend",
        options={"xField": "Simulated day"},
    )


def model_quality() -> Json:
    """Return the dashboard of model quality and drift."""
    return dashboard(
        "shield-quality",
        "Model quality and drift",
        "Recall, precision and the drift checks (cahier 8).",
        [
            note(
                "**Quality charts** stay empty until SS6 (Person B) fills the Postgres table "
                "`metrics_windowed`. They use simulated days, where 1 day is 2 real minutes. "
                "**Drift panels** come from the drift monitor, once per simulated day."
            ),
            by_simulated_day(
                "Recall by payer",
                "recall",
                "Share of the denied claims that were flagged. Choose a model version at the "
                "top of the page. Scenario S1 should lower it for PAYER-B from day 10.",
            ),
            by_simulated_day(
                "Precision by payer",
                "precision",
                "Share of the flagged claims that were denied. Scenario S5 should lower it.",
            ),
            stat(
                "Values above their limit",
                "sum(shield_drift_exceeded)",
                "none",
                steps((None, GOOD), (1, WARNING)),
                width=6,
                description="In the latest check, for every type of drift.",
            ),
            stat(
                "Quality or label drift",
                'sum(shield_drift_exceeded{alert_type=~"quality_drift|label_drift"}) or vector(0)',
                "none",
                steps((None, GOOD), (1, CRITICAL)),
                width=6,
                description="These can start retraining. Input and prediction drift never do.",
            ),
            stat(
                "New labels since the last retraining",
                'max(shield_drift_value{alert_type="data_volume"})',
                "short",
                steps((None, BLUE)),
                width=6,
                description="Retraining starts at 2,000.",
            ),
            stat(
                "Time since the last drift check",
                'time() - max(push_time_seconds{job="drift"})',
                "s",
                steps((None, GOOD), (300, WARNING), (600, CRITICAL)),
                width=6,
                description="Normally less than 2 minutes.",
                decimals=0,
            ),
            panel(
                "table",
                "Values above their limit, in the latest check",
                [
                    prom(
                        "shield_drift_value and on (alert_type, payer_id, feature) "
                        "(shield_drift_exceeded == 1)",
                        format="table",
                        instant=True,
                    )
                ],
                (12, 8),
                "Empty when no value is above its limit.",
                options={"showHeader": True, "cellHeight": "sm"},
                defaults={"decimals": 3, "noValue": "No value is above its limit"},
                transformations=[
                    {
                        "id": "filterFieldsByName",
                        "options": {
                            "include": {"names": ["alert_type", "payer_id", "feature", "Value"]}
                        },
                    },
                    {
                        "id": "organize",
                        "options": {
                            "renameByName": {
                                "alert_type": "Type",
                                "payer_id": "Payer",
                                "feature": "Feature",
                            }
                        },
                    },
                ],
            ),
            panel(
                "bargauge",
                "Highest PSI of each input (limit 0.2)",
                [
                    prom(
                        "sort_desc(max by (feature) (shield_drift_value"
                        '{alert_type="input_drift", feature!~"claim_volume:.+"}))',
                        "{{feature}}",
                        instant=True,
                    )
                ],
                (12, 8),
                "The highest value among all payers. Provider volumes are in the table, "
                "because they have another unit and limit.",
                options={
                    "displayMode": "basic",
                    "orientation": "horizontal",
                    "showUnfilled": True,
                    "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                },
                defaults={
                    "min": 0,
                    "max": 0.5,
                    "decimals": 2,
                    "color": {"mode": "thresholds"},
                    "thresholds": steps((None, BLUE), (0.2, CRITICAL)),
                },
            ),
        ],
        [
            variable(
                "version",
                "Model version",
                "SELECT DISTINCT risk_model_version FROM metrics_windowed ORDER BY 1",
                POSTGRES,
            )
        ],
    )


def llm_costs() -> Json:
    """Return the dashboard of the LLM service."""
    total = "sum(rate(shield_llm_requests_total[5m]))"
    abstained = 'sum(rate(shield_llm_requests_total{outcome="abstained"}[5m]))'
    buckets = "sum by (le) (rate(shield_llm_latency_seconds_bucket[5m]))"
    return dashboard(
        "shield-llm",
        "LLM service and cost",
        "Answers, abstentions, speed and tokens of the LLM service.",
        [
            stat(
                "Claims per minute",
                f"60 * {total}",
                "none",
                steps((None, BLUE)),
                description="Average of the last 5 minutes.",
                decimals=1,
            ),
            stat(
                "Abstention rate",
                f"({abstained} or vector(0)) / ({total} > 0)",
                "percentunit",
                steps((None, GOOD), (0.25, WARNING), (0.5, CRITICAL)),
                description="There is an alert above 50%, from 20 claims in 5 minutes.",
                decimals=0,
            ),
            stat(
                "p95 latency",
                f"histogram_quantile(0.95, {buckets})",
                "s",
                steps((None, GOOD), (15, WARNING), (18, CRITICAL)),
                description="Target: 15 s for a whole prediction (cahier 5.7). By default, "
                "the service abstains after 18 s.",
                decimals=1,
            ),
            stat(
                "Tokens per 1,000 claims",
                "1000 * sum(increase(shield_llm_tokens_total[30m])) "
                "/ (sum(increase(shield_llm_requests_total[30m])) > 0)",
                "short",
                steps((None, BLUE)),
                description="Only for claims sent to the LLM, in the last 30 minutes. The model "
                "runs on this computer, so tokens measure its work, not a price.",
            ),
            stat(
                "Retries per claim",
                f"(sum(rate(shield_llm_retries_total[5m])) or vector(0)) / ({total} > 0)",
                "percentunit",
                steps((None, GOOD), (0.25, WARNING)),
                description="How often the validator refused the first answer.",
                decimals=0,
            ),
            stat(
                "Claims in progress",
                "max(shield_llm_in_progress)",
                "none",
                steps((None, BLUE)),
                description="Claims being explained or waiting.",
            ),
            lines(
                "Results per minute",
                [
                    prom(
                        "60 * sum by (outcome) (rate(shield_llm_requests_total[5m]))",
                        "{{outcome}}",
                    )
                ],
                "none",
                {"explained": BLUE, "abstained": ORANGE},
                description="Average of 5 minutes.",
            ),
            lines(
                "Latency",
                [
                    prom(f"histogram_quantile(0.50, {buckets})", "p50"),
                    prom(f"histogram_quantile(0.95, {buckets})", "p95"),
                ],
                "s",
                {"p50": BLUE, "p95": ORANGE},
                description="Includes waiting and the retry. Dashed line: the 15 s target.",
                limit=15,
            ),
            panel(
                "bargauge",
                "Why the LLM abstained, last 30 minutes",
                [
                    prom(
                        "sort_desc(sum by (reason) "
                        '(increase(shield_llm_requests_total{outcome="abstained"}[30m])) > 0)',
                        "{{reason}}",
                        instant=True,
                    )
                ],
                (12, 8),
                "model_abstained: the model found no clear problem. invalid_answer: two answers "
                "could not be proven from the claim. timeout: the model was too slow.",
                options={
                    "displayMode": "basic",
                    "orientation": "horizontal",
                    "showUnfilled": False,
                    "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                },
                defaults={
                    "min": 0,
                    "decimals": 0,
                    "color": fixed(BLUE),
                    "noValue": "No abstentions",
                },
            ),
            lines(
                "Tokens per minute",
                [
                    prom(
                        "60 * sum by (kind) (rate(shield_llm_tokens_total[5m]))",
                        "{{kind}}",
                    )
                ],
                "short",
                {"prompt": BLUE, "completion": ORANGE},
                description="Tokens read (prompt) and written (completion) by the model.",
            ),
        ],
    )


def build() -> dict[str, str]:
    """Return the content of each dashboard file."""
    dashboards = {
        "streaming_health.json": streaming_health(),
        "model_quality.json": model_quality(),
        "llm_costs.json": llm_costs(),
    }
    return {name: json.dumps(value, indent=2) + "\n" for name, value in dashboards.items()}


def main() -> None:
    """Write the dashboard files."""
    OUTPUT.mkdir(exist_ok=True)
    for name, content in build().items():
        (OUTPUT / name).write_text(content, encoding="utf-8", newline="\n")
        print(f"built {OUTPUT / name}")


if __name__ == "__main__":
    main()
