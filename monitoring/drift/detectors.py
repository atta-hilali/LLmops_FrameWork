"""The drift checks (cahier 8.2). They only use DataFrames, so they are easy to test.

Each check returns all its measurements, not only the alerts, so the dashboard
can show a value getting closer to its limit. Groups with too little data are
left out, because a few claims can look like drift by chance.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

import pandas as pd

from monitoring.drift.stats import js_distance, psi

ALL = "ALL"
DAY = timedelta(days=1)


@dataclass(frozen=True)
class Limits:
    """Alert limits (cahier 8.2) and the least data each check needs."""

    psi: float = 0.2
    js: float = 0.1
    denial_rate_rise: float = 0.15
    quality_drop: float = 0.10
    volume_ratio: float = 2.0
    min_current_rows: int = 200
    min_reference_rows: int = 500
    min_lines: int = 30
    min_labeled: int = 30
    min_daily_claims: int = 30


@dataclass(frozen=True)
class Measurement:
    """One measured value. It is an alert when ``exceeded`` is true."""

    alert_type: str
    payer_id: str
    feature: str
    value: float
    threshold: float
    change: float
    window_end: datetime
    exceeded: bool
    message: str
    baseline: float | None = None
    support: int | None = None


def by_payer(frame: pd.DataFrame) -> list[tuple[str, pd.DataFrame]]:
    """Return the rows of all payers together, then the rows of each payer."""
    return [(ALL, frame), *((str(payer), rows) for payer, rows in frame.groupby("payer_id"))]


def split_days(
    frame: pd.DataFrame, window_end: datetime, reference_days: int = 7
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return the reference rows (the week before) and the rows of the current day."""
    start = window_end - DAY
    times = frame["event_time"]
    current = frame[(times >= start) & (times < window_end)]
    reference = frame[(times >= start - reference_days * DAY) & (times < start)]
    return reference, current


def input_drift(
    claims: pd.DataFrame,
    lines: pd.DataFrame,
    window_end: datetime,
    limits: Limits,
) -> list[Measurement]:
    """Measure the PSI of each input, for all payers together and for each payer."""
    checks = [
        (claims, "provider_id"),
        (claims, "plan_type"),
        (claims, "total_charge"),
        (claims, "line_count"),
        (claims, "note_length"),
        (lines, "procedure_code"),
    ]
    results = []
    for frame, feature in checks:
        reference, current = split_days(frame, window_end)
        groups = dict(by_payer(reference))
        for payer, rows in by_payer(current):
            before = groups.get(payer)
            if (
                before is None
                or len(rows) < limits.min_current_rows
                or len(before) < limits.min_reference_rows
            ):
                continue
            value = psi(before[feature], rows[feature])
            results.append(
                _psi_result(payer, feature, value, window_end, len(rows), limits)
            )

    # The mix of payers can only be measured on all payers together.
    reference, current = split_days(claims, window_end)
    if len(current) >= limits.min_current_rows and len(reference) >= limits.min_reference_rows:
        value = psi(reference["payer_id"], current["payer_id"])
        results.append(_psi_result(ALL, "payer_id", value, window_end, len(current), limits))
    return results


def _psi_result(
    payer: str, feature: str, value: float, window_end: datetime, support: int, limits: Limits
) -> Measurement:
    return Measurement(
        alert_type="input_drift",
        payer_id=payer,
        feature=feature,
        value=value,
        threshold=limits.psi,
        change=value,
        window_end=window_end,
        exceeded=value > limits.psi,
        message=f"{feature} changed for {payer}: PSI {value:.2f}, limit {limits.psi:.2f}",
        support=support,
    )


def provider_volume(
    claims: pd.DataFrame, window_end: datetime, limits: Limits
) -> list[Measurement]:
    """Compare each provider's daily number of claims with its usual level.

    PSI misses most volume spikes. When a provider with 11% of the claims sends
    3 times more, PSI only reaches 0.18 (scenario S3). Like PSI, this check
    raises an alert but never starts retraining.
    """
    reference, current = split_days(claims, window_end)
    if reference.empty or current.empty:
        return []
    # Days before the first claim must not lower the average.
    first_day = reference["event_time"].min().floor("D")
    days = (pd.Timestamp(window_end) - DAY - first_day) / DAY
    usual = reference["provider_id"].value_counts() / days
    today = current["provider_id"].value_counts()
    # A change in the total volume is not a spike of one provider.
    overall = len(current) / (len(reference) / days)

    results = []
    for provider, average in usual.items():
        count = int(today.get(provider, 0))
        if average < limits.min_daily_claims:
            continue
        ratio = count / average / overall
        results.append(
            Measurement(
                alert_type="input_drift",
                payer_id=ALL,
                feature=f"claim_volume:{provider}",
                value=ratio,
                threshold=limits.volume_ratio,
                change=ratio - 1,
                window_end=window_end,
                exceeded=ratio > limits.volume_ratio,
                message=(
                    f"{provider} sent {count} claims in one day, {ratio:.1f} times its usual "
                    f"share (limit {limits.volume_ratio:.1f})"
                ),
                baseline=1.0,
                support=count,
            )
        )
    return results


def prediction_drift(
    predictions: pd.DataFrame, window_end: datetime, limits: Limits
) -> list[Measurement]:
    """Measure changes in the share of high-risk claims and in the mix of categories.

    Both periods use the model that scored most claims of the current day.
    Otherwise, every release of a new model would look like drift.
    """
    reference, current = split_days(predictions, window_end)
    if current.empty:
        return []
    version = current["risk_model_version"].mode().iloc[0]
    reference = reference[reference["risk_model_version"] == version]
    current = current[current["risk_model_version"] == version]

    results = []
    groups = dict(by_payer(reference))
    for payer, rows in by_payer(current):
        before = groups.get(payer)
        if before is None:
            continue
        high = [(frame["risk_level"] == "high").astype(str) for frame in (before, rows)]
        category = [frame["category"].dropna() for frame in (before, rows)]
        for feature, (old, new) in {"high_risk_share": high, "category": category}.items():
            if len(new) < limits.min_current_rows or len(old) < limits.min_reference_rows:
                continue
            value = js_distance(old, new)
            results.append(
                Measurement(
                    alert_type="prediction_drift",
                    payer_id=payer,
                    feature=feature,
                    value=value,
                    threshold=limits.js,
                    change=value,
                    window_end=window_end,
                    exceeded=value > limits.js,
                    message=(
                        f"{feature} changed for {payer}: distance {value:.2f}, "
                        f"limit {limits.js:.2f}"
                    ),
                    support=len(new),
                )
            )
    return results


def label_drift(
    answered_lines: pd.DataFrame, window_end: datetime, limits: Limits
) -> list[Measurement]:
    """Compare the denial rate of the last 7 days with that of the 4 weeks before.

    ``answered_lines`` has one row for each line the payer answered:
    ``event_time`` (of the answer), ``payer_id``, ``procedure_code``, ``denied``.
    """
    start = window_end - 7 * DAY
    times = answered_lines["event_time"]
    current = answered_lines[(times >= start) & (times < window_end)]
    baseline = answered_lines[(times >= start - 28 * DAY) & (times < start)]
    keys = ["payer_id", "procedure_code"]
    rates = (
        current.groupby(keys)["denied"]
        .agg(["mean", "size"])
        .join(baseline.groupby(keys)["denied"].agg(["mean", "size"]), rsuffix="_before")
        .dropna()
    )
    results = []
    for (payer, procedure), row in rates.iterrows():
        if row["size"] < limits.min_lines or row["size_before"] < limits.min_lines:
            continue
        rise = float(row["mean"] - row["mean_before"])
        results.append(
            Measurement(
                alert_type="label_drift",
                payer_id=str(payer),
                feature=f"denial_rate:{procedure}",
                value=float(row["mean"]),
                threshold=limits.denial_rate_rise,
                change=rise,
                window_end=window_end,
                exceeded=rise > limits.denial_rate_rise,
                message=(
                    f"{payer} denies {row['mean']:.0%} of {procedure}, "
                    f"compared with {row['mean_before']:.0%} before"
                ),
                baseline=float(row["mean_before"]),
                support=int(row["size"]),
            )
        )
    return results


def quality_drift(
    metrics: pd.DataFrame, limits: Limits, release_windows: int = 3
) -> list[Measurement]:
    """Compare the recall and precision of the last 2 windows with the release values.

    The release value is the average of a model's first windows, weighted by
    their number of labels. An alert needs 2 windows in a row below the limit, so
    a single bad window is never enough. Windows with few labels are not used.
    """
    results = []
    usable = metrics[metrics["labeled_count"] >= limits.min_labeled]
    for (payer, version), rows in usable.groupby(["payer_id", "risk_model_version"]):
        rows = rows.sort_values("window_start")
        # The release windows must not include the 2 windows being checked.
        if len(rows) < release_windows + 2:
            continue
        previous, latest = rows.iloc[-2], rows.iloc[-1]
        in_a_row = previous["window_end"] == latest["window_start"]
        for feature in ("recall", "precision"):
            first = rows.iloc[:release_windows][[feature, "labeled_count"]].dropna()
            if first.empty or pd.isna(previous[feature]) or pd.isna(latest[feature]):
                continue
            release = float(
                (first[feature] * first["labeled_count"]).sum() / first["labeled_count"].sum()
            )
            drops = [release - float(row[feature]) for row in (previous, latest)]
            exceeded = bool(in_a_row) and min(drops) > limits.quality_drop
            results.append(
                Measurement(
                    alert_type="quality_drift",
                    payer_id=str(payer),
                    feature=f"{feature}:{version}",
                    value=float(latest[feature]),
                    threshold=limits.quality_drop,
                    change=-drops[1],
                    window_end=latest["window_end"].to_pydatetime(),
                    exceeded=exceeded,
                    message=(
                        f"{feature} of {version} for {payer} is {latest[feature]:.0%}, "
                        f"compared with {release:.0%} at release"
                    ),
                    baseline=release,
                    support=int(latest["labeled_count"]),
                )
            )
    return results
