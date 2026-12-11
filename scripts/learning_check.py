"""Checks Person B's learning loop: SS2, SS4, SS6 and the model SS3 uses.

It runs in the drift monitor's image, with the lake account (never the truth).
scripts/e2e.py prints and checks the result.
"""

from __future__ import annotations

import json
import os

from monitoring.drift.__main__ import read_table, storage_options


def main() -> None:
    """Print the result as JSON."""
    lake = storage_options(dict(os.environ))
    features = read_table("gold.features_current", ["feature_name", "entity_key"], lake)
    labeled = read_table(
        "gold.labeled_predictions",
        ["prediction_id", "outcome", "prediction_event_time", "feedback_id"],
        lake,
    )
    metrics = read_table("gold.metrics_windowed", ["window_start", "payer_id"], lake)
    predictions = read_table(
        "silver.predictions", ["prediction_id", "served_by", "risk_model_version"], lake
    )
    with_prediction = labeled[labeled["prediction_event_time"].notna()]
    result = {
        "features_rows": len(features),
        "feature_names": sorted(features["feature_name"].unique().tolist()),
        "features_keys_unique": bool(
            len(features) == len(features.drop_duplicates(["feature_name", "entity_key"]))
        ),
        "labeled_rows": len(with_prediction),
        "labeled_with_outcome": int(with_prediction["outcome"].isin(["denied", "paid"]).sum()),
        "labeled_keys_unique": bool(labeled["prediction_id"].is_unique),
        "feedback_rows": int(labeled["feedback_id"].notna().sum()),
        "metrics_rows": len(metrics),
        "metrics_payers": sorted(metrics["payer_id"].unique().tolist()),
        "served_by": predictions["served_by"].value_counts().to_dict(),
        "model_versions": sorted(predictions["risk_model_version"].dropna().unique().tolist()),
    }
    print("LEARNING " + json.dumps(result))


if __name__ == "__main__":
    main()
