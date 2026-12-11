"""The risk model: a gradient-boosting classifier behind an MLflow pyfunc.

SS3 loads it with ``mlflow.pyfunc.spark_udf(..., result_type="double")``, so
``predict`` returns one denial probability per row (never a class), for the
columns of ``model_inputs`` in contracts/features.yaml.
"""

from __future__ import annotations

from typing import Any

import mlflow
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier

from streaming.ss3_scoring.transforms import model_inputs


class RiskModel(mlflow.pyfunc.PythonModel):
    """Returns the probability of a denial for each claim."""

    def __init__(self, classifier: Any, columns: list[str]) -> None:
        self.classifier = classifier
        self.columns = columns

    def predict(self, context: Any, model_input: pd.DataFrame, params: Any = None) -> np.ndarray:
        """Return one probability from 0 to 1 per row. Missing inputs count as 0."""
        frame = pd.DataFrame(model_input)
        if not set(self.columns) <= set(frame.columns) and frame.shape[1] == len(self.columns):
            frame.columns = self.columns  # unnamed columns come in the contract's order
        values = frame.reindex(columns=self.columns).astype("float64").fillna(0.0)
        if not len(values):
            return np.zeros(0)
        probabilities = self.classifier.predict_proba(values.to_numpy())
        positive = (
            list(self.classifier.classes_).index(1) if 1 in self.classifier.classes_ else None
        )
        if positive is None:
            return np.zeros(len(values))
        return np.clip(probabilities[:, positive], 0.0, 1.0)


def fit(train: pd.DataFrame, settings: dict[str, Any], seed: int) -> RiskModel:
    """Train the classifier on the training set."""
    columns = model_inputs()
    classifier = HistGradientBoostingClassifier(
        max_iter=int(settings["max_iter"]),
        learning_rate=float(settings["learning_rate"]),
        max_leaf_nodes=int(settings["max_leaf_nodes"]),
        random_state=seed,
    )
    classifier.fit(train[columns].astype("float64").to_numpy(), train["label"].astype(int))
    return RiskModel(classifier, columns)


def log_model(model: RiskModel, name: str, tags: dict[str, str]) -> str:
    """Save the model in MLflow, register a new version and return its number.

    The class is saved by value, so the Spark executors only need scikit-learn
    and MLflow, which the Spark image has (requirements/spark.txt).
    """
    import cloudpickle

    import models.risk_b1.model as this_module

    cloudpickle.register_pickle_by_value(this_module)
    with mlflow.start_run(run_name=f"train-{name}"):
        mlflow.set_tags(tags)
        info = mlflow.pyfunc.log_model(
            name="model",
            python_model=model,
            registered_model_name=name,
            pip_requirements=[],
        )
        mlflow.log_params({"columns": ",".join(model.columns)})
    return str(info.registered_model_version)
