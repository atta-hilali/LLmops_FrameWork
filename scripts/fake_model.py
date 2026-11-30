"""Registers small fake risk models in MLflow, to test how SS3 follows the aliases.

Only for tests. The real "shield-risk" model belongs to Person B.

Usage:
    python fake_model.py register SCORE ALIAS   add a model that always gives SCORE
    python fake_model.py alias ALIAS VERSION    move an alias
    python fake_model.py stage VERSION STAGE    set the stage of a version
"""

from __future__ import annotations

import sys

import mlflow
from mlflow import MlflowClient

NAME = "shield-risk"


class ConstantModel(mlflow.pyfunc.PythonModel):
    """Gives every claim the same score."""

    def __init__(self, score: float) -> None:
        self.score = score

    def predict(self, context, model_input, params=None):
        """Return the score for each row."""
        return [self.score] * len(model_input)


def main() -> None:
    """Run the command."""
    command, first, second = sys.argv[1:4]
    client = MlflowClient()
    if command == "register":
        with mlflow.start_run():
            info = mlflow.pyfunc.log_model(
                name="model",
                python_model=ConstantModel(float(first)),
                registered_model_name=NAME,
                pip_requirements=[],
            )
        version = str(info.registered_model_version)
        client.set_registered_model_alias(NAME, second, version)
        print(f"VERSION {version}")
    elif command == "alias":
        client.set_registered_model_alias(NAME, first, second)
    elif command == "stage":
        client.set_model_version_tag(NAME, first, "release.stage", second)
    else:
        raise SystemExit(f"unknown command: {command}")


if __name__ == "__main__":
    main()
