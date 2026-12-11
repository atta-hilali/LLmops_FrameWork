# Risk model B1 (Person B)

`shield-risk` in MLflow: a scikit-learn gradient-boosting classifier behind an MLflow
pyfunc that returns one denial probability (0 to 1) per claim, for the 16
`model_inputs` of `contracts/features.yaml`.

| Step | Code | What it does |
|---|---|---|
| Datasets | `datasets.py` | Every answered claim, with SS3's own input code and the SS2 features as they were at scoring time. Label: the payer denied a line. Sets: **golden** (frozen once, never trained on), **recent** (last 2 simulated days), **train** (the rest). Saved as Parquet under `gold/datasets/<version>/`. |
| Training | `model.py` | Fixed seed; the class is saved by value, so Spark executors only need scikit-learn and MLflow. |
| Evaluation | `evaluation.py` | The report of `contracts/schemas/evaluation_report.schema.json`: golden F1, recent recall, LLM answers checked like SS3 reads them, the 18 prompt-injection cases, LLM cost. Candidate and champion use the same sets. |
| Release | `release.py` | Bundle with every version, then `pipelines.register` (gates G1-G6) makes it `@challenger` in shadow. The first release is promoted at once. |

```bash
make learning                  # Prefect server + trainer (deployment retrain/default)
make retrain                   # one run now, without waiting for the drift monitor
make model-status              # @champion, @challenger, @previous
make promote V=2               # after the shadow comparison (pipelines.shadow)
make rollback
```

The drift monitor starts `retrain/default` through Prefect with `reason`,
`alert_ids` and `requested_at`. `RETRAIN_CRON` adds a weekly run.
