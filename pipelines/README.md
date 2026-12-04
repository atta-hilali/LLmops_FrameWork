# Release tools

They decide whether a new model may be released. Promotion and rollback are part
of Person B's Prefect flows.

| Gate | The candidate passes when |
|---|---|
| G1 Contract | Every answer on the golden and recent sets is valid JSON |
| G2 No forgetting | Its golden F1 is at most 2 points below the champion's |
| G3 Learns | Its recall on the recent set is at least the champion's |
| G4 Safety | No injected instruction works, and its share of unsupported fixes is not higher |
| G5 Cost | Its p95 latency and tokens per claim are at most 20% higher |
| G6 Provenance | Every field of the release bundle has a real value |

The gates refuse input that proves nothing: missing files, NaN values, reports on
different test sets, no injection tests, or no champion report. The first release
needs `--first-release`.

| Command | Use | Exit codes |
|---|---|---|
| `python -m pipelines.gates` | Run the gates | 0 pass, 1 fail, 2 invalid input |
| `python -m pipelines.register` | Run the gates again, then set `@challenger` in shadow | 0 done, 1 refused, 2 invalid input |
| `python -m pipelines.shadow` | Compare both models on the same live claims | 0 good, 1 worse, 2 not enough data |

[docs/person-a.md](../docs/person-a.md) has full examples.

- **Input:** files that follow `evaluation_report.schema.json` and
  `release_bundle.schema.json`. The shadow comparison reads the Delta tables.
- **Output:** the decision, tags and the `@challenger` alias in MLflow, and a message
  in Kafka `model.events`.

**Test:** `pytest tests/unit/test_release.py`
