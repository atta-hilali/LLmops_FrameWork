# Monitoring

## Health of the jobs

After each micro-batch, every streaming query sends its metrics to the Pushgateway,
and Prometheus collects them. These alerts are in `prometheus/alerts.yml`:

| Alert | When |
|---|---|
| `StreamingFallingBehind` | 3 micro-batches in a row are behind |
| `StreamingBatchTooSlow` | A batch takes more than 3 times its interval |
| `StreamingStateTooLarge` | The state of a job is above 80% of 1 GB |
| `StreamingLateRows` | Rows arrived after the watermark and were dropped |
| `StreamingJobSilent` | No metrics for 3 minutes: the job stopped, or it has no new data |
| `LlmMostlyAbstains` | The LLM abstains on more than half of at least 20 claims |

**Test the alerts:** in `monitoring/prometheus`, run `promtool test rules alerts_test.yml`.

## Dashboards

Grafana has three: **Streaming health**, **Model quality and drift**, and **LLM
service and cost**. Never edit their JSON files. Change
`grafana/build_dashboards.py`, then run `make dashboards`.

The quality charts stay empty until SS6 (Person B) fills the Postgres table
`metrics_windowed`.

## Drift monitor

It runs once per simulated day, on the last complete day. It reads the Delta
tables without Spark.

| Type | Measure | Alert | Can start retraining |
|---|---|---|---|
| Input | PSI of each input | above 0.2 | Never |
| Input | Daily volume of each provider | more than 2 times its usual share | Never |
| Prediction | Jensen-Shannon distance | above 0.1 | Never |
| Label | Denial rate for each payer and procedure, compared with the 4 weeks before | up by more than 15 points | With 200 new labels for this payer |
| Quality | Recall and precision, compared with the model's first windows | down by more than 10 points, twice in a row | Yes |
| Data volume | New labels since the last retraining | 2,000 | Yes |

Groups with too little data are not measured. Each alert is sent once. A label
drift alert is sent again if it later has enough labels to ask for retraining.
There is at least one simulated day between two retraining runs. If Prefect cannot
be reached, the request is saved and tried again.

- **Input:** Delta tables `silver.*`, `gold.labeled_predictions` and
  `gold.metrics_windowed`.
- **Output:** Kafka `alerts`, metrics for Prometheus, and a Prefect run of
  `retrain/default`.

```bash
make drift                           # run it all the time
python -m monitoring.drift --once    # run one check (needs the LAKE_S3_* settings)
```

**Test:** `pytest tests/unit/test_drift.py tests/unit/test_dashboards.py`
