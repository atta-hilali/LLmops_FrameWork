# Streaming jobs

| Job | Reads | Writes | Owner |
|---|---|---|---|
| SS1 Ingest | Kafka `claims.submitted`, `payer.responses` | `bronze.*`, `silver.claims`, `silver.service_lines`, `silver.responses`, dead letters | A |
| SS3 Scoring | `silver.claims`, `gold.features_current`, MLflow, LLM service | `silver.predictions`, `silver.predictions_shadow`, Kafka `predictions` | A |
| SS5 Feedback | Kafka `review.feedback` | `silver.feedback`, `gold.labeled_predictions`, dead letters | A |
| SS2, SS4, SS6 | See [docs/person-a.md](../docs/person-a.md) | | B |

Each job has `transforms.py` (the logic), `job.py` (reading and writing) and
`config.yaml` (topics, interval and limits).

```bash
make ss1 ss3 ss5                 # start the jobs
make logs ARGS=ss3               # follow the log of a job
docker compose --profile jobs restart ss3
```

`run.py` starts one or more jobs in one Spark application. To process the data
that is there and then stop, as in a replay, set `STREAM_TRIGGER=availableNow`.
The container must not restart automatically:

```bash
docker compose --profile jobs stop ss1
docker compose --profile jobs run --rm -e STREAM_TRIGGER=availableNow ss1
```

## Rules

1. **Only one application may write to a Delta table.** SS4 and SS5 share a table,
   so once SS4 exists, they must run together: `run.py ss4 ss5`.
2. **Never delete the checkpoint of a job while keeping its tables.** The job would
   read all the messages again and save them a second time. To start again, use
   `make reset`, which deletes everything.
3. A batch can run twice after a crash. Use `append_once`, or a MERGE that can run
   twice. In `foreachBatch`, call `persist()` before writing to several places.
4. Never use an ordinary cast on data from outside: in Spark 4, a bad value stops
   the query. Use the functions in `common/parsing.py`.
5. Check for null before `isnan`: for a null value, `isnan` is false and `least`
   ignores it. This mistake once gave every claim the highest risk.

**Test:** `pytest tests/unit/test_streaming_common.py tests/spark`. The Spark tests
need Java 17 and Linux (or WSL). On Windows they are skipped, and they run in CI.
