# Person A: what exists and what Person B must provide

Person A's part covers the project setup, the claim generator, SS1, SS3, SS5, the
LLM service, monitoring, drift detection, and the release gates. Person B's part
covers the payer simulator, SS2, SS4, SS6, the risk model, the review screen,
fine-tuning, evaluation, and the Prefect flows.

[decisions.md](decisions.md) explains the choices.
[verification.md](verification.md) gives the test results and what is still open.

## Start the stack

You need Docker, `make` and Python 3. On Windows, run these commands in WSL.

```bash
cp .env.example .env     # then change every "change-me" password
make up                  # build, start, and wait until everything is ready
make ss1 ss3 ss5 drift   # start the streaming jobs and the drift monitor
make generate DURATION=600
```

The first start takes a long time, because it builds MinIO from source and
downloads the LLM. `make help` lists all the commands.

To run without a real LLM, set `LLM_BACKEND=fake` and an empty `COMPOSE_PROFILES=`
in `.env`. The LLM service then gives simple, fixed answers.

**Never run `make failure-test` on data you want to keep: it deletes all the data
in the stack.** Run the pipeline, failure and load tests on a new stack.

| Page | Address |
|---|---|
| Grafana (3 dashboards) | http://localhost:3000 |
| Prometheus alerts | http://localhost:9090/alerts |
| MinIO | http://localhost:9001 |
| MLflow | http://localhost:5000 |
| Spark master | http://localhost:8080 |
| Spark jobs SS1, SS3, SS5 | http://localhost:4041, http://localhost:4043, http://localhost:4045 |
| LLM service (API page) | http://localhost:8000/docs |

## What exists

| Part | Folder | What it does |
|---|---|---|
| Contracts | `contracts/` | Message schemas, topics, tables, features and categories. The code reads them, so they are the only definition. |
| Claim generator | `simulators/claim_generator/` | Creates claims from random or Synthea visits, with 8 types of error, and saves the truth. |
| Simulated clock | `simulators/clock.py` | One clock for both simulators. 1 simulated day is 120 real seconds. |
| SS1 Ingest | `streaming/ss1_ingest/` | Kafka to bronze and silver, with dead letters and deduplication. |
| SS3 Scoring | `streaming/ss3_scoring/` | Scores every claim, calls the LLM for risky ones, and runs shadow and canary models. |
| SS5 Feedback | `streaming/ss5_feedback/` | Saves reviewer decisions and adds the latest one to the labeled predictions. |
| Shared streaming code | `streaming/common/`, `streaming/run.py` | Parsing, Delta writes, health metrics, and the program that starts the jobs. |
| LLM service | `models/llm/`, `prompts/explain/` | Explains a claim with evidence that is checked, or abstains. |
| Alerts and dashboards | `monitoring/prometheus/`, `monitoring/grafana/` | 6 alert rules and 3 dashboards. |
| Drift monitor | `monitoring/drift/` | 5 types of checks. Sends alerts and asks Prefect to retrain. |
| Release tools | `pipelines/` | Gates G1 to G6, the bundle check, the shadow comparison, and challenger registration. |
| Infrastructure | `infra/`, `docker-compose.yml` | Docker images and setup steps. |
| Tests | `tests/`, `scripts/e2e.py` | Unit, contract, stream, injection and whole-stack tests. |

Each job is split in two: `transforms.py` has the logic, which is easy to test,
and `job.py` only reads and writes.

## Commands for releases

In these examples, MLflow, Kafka and the lake must be reachable. Set
`MLFLOW_TRACKING_URI`, `KAFKA_BOOTSTRAP_SERVERS` and the `LAKE_S3_*` variables.

```bash
# Run the gates. Exit code: 0 pass, 1 fail, 2 invalid input
python -m pipelines.gates --candidate new.json --champion old.json --bundle bundle.json

# Run the gates again, then make the candidate @challenger, in shadow
python -m pipelines.register --candidate new.json --champion old.json \
    --bundle bundle.json --reason "Learns the new MRI rule"

# Compare both models on the same live claims
python -m pipelines.shadow --champion shield-risk:1 --challenger shield-risk:2

# After a good comparison, give 20% of the claims to the challenger
python -m pipelines.register --start-canary --version 2 --reason "Shadow passed"
```

For the first release, use `--first-release` instead of `--champion`.

## What Person B's parts must provide

Start with `contracts/`. Changing a contract needs the agreement of both people
and a new version number.

### All parts

1. **Never let two Spark applications write to the same Delta table.** On S3, their
   commits can silently overwrite each other.
2. **Create no tables.** `streaming/create_tables.py` creates them all from
   `contracts/tables.yaml`.
3. Put each streaming job in the folder named in `streaming/run.py`, with a
   `config.yaml` and a `job.py`. `job.py` needs `TABLES` (the tables it uses) and
   `start(spark, config)`, which returns its queries. The config needs
   `trigger_seconds` and `checkpoint_root`. Start queries with `start_query` and
   write them with `append_once`, or with a MERGE that can run twice.
4. Add each job to `docker-compose.yml`, like `ss1`, and to the `spark-drivers`
   targets in `monitoring/prometheus/prometheus.yml`. Give `spark.executor.cores` the
   same value as `spark.cores.max`, so the job has one executor. Six task slots and
   3 GB of executor memory are free for SS2, SS4 and SS6.
5. SS1 saves a claim just before its service lines, so a claim can be visible for a
   moment without rows in `silver.service_lines`. The lines inside `silver.claims`
   (column `service_lines`) are always complete.
6. Kafka can contain a message more than once. Deduplicate `predictions` on
   `prediction_id`, and `claims.submitted` on `claim_id`.

### Payer simulator

1. Use the same clock: `SimClock.shared("/data/sim/clock.json", seconds_per_day=...)`,
   with the `app-data` volume and `SIM_SECONDS_PER_DAY`.
2. Send `payer.responses` with `claim_id` as the key, and the simulated time as
   `event_time`. A `DENIED` line needs a `group_code` and a `carc`.
3. Before any scenario, the rules must match the generator. Otherwise, clean claims
   are denied, or injected errors are paid:

   | Rule | Starting value |
   |---|---|
   | Authorization | Needed for `requires_auth` procedures in `codes.py`. **PAYER-B needs none for MRI** (70551, 72148, 73721). Scenario S1 adds that rule on day 10. |
   | Filing deadline | 90 days. Scenario S4 changes it to 60. |
   | Documents, matching codes, fees | `attachment`, `is_compatible` and `fee` (for each unit) in `codes.py`. |
   | Patient ID | Deny when `visits.is_valid_patient_id` is false. |
   | Duplicate | Same patient, date and lines as an earlier claim, but another `claim_id`. The same `claim_id` again is only a repeated message. |

4. Add a truth row with `record_type = payer_outcome` for each claim, using the
   `deltalake` package and `truth_store.storage_options()`, **never Spark**. These
   settings stop the two simulators from overwriting each other's commits.
5. For scenario S3, run the generator with the scenario: `make generate ARGS="--scenario S3"`.
   It reads the `generator` part of `simulators/scenarios/S3.yaml`.

### SS2 (features)

1. MERGE into `gold.features_current` on `feature_name` and `entity_key`. There must
   be one row for each pair.
2. Build `entity_key` from the parts listed in `contracts/features.yaml`, in the same
   order, joined with `|`. Example: `PAYER-B|72148`.
3. Fill `features_version` and `updated_at`. SS3 saves the version with each
   prediction, or `none` while the table is empty.
4. SS3 uses the default value when there is no row. Use the same defaults in the
   training data, and the features as they were at the time of the prediction.

### SS4 (outcomes)

1. **Run it in the same application as SS5:** `run.py ss4 ss5`, with the same
   `trigger_seconds`. In `docker-compose.yml`, replace the `ss5` service with one
   service for both. Never run both at the same time.
2. MERGE into `gold.labeled_predictions` on `prediction_id`, and put the MERGE inside
   `retry_on_conflict`. Feedback often arrives first, so the row may already exist.
3. Only change your own columns, never the `feedback_*` columns. When you add a
   missing row, leave them empty.
4. `outcome` is `denied` when at least one line is `DENIED`, `paid` when none is, and
   `no_response` after 30 days without an answer. **Please confirm this rule.** The
   drift monitor and the shadow comparison only use `denied` and `paid`.
5. `response_event_time` is the simulated time of the answer. The drift monitor uses
   it to count new labels.
6. A prediction has the same `event_time` as its claim, so your time condition works
   in a replay too.

### SS6 (metrics)

1. `gold.labeled_predictions` is updated in place, so an ordinary stream would fail.
   Read its change feed (`readChangeFeed`), and expect several changes for a row.
2. Use one application for SS6 (its 30 s trigger is different), and add one row per
   window, payer (and `ALL`) and model version to `gold.metrics_windowed`. Change
   rows with a MERGE. The drift monitor expects 1-day windows that follow each other.
3. Copy the rows to the Postgres table `metrics_windowed` with
   `INSERT ... ON CONFLICT ... DO UPDATE`. The quality charts stay empty until then.

### Risk model

1. Register it in MLflow as `shield-risk`. Its inputs are `model_inputs` in
   `contracts/features.yaml`: same names, same order, all `DOUBLE`, never null.
2. `predict` must return **one probability from 0 to 1 per row, not a class**. Many
   classifiers return a class by default, so wrap them. SS3 limits scores to this
   range, and uses the rules when a score is missing or NaN.
3. Train with the versions in `requirements/spark.txt`: Spark loads the model with
   them. A new library must be added there, and needs a new image.
4. SS3 checks `@champion` and `@challenger` in every micro-batch and needs no restart.

### Evaluation, promotion and rollback

1. Write one evaluation report for each model, following
   `evaluation_report.schema.json`. Evaluate the candidate and the champion on
   **exactly the same** golden, recent and stress sets. Otherwise, the gates refuse
   to compare them.
2. Fill every field of `release_bundle.schema.json`. Use `base` for
   `llm_adapter_version` when there is no adapter.
3. Use `pipelines.register` to set `@challenger`. Never set it directly, because that
   would skip the gates.
4. Promotion: move `@previous` to the old champion first, then `@champion` to the new
   one. Rollback: move `@champion` back to `@previous`. Set the tag `release.stage`
   of the challenger to `shadow`, then send a `model.events` message. SS3 follows the
   aliases and does not read these messages.

### Prefect

1. Name the deployment `retrain/default`. It must accept `reason` (text), `alert_ids`
   (a list) and `requested_at` (text).
2. Set `PREFECT_API_URL` in `.env`, for example `http://prefect:4200/api`, and add
   Prefect to the Compose network. Until then, alerts are sent and the request to
   retrain is saved and tried again.
3. Add a schedule if you want the weekly retraining of cahier 8.3.

### Review screen

1. Show predictions with `risk_level = high` or `abstained = true`.
2. Send `review.feedback` messages with `claim_id` as the key. Use the same
   `feedback_id` when the reviewer clicks twice: SS5 only keeps the first message.
3. Use a later `event_time` for each new decision. SS5 keeps the latest one, whatever
   order they arrive in.
4. Use `reviewer_id = SIM` for the simulated reviewer.
5. Never read the `truth` bucket from the screen itself.
