# Demo script (Person B)

What can be shown live on a laptop, and where the full stack is shown instead. Run
everything from the repository root.

## 0. Setup (once)

```bash
python3.11 -m venv .venv311
.venv311/bin/pip install -r requirements.txt
```

(On a Mac, if `xgboost-cpu` fails to install, see `docs/phase0-B-todo.md`.)

## 1. Quality: lint, tests and contracts

```bash
.venv311/bin/ruff check .
.venv311/bin/python -m pytest -q --ignore=tests/spark --ignore=tests/unit/test_streaming_common.py
.venv311/bin/python -m pytest -q -m contract
```

The Spark tests run in CI (Linux); they need Spark and Java 17 locally.

## 2. Payer simulator and drift scenarios (no Kafka needed)

Person A's claim generator feeds the payer simulator in simulated time. Each command
prints, per simulated day of submission, which rule decided the lines. The scenario
switches on day 10.

```bash
# S1: PAYER-B starts requiring authorization for MRI on day 10
.venv311/bin/python -m simulators.payer_simulator simulate --days 16 --scenario S1 --payer PAYER-B --mri

# S4: the filing deadline drops from 90 to 60 days on day 10 (filing_deadline about doubles)
.venv311/bin/python -m simulators.payer_simulator simulate --days 16 --scenario S4 --no-noise

# S5: PAYER-C stops requiring attachments on day 10 (attachment_required drops to 0)
.venv311/bin/python -m simulators.payer_simulator simulate --days 16 --scenario S5 --payer PAYER-C

# S3 is a volume spike in the claim generator (PRV-03 x3, days 10-12)
.venv311/bin/python -m simulators.claim_generator --dry-run --count 3 --scenario S3
```

Points to show: every claim gets one answer (`claims in` = `answers out` + `waiting`),
the delays stay between 3 and 14 simulated days, and only the targeted lines change.

## 3. Spark Structured Streaming (local, no Docker)

A folder stands in for Kafka and Parquet for Delta. Uses the Spark environment in
`~/spark-env` (see `demos/stream_payer_responses/README.md`).

```bash
cd demos/stream_payer_responses && rm -rf _run
~/spark-env/bin/python stream_job.py      # terminal 1, until Ctrl+C
~/spark-env/bin/python producer.py        # terminal 2, once terminal 1 says "streaming"
~/spark-env/bin/python show_tables.py     # after Ctrl+C: bronze rows and the dead letters
```

Shows micro-batches (`foreachBatch`), contract validation, the dead-letter output with
the reason, a live aggregation, and checkpoints (restart without `rm -rf _run`: nothing
is read twice).

## 4. The full stack and the learning loop

It needs more memory than an 8 GB laptop has (Kafka, Spark with 5 jobs, MinIO,
MLflow, Postgres, Prefect, Grafana), so on this Mac it is shown from GitHub Actions:
workflow **Full stack**, job **Stack test (payer, amd64)**. Its log shows, in order:

1. the payer simulator answers every claim once, SS1 saves the answers;
2. SS2 fills `gold.features_current`, SS4 labels the predictions, SS6 writes
   `gold.metrics_windowed` and its Postgres copy;
3. the first risk model is trained, evaluated, passes gates G1 to G6 and becomes
   `@champion`;
4. SS3 scores new claims with that model (`risk_model_version = shield-risk:N`).

On a machine with 16 GB or more:

```bash
cp .env.example .env      # replace every change-me; LLM_BACKEND=fake, COMPOSE_PROFILES=
make demo                 # starts everything and sends claims for 10 minutes
make retrain              # first model: datasets, training, evaluation, gates, promotion
make scenario S=S1        # drift: PAYER-B needs authorization for MRI from day 10
make model-status         # after the drift monitor retrains: @challenger in shadow
make promote V=2          # or: make rollback
```

| Page | Address |
|---|---|
| Review screen | http://localhost:8501 |
| Grafana (quality dashboard fed by SS6) | http://localhost:3000 |
| MLflow (models, aliases, release reports) | http://localhost:5000 |
| Prefect (deployment retrain/default) | http://localhost:4200 |
| Spark jobs SS2, SS4+SS5, SS6 | http://localhost:4042, :4045, :4046 |
