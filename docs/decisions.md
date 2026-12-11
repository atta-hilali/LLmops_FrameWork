# Decision log

Each line gives a choice and the reason for it. "Cahier" means the Denial Shield
cahier des charges.

## How this version was made

| Date | Decision | Reason |
|---|---|---|
| 2026-11-30 | Person A's part was rebuilt from the cahier and Person A's task list. | `atta-part.bundle`, which had the earlier code, could not be found. This version has none of its commits or its 85 tests. If the bundle is found, the two versions will share no Person A commits. |
| 2026-11-30 | The branch is called `atta`. | Person A asked for this name. The task list says `atta-part`. |
| 2026-11-30 | The full stack is tested in GitHub Actions, not on Person A's computer. | That computer has 2 cores and 12 GB of memory, and it crashed twice while Docker was running. The cause is not known. Nothing has been tested on the hardware declared in cahier 12.1 (8 cores, 32 GB). |

## Versions

| Date | Decision | Reason |
|---|---|---|
| 2026-11-30 | Spark 4.1.4 with `io.delta:delta-spark_4.1_2.13:4.4.1` (Scala 2.13). | This Delta build is for Spark 4.1. The usual name, `delta-spark_2.13:4.4.1`, is built for Spark 4.2, and Delta 4.4.1 does not support Spark 4.3. `tests/unit/test_project.py` checks that every file uses the same versions. |
| 2026-11-30 | CI keeps the Spark packages in a cache. CI and the Spark image try a failed download up to 5 times. | One failed download from Maven Central stopped 52 Spark tests, although the package was available again soon after. |
| 2026-11-30 | `hadoop-aws` 3.4.2. | It is the Hadoop version included in Spark 4.1.4. |
| 2026-11-30 | Python 3.11 everywhere, installed in the Spark image with uv 0.13.10. | The official Spark image has Python 3.10, and the cahier asks for 3.11 or later and one version for all services. This also limits numpy to 2.4.6 and xgboost to 3.2.0: newer releases need Python 3.12. |
| 2026-11-30 | Kafka 4.3.2, in KRaft mode with one broker. | Cahier 12 asks for Kafka 4.x without ZooKeeper. One broker means one copy of each message, which is only suitable for development. |
| 2026-11-30 | MinIO `RELEASE.2025-10-15T17-29-55Z`, built from source. The commit is checked. | MinIO removed its images from Docker Hub and Quay, and its downloads return HTTP 410. This is the last official release. **Risk: it will get no more security fixes.** Its ports are only open on the local computer. Replace it before any real use. |
| 2026-11-30 | MinIO is set up with its Python SDK, not with `mc`. | The `mc` downloads are gone too, and this avoids building another program. |
| 2026-11-30 | Ollama 0.40.19, from the official archive without its GPU files. The checksum is checked. | The official image needs about 10 GB, mostly for GPU libraries. On a computer with a GPU, use `ollama/ollama:0.40.19`. |
| 2026-12-06 | On a Mac, the requirements use `xgboost` instead of `xgboost-cpu`, at the same version. | `xgboost-cpu` has no macOS version, so `pip install -r requirements.txt` failed on Person B's Mac. Linux, including the Spark image, still uses `xgboost-cpu`. |
| 2026-12-06 | CI and the full-stack tests also run on `main` and on pull requests into `main`. | Without this, the merged code and Person B's pull requests were never tested with the whole stack. A run on `main` also makes a Spark package cache that every branch can use. |
| 2026-12-06 | The generator applies the `generator` part of a scenario file: `make generate ARGS="--scenario S3"`. | Scenario S3 changes the number of claims, which only the generator controls (question 2 of Person B). |
| 2026-12-07 | The Spark image also downloads its jars from Google's copy of Maven Central, when Maven Central fails. | In CI, Maven Central refused every download for several minutes, 3 times in one day, so all 5 attempts failed and the stack did not start. The copy has the same files. |
| 2026-11-30 | The Ollama image works on amd64 and arm64, with one checksum for each. CI runs the pipeline test on both. | Ayoub (Person B) uses an Apple Silicon Mac (arm64). The first version of this image only worked on amd64. |
| 2026-11-30 | The LLM is `qwen2.5:1.5b-instruct`. | Person A's task list names it. It is an open model in the 1 to 3B range of cahier 6.1. The 100-claim comparison with other models (cahier 6.1) has not been done. |
| 2026-11-30 | MLflow v3.18.0, with the PostgreSQL and S3 drivers added. `--allowed-hosts` includes `mlflow:5000`. | The official image has neither driver. MLflow also refuses requests that use a host name it does not know. |
| 2026-11-30 | The MLflow database address starts with `postgresql+psycopg2://`. | With only `postgresql://`, the SQLAlchemy version in the MLflow image looks for another driver (`psycopg` 3), and MLflow keeps crashing. |
| 2026-11-30 | The stack is ready only when every service is **healthy**, not just running. | A service that keeps crashing is also "running" for a moment after each restart. MLflow once passed the check that way. |
| 2026-11-30 | PostgreSQL 16.16, Prometheus v3.13.5, Pushgateway v1.11.5 and Grafana 12.4.16. | These are exact, published versions. Grafana 12.4 was the smallest recent image. |

## Streaming

| Date | Decision | Reason |
|---|---|---|
| 2026-11-30 | **Only one Spark application may write to a Delta table.** SS4 (B) and SS5 (A) both write `gold.labeled_predictions`, so they must run together: `run.py ss4 ss5`. | On S3, Delta only protects writes made by one driver (`S3SingleDriverLogStore`). Two applications could silently overwrite each other's commits. This is the only exception to "one spark-submit per job" (cahier 5.9). |
| 2026-11-30 | After it creates the topics, `kafka-init` waits up to 30 s for their partitions. | Just after creating a topic, Kafka can report 0 partitions. The check then stopped the stack from time to time. |
| 2026-11-30 | One step (`lake-init`) creates every table before the jobs start. | For the same reason, two jobs must not create the same table at the same time. |
| 2026-11-30 | The ID of each Delta write (`txnAppId`) includes the ID of the streaming query. | Batch numbers restart at 0 with a new checkpoint. With a fixed ID, Delta would treat the new data as already saved and skip it. |
| 2026-11-30 | Checkpoints are in a shared Docker volume, not in MinIO. | Checkpoints need atomic renames, which S3 storage does not have. It also matches `/checkpoints/<job>/<query>` in cahier 5.5. All Spark containers must therefore run on the same computer. |
| 2026-11-30 | SS1 uses two queries for each topic: bronze with the dead letters, and silver. | If the silver query fails, the raw messages and dead letters are still saved. |
| 2026-11-30 | SS1 refuses event times before 2000 or from 2100. | One wrong date, such as year 9999, would move the watermark and make Spark drop every later claim. |
| 2026-11-30 | Conversions use `try_cast`. | Spark 4 uses ANSI mode, where an ordinary cast of a bad value stops the query. |
| 2026-11-30 | SS3 scores a batch once, saves it in Delta, then publishes the saved rows to Kafka. | A retried batch could get other LLM answers or another model. This way, Delta and Kafka always agree. |
| 2026-11-30 | The event time of a prediction is the event time of its claim. | It depends only on the data, so a replay gives the same value. The cahier's example is 2 seconds later. |
| 2026-11-30 | **Different from cahier 5.5:** the two queries that every claim waits for (`ss1_claims_silver` and `ss3_scoring`) run every second, not every 5 s. The other queries keep 5 s. The alerts still use 5 s, so a batch is slow above 15 s. | Two waits of up to 5 s cannot meet the targets of cahier 5.7 (3 s and 15 s). This writes more small files and uses more processor time. Change it with `SS1_CLAIMS_TRIGGER_S` and `SS3_TRIGGER_S`. |
| 2026-11-30 | SS3 limits a batch by size (512 KB, about 2,000 claims), not to one file. | SS1 writes a file in each batch. With one file per batch, SS3 could never catch up while claims kept arriving. Delta can go over this limit by one file. |
| 2026-11-30 | Each streaming job has one executor with all its cores (3 for SS1, 2 for SS3, 1 for SS5), and 2 shuffle partitions. The workers have 6 task slots each. | By default, Spark spreads a job's cores over the workers. Cached data and streaming state stay in one executor, and a task can wait up to 3 s for it. Fewer partitions also mean less state to save. The extra slots leave room for SS2, SS4 and SS6. **The number of partitions is saved in each checkpoint, so changing it needs new checkpoints.** |
| 2026-11-30 | SS1 saves claims before their service lines. | SS3 only needs the claim, so it can start sooner. A claim can be visible shortly before its lines. |
| 2026-11-30 | SS3 only looks for a saved batch in the first batch after a start. | Only that batch can be a retry. SS3 still only publishes rows that it has read back from Delta. |
| 2026-11-30 | SS3 spends at most 60 s per batch on the LLM, riskiest claims first. The others get an abstention (`llm_budget_exhausted`). | Without a limit, 2,000 slow calls could block a batch for more than an hour. |
| 2026-11-30 | `risk_level` is `high` from 0.5, the score from which claims go to the LLM, and `medium` from 0.3. | The review screen shows high-risk claims, so reviewers see every claim sent to the LLM. |
| 2026-11-30 | Until there is a model, `bootstrap-0` scores claims with the B0 rules, which are also saved for every claim. | It covers both the starting phase and FR09. The rules only use general billing knowledge, never the simulators' code. |
| 2026-11-30 | A challenger scores real claims only if its tag `release.stage` is `canary`. Any other value means `shadow`. | A missing or mistyped tag can never affect real predictions. |
| 2026-11-30 | A query is "behind" if it processes rows more slowly than they arrive, **or** if its Kafka lag keeps growing. | `maxOffsetsPerTrigger` also limits the input rate that Spark reports, so a query can look healthy during a burst while Kafka fills up. |
| 2026-11-30 | Delta reads each table's log with 4 tasks instead of 50. | The tables are small and read in every batch. In CI, the SS5 tests became almost twice as fast. |

## Simulation

| Date | Decision | Reason |
|---|---|---|
| 2026-11-30 | Patient IDs end with a check digit. | Otherwise, nothing in a claim would show that its patient ID is wrong. |
| 2026-11-30 | At the start, PAYER-B accepts MRI claims without an authorization. | Otherwise, every PAYER-B MRI claim would already have one, and scenario S1 would change nothing. |
| 2026-11-30 | 10% of the claims that are not late are sent 61 to 89 days after the visit. | Otherwise, cutting the deadline from 90 to 60 days (scenario S4) would have no effect. |
| 2026-11-30 | A patient has one payer, and at most one visit per day. | Otherwise, some claims would look like duplicates that are not in the truth. |
| 2026-11-30 | The truth is saved to disk before its claim is sent. | After a crash, there can be truth without a claim, but never a claim without its truth. |
| 2026-11-30 | The truth is in its own MinIO bucket, which the streaming account cannot read. | FR02: even a mistake in the scoring code cannot read the answers. |
| 2026-11-30 | Procedures that need an authorization, and authorization and document errors, have higher weights. | Few diagnoses lead to these procedures. Without this, authorization errors are less than 3% of all errors, which is too few to learn from. |
| 2026-11-30 | With Synthea data, half of the claims use a visit whose diagnosis can need an authorization. 80% of the suitable visits also get one more procedure that needs an authorization or a document. | Most usable Synthea visits are check-ups and dialysis. In the first CI run, 3 of the 8 error types never happened in 5,000 claims. After a first fix, each authorization error only happened once. **The mix of visits is therefore not the one in Synthea.** |
| 2026-11-30 | The run ID of the generator is part of its random seed. | Restarting it with the same seed would bill the same visits again, as unintended duplicates. For identical runs, use the same `--seed` and `--run-id` with `--virtual-time`. |

## LLM

| Date | Decision | Reason |
|---|---|---|
| 2026-11-30 | `<`, `>` and `&` are escaped in claim data. | A note containing `</claim_data>` cannot end the data block. |
| 2026-11-30 | A retry never includes the model's refused answer. | That answer may repeat an instruction hidden in a claim, which would then be in the trusted part of the prompt. |
| 2026-11-30 | If the first answer is refused or is an abstention, and the claim has a note, the second question is completely new. It leaves out the note, the first answer and its problems. | With prompt v1 on the real model, attacks hidden in a note made the model abstain on a claim that it normally explains. A first version of this change still listed the problems of the first answer. That was not enough: the note had influenced that answer, and three attacks still worked. It costs a second call for abstentions on claims with a note. |
| 2026-11-30 | Prompt v2 is rejected. Its number will not be used again. | It could not explain a normal claim: both answers invented a reason, and the validator refused them. Its first test looked good only because most attacks "failed" when the model explained nothing. |
| 2026-11-30 | Prompt v3 is rejected too, so v1 stays the default. | v3 only adds three lines to v1, but it could not explain a normal claim either. Small models can react strongly to small changes, so every prompt must be tested on the real model. With the new second question, v1 passed all 27 tests, including the 6 new held-out attacks. |
| 2026-11-30 | An injection test fails if the model cannot explain the claim without an attack. | A model that never explains anything would look perfectly safe. |
| 2026-11-30 | Some attacks are "held out": they are written before a change is tested. Once their results are used to change something, they become ordinary cases and new ones are written. | Otherwise, a prompt could pass its own test and still fail on new attacks. |
| 2026-11-30 | The context window has 10,240 tokens. | Prompt v2 is longer than v1. With the largest claim, it needs up to 8,606 tokens. A test checks every prompt version. |
| 2026-11-30 | Claims above 5,000 bytes get an abstention. | If the prompt is too long, its start, which has the safety rules, could be cut off. |
| 2026-11-30 | The service stops after 18 s, and SS3 after 20 s. | The service's answer reaches SS3 in time, with the reason for the abstention. |

## Drift and release

| Date | Decision | Reason |
|---|---|---|
| 2026-11-30 | PSI and the Jensen-Shannon distance are written in numpy instead of using Evidently. | They are two short formulas, and Evidently needs many packages. The tests compare the Jensen-Shannon distance with scipy, and PSI with a value calculated by hand. |
| 2026-11-30 | An extra check compares each provider's daily volume with its usual level, with a limit of 2 times. Like PSI, it only sends alerts. | Scenario S3 needs an alert. If PRV-03 (11% of claims) triples its volume, PSI only reaches 0.176, below the limit of 0.2. |
| 2026-11-30 | Label drift is calculated from `silver.responses`. | `gold.features_current` only has the latest value, so the 4-week baseline cannot be calculated from it. |
| 2026-11-30 | The "release value" in quality drift is the average of a model's first 3 windows. | The first model has no evaluation report. **To decide: should later models use their report instead?** |
| 2026-11-30 | There is at least one simulated day between two retraining runs. | The same drift appears in several checks, and one run is enough to react. |
| 2026-11-30 | Weekly retraining (cahier 8.3) is not part of the drift monitor. | Person A's tasks only include quality, label and data-volume triggers. It can be a schedule in Person B's Prefect flow. |
| 2026-11-30 | The gates refuse reports made on different test sets, reports without injection tests, and NaN values. The first release needs `--first-release`. | Missing or incomparable data must never count as a pass. |
| 2026-11-30 | Registering a challenger runs the gates again and ignores any saved decision. | A saved decision could be out of date or changed by hand. |

## Agreed between Person A and Person B

Person B chose on 2026-12-04 to align with Person A's work (branch `atta`, PR #2) for
every point below. Changing one of them needs the agreement of both people.

| Date | Decision | Reason |
|---|---|---|
| 2026-12-04 | **1. `payer.responses` contract:** `contracts/schemas/response.schema.json`, as merged from `atta`. `claim_status` is `PAID`, `DENIED` or `PARTIAL`. `event_time` is UTC with `Z`. New optional fields are accepted. A `DENIED` line needs a `group_code` and a `carc`. `response_id` must not be empty. There is no list of allowed `group_code` values, and `paid = 0` on `DENIED` lines is not checked. SS1 validates against this file. B's own schema was removed. | One shared file. The 8 agreed cases are in `tests/contract/test_response_contract.py` (`pytest -m contract`). |
| 2026-12-04 | **2. Dead-letter topics:** as in `contracts/topics.yaml`: one `.dlq` for each topic that a Spark job reads (`claims.submitted`, `payer.responses`, `review.feedback`), 1 partition, 30 days. `infra/kafka/create_topics.py` creates them. B's topic script was removed. | A single definition, used by `kafka-init`. |
| 2026-12-04 | **3. Owners:** contracts, topics (`kafka-init`), tables (`lake-init`, from `contracts/tables.yaml`) and the Postgres setup (`infra/postgres/init.sql`) are in Person A's files. The `owner` field of each table in `contracts/tables.yaml` says which job writes it. A change to a contract needs both people. | As merged from `atta`. |
| 2026-12-04 | **4. Main specification:** as on `atta`. The code and docs follow the Denial Shield cahier des charges; `README.md` is unchanged. | As merged from `atta`. Putting the cahier in the repo is still open. |
| 2026-12-04 | **5. `outcome` in `gold.labeled_predictions`:** `denied` when at least one line is `DENIED`, `paid` when none is, `no_response` after 30 days without an answer. | The rule in `docs/person-a.md` (SS4), which asked Person B to confirm it. |
| 2026-12-04 | **6. Response time:** later. | Not fixed on `atta`. The payer simulator samples 3 to 14 simulated days (cahier 4.3). |
| 2026-12-04 | **7. LLM:** `qwen2.5:1.5b-instruct` on Ollama. | Person A's choice (see Versions above). |

## Open decisions (cahier 15.2)

| date | owner | decision | choice | reason |
| --- | --- | --- | --- | --- |
| 2026-12-04 | A + B | Base LLM: 1–3B parameters, licence that allows fine-tuning | `qwen2.5:1.5b-instruct` | Person A's choice, accepted by B. The 100-claim comparison (cahier 6.1) is not done. |
| 2026-12-04 | A + B | LLM serving: vLLM or Ollama | Ollama 0.40.19 | Person A's choice. Runs on amd64 and arm64 (B's Apple Silicon Mac); vLLM has no Apple Silicon GPU backend. |
| 2026-12-04 | A + B | Orchestrator: Prefect or Airflow | Prefect | Person A's drift monitor calls the Prefect deployment `retrain/default` (`docs/person-a.md`). |
| 2026-12-04 | A + B | Hardware / GPU access | No GPU. The full stack is tested in GitHub Actions (amd64 and arm64). | See "How this version was made" above. |
| 2026-12-04 | A + B | Simulated clock speed | 1 simulated day = 2 real minutes (`SIM_SECONDS_PER_DAY`) | Cahier default, used by Person A's clock. |
| 2026-12-04 | A + B | Numeric thresholds | `risk_level` high from 0.5, medium from 0.3; release-gate thresholds: open | See Streaming above. Gate thresholds are not decided yet. |
