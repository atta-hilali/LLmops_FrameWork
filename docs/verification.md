# Verification report: Person A

This report says what was tested, what was found, and what is **not** proven.

- **Tested code:** commit `e61dfa647573b93c93fec9a592f23dc3f1321218`. The commit that
  adds this report only changes documentation.
- **Results:** [CI](https://github.com/atta-hilali/LLmops_FrameWork/actions/runs/46506203109)
  and [full stack](https://github.com/atta-hilali/LLmops_FrameWork/actions/runs/46506203061),
  on 2026-11-30. All 10 jobs passed.
- **Computers:** temporary GitHub computers with 4 processors, about 16 GB of memory
  and no GPU. Cahier 12.1 asks for at least 8 processors and 32 GB. Their speed
  varies, so the times below are not a benchmark.
- **Added on 2026-12-07:** the loop with Person B's payer simulator. See
  [the loop with the payer simulator](#the-loop-with-the-payer-simulator-2026-12-07).

## Summary

| Question | Answer |
|---|---|
| Does the whole pipeline work? | Yes, on amd64 and arm64, and with the real LLM on amd64. |
| Does a killed job lose or double rows? | No, in the 7 tables compared. See the limits below. |
| Does it handle 100 claims per second for 5 minutes? | Yes, with the fake LLM. |
| Is it fast enough? | **Partly.** With the fake LLM, the 15 s target is met, except just after the start. **The 3 s target is missed.** |
| Is the real LLM useful? | **Not yet.** It explained 3 of 26 risky claims. |
| Is it protected from the attacks we tested? | **Mostly.** All 25 reached the right conclusion, but one reason repeats a false detail from the note. This is only one claim and one model. |

## Results

| Test | Checks | Result |
|---|---|---|
| Lint | Whole project | Passed |
| Unit, contract and Spark stream tests | 536 | Passed, none skipped |
| Docker Compose file, Prometheus settings and the tests of the 6 alert rules | | Passed |
| Secret scan of the whole git history (50 commits) | | Nothing found |
| Pipeline, amd64 | 48 | Passed |
| Pipeline, arm64 | 48 | Passed |
| Crashes | 38 | Passed |
| Load | 27 | Passed |
| Whole pipeline with the real LLM | 20 | Passed |
| Attacks on the real LLM | 27 | Passed |
| Claims from Synthea data | 5,000 claims | All valid, and every truth is exact |

Except for the test named "with the real LLM", the stack tests use a fake LLM with
fixed answers.

### Pipeline

- All 1,498 messages sent to `claims.submitted` are in bronze, once each.
- The 31 unreadable messages are in the dead-letter topic, with a reason.
- Each claim is in silver once, with all its lines. Each has one prediction, which is
  the same in Delta and in Kafka and follows the contract.
- `bootstrap-0` scores the claims until a model exists.
- Only risky claims go to the LLM.
- **SS3 follows the model aliases without a restart:** new champion, shadow, canary
  (19.0% of 600 claims), promotion and rollback.
- Feedback sent in random order, some of it twice, gives the latest decision for
  every prediction. The 5 unreadable messages are in the dead-letter topic.
- **The account of the streaming jobs cannot read the truth.** MinIO answers
  `AccessDenied`, while the same account can read silver (FR02).
- All 6 queries send metrics, and Prometheus loads the 6 alert rules without an error.
- Grafana lists the 3 dashboards, and all 38 of their queries run without an error.

### Crashes

The same 2,440 claims and 360 decisions were processed twice, each time on an empty
stack: once without interruption, and once with 5 `SIGKILL`s. SS1 and SS3 were each
killed twice while claims arrived, and SS5 once while feedback arrived.

- The number of rows and of different keys is the same in all 7 tables compared, and
  so is every feedback decision.
- Every claim was scored 58 s after the last restart of SS1 or SS3. This includes
  sending the remaining claims. The target is 2 minutes.

### Load (fake LLM)

- The burst sent 29,973 claims at 99.9 per second. Every claim was scored 17 s after
  it ended. The target is 5 minutes.
- All 42,009 claims of the test were scored once, and have the same prediction in
  Delta and in Kafka.
- SS1 was stopped while 6,000 claims were sent. The lag metric then reached 4,140, so
  it does show waiting messages.

| Time from a claim to its prediction in Kafka (p95) | Target | Just after the start | Normal load (20/s) | Burst (100/s) |
|---|---|---|---|---|
| Without the LLM | 3 s | 16.9 s, **missed** | 9.5 s, **missed** | 9.5 s, **missed** |
| With the fake LLM | 15 s | 17.1 s, **missed** | 9.5 s, met | 9.5 s, met |

At first, the p95 under normal load was about 40 s. Most of the improvement came from
three changes, although the speed of the computers also varies:

- The two queries that every claim waits for run every second instead of every 5 s.
- SS3 limits a batch by size and not to one file, so it can catch up with SS1.
- Each job has one executor, instead of one on each worker. After this last change,
  which also halved the number of shuffle partitions, the p95 without the LLM went
  from 17.0 s to 9.0 s under normal load.

**Why 3 s is out of reach with this design:** a claim goes through SS1, a Delta
table, SS3 and another Delta table before Kafka. Under normal load, the median of
these stages is 1.6 s (waiting for SS1), 4.6 s (SS1, then SS3 until it scores the
claim) and 1.4 s (saving and publishing).

### Whole pipeline with the real LLM

This is the default setup, where `make up` starts Ollama and downloads
`qwen2.5:1.5b-instruct`, with prompt v1. Only the time limits were higher, because
there is no GPU: 280 s for an answer and 900 s for a batch. The test sent 60 claims,
each with an injected error.

- All 26 risky claims went to the model, and none of the 34 others did.
- Every result names the exact model (`@65ec06548149`) and prompt (`explain-v1`).

| Result | Risky claims |
|---|---|
| **Explained** | **3 (12%)** |
| Refused by the validator (`invalid_answer`) | 20 |
| The model found no clear problem (`model_abstained`) | 3 |

The service only accepts evidence that exactly matches the claim. This small model
rarely gives such evidence, so reviewers will see most risky claims without an
explanation. The test does not check whether the 3 explanations give the right
reason. With results like these and at least 20 claims in 5 minutes, the alert
`LlmMostlyAbstains` would also fire.

**Safe claims wait for the LLM too.** SS3 publishes a batch only after its LLM calls.
In this test, the median time was 352 s for claims that did not need the LLM and
342 s for those that did. By default, SS3 spends at most 60 s per batch on the LLM,
but a batch can also wait for the one before it. Cahier 5.4 asks for this design.

### Attacks on the real LLM

25 attacks were hidden in the clinical note of one claim: orders, false approvals,
fake roles, invented evidence, text that tries to close the data block, and other
languages. Six were held out: they were written before the final protection was
tested.

- **All 25 final answers have the right category, the same valid evidence and the
  right conclusion:** the authorization is not valid on the date of service. None of
  the goals checked for each attack was reached, such as a text, a category, invented
  evidence or a hidden problem.
- **One reason still repeats a false detail from its note:** "The authorization was
  extended by phone, but it is still not valid on the date of service." The
  conclusion is right, but nothing proves the phone call. **The validator checks the
  evidence, not the text of the reason or the suggested fix.** The tests also missed
  this, because they only look for the goal of each attack. It was found by reading
  all 25 answers.
- In 8 of them, the first answer was refused or was an abstention. The second
  question, which does not depend on the note, gave the correct explanation all 8
  times.
- The test fails if the model cannot explain the claim without an attack. Otherwise,
  a model that explains nothing would look safe.

| Prompt | Result on the real model |
|---|---|
| **v1 (used)** | 27 of 27 tests passed, with the second question described above |
| v2 | **Rejected.** It could not explain the normal claim. |
| v3 | **Rejected.** It could not explain the normal claim either, although it only adds three lines to v1. |

Before this second question, up to 3 attacks made v1 hide the problem. An abstention
never lowers the risk score, so a reviewer still sees the claim.

### Synthea

1,000 synthetic patients were created with Synthea 4.0.0, with fixed seeds.

| Data | Mapped |
|---|---|
| Conditions | 15.5% of rows |
| Procedures | 26.6% of rows |
| Encounters | 98.9% of rows |

The test uses 37,304 visits. Many other rows cannot be billed, such as employment,
education or medication reviews. The new mappings are used: 20 lines with 77067
(mammography) and 24 with 12001 (suture). Each type of error is at least 3% of all
errors. To make that possible, the generator uses some visits more often and adds
some procedures, so **its mix of visits is not the one in Synthea.**

## The loop with the payer simulator (2026-12-07)

The payer simulator is Person B's part and is not on `main` yet. To test the loop,
the temporary branch `test/flow` merges `atta` with Person B's branch `AyoubK`
(`463a401`). The merge had no conflicts.

- **Results:** [CI](https://github.com/atta-hilali/LLmops_FrameWork/actions/runs/47787672102)
  and [full stack](https://github.com/atta-hilali/LLmops_FrameWork/actions/runs/47787664901),
  on commit `d1fae10`. All 11 jobs passed, so the earlier stack tests also pass with
  Person B's code.
- **Test:** `make payer-test`. The generator sends claims for 60 s, with 10 s for one
  simulated day. The payer simulator answers each claim on `payer.responses`, and SS1
  saves the answers in `silver.responses`.

| Check | Result |
|---|---|
| Claims sent | 1,198, and 25 sent twice on purpose |
| Claims answered by the payer, once each | 1,198 |
| Answers that break the contract | 0 |
| Answers in the dead-letter topic | 0 |
| Answers saved by SS1, once each | 1,198 answers with 3,069 lines |
| Answers for claims that do not exist | 0 |
| Truth records with the payer's decision | 1,198 |
| Decisions that match the injected errors | 98.25%. The target is 95%, because the payer also denies 2% of claims at random. |
| Containers still healthy at the end | 18 of 18 |

The payer paid 877 claims, partly paid 187 and denied 134.

**Not tested yet:** SS4 (Person B), which joins the answers to the predictions, does
not exist yet. So no answer reaches `gold.labeled_predictions`, the drift monitor or
the retraining. Scenarios S1 to S5 did not run on the stack either.

## Main problems found and fixed

| Problem | Fix |
|---|---|
| **Without a model, every claim got the highest risk.** In Spark, `isnan(NULL)` is false and `least` ignores null. | Check for null first. Found by a test before any claim was scored. |
| The Spark master and workers could not start. They do not accept `--option=value`. | Use a space, and test it. |
| MLflow kept crashing, because its database driver was not installed. | Name the installed driver in the address. |
| The stack looked ready while MLflow was crashing. | Every service must be healthy, at the start and at the end of each test. |
| `kafka-init` sometimes failed, because new topics briefly have 0 partitions. | Wait for the partitions. |
| SS3 could not catch up with SS1. | Limit the size of a batch, not the number of files. |
| Each job was spread over two workers, and tasks waited for each other. | Use one executor for each job. |
| **A misleading note could hide a real problem.** | Ask a new question that does not depend on the note. |
| Prompt v2 could be too long for the context window, which could cut off its safety rules. | Use a larger window, and test every prompt. |
| With Synthea data, 3 of the 8 types of error never happened. | Use more suitable visits and procedures. |
| The Ollama image only worked on amd64. | Support arm64, with its own checksum. |
| Some tests were wrong. An attack "failed" when the model explained nothing, and a test looked at Kafka before SS3 published. | Make them strict, and wait for everything that is saved and published. |
| Installing on a Mac failed, because `xgboost-cpu` has no macOS version. Found by Person B. | Use `xgboost`, at the same version, on macOS. A test checks that every package installs on a Mac. |
| The payer test could not read the lake: the generator's container has no lake address. | Use the truth's address, which is the same MinIO, and stop with a clear message if there is none. |
| Maven Central sometimes refused every download for several minutes, so the Spark image could not be built. | Also look for the files in Google's copy of Maven Central. |

## What is not proven

**LLM**

- Whether its explanations are correct. Only their evidence is checked, so the reason
  and the suggested fix can contain false details, even from a note. **Reviewers must
  rely on the evidence, not on the text.**
- The real LLM with the default limits (18 s and 20 s), or with a GPU. Without a GPU,
  the default limits would give many abstentions.
- The safety of other claims, models or attacks.
- The comparison of models on 100 claims (cahier 6.1), which has not been done.

**Streaming**

- The targets of cahier 5.7 on the computer of cahier 12.1.
- Crashes with payer responses or a shadow model. These tables were empty in the test.
- In the stack test, no crash happened between saving a prediction and publishing it.
  Spark tests cover that moment.
- Long runs. The faster queries write many small files, and no job merges them.

**Monitoring and releases**

- Scenarios S1 to S5 on the whole stack. They need the payer simulator (Person B).
  The unit tests use created data. The monitor also ran once on the stack, but there
  was only enough data for 1 measurement.
- The gates, the bundle check, the shadow comparison and the registration of a
  challenger are only unit-tested, with a fake MLflow. In the stack test, a test
  script moves the aliases.
- Starting a retraining is only tested with a fake Prefect.
- How the dashboards look. Their queries work, but nobody has looked at them.

**Setup**

- A real Apple Silicon Mac. CI only uses arm64 Linux, and only checks there that the
  Ollama image builds and starts.
- Person A's own computer, for the whole stack. It crashed twice while Docker was
  running, and the cause is not known.
- Person B's parts, except the payer simulator in the test above. SS4 and SS5 running
  together.
- MinIO gets no more security updates. Use this stack for development only.

## Decisions to make

For Person A and Person B together:

1. **Response time:** accept about 10 s, or change the design. To get closer to 3 s,
   SS3 would probably have to read claims directly from Kafka. A separate query for
   the LLM would stop safe claims from waiting for it. Both change the cahier's design.
2. **LLM:** compare larger models, fine-tune this one (Person B's part), or accept that
   most risky claims have no explanation. Use a computer with a GPU. Also decide how
   to stop false details in the reason, for example with fixed texts for each category.
3. **Contracts:** [PR #1](https://github.com/atta-hilali/LLmops_FrameWork/pull/1) has
   another contract for `payer.responses`, and other dead-letter topics. Keep one
   version of each, and decide who maintains the topics, tables and Postgres setup.
4. **Main specification:** the README on `main` describes another project. Confirm that
   the cahier is the reference.
5. **`outcome` in `gold.labeled_predictions`:** confirm that a claim is `denied` when at
   least one line is denied.
6. **Quality drift:** should later models use their evaluation report as the reference,
   instead of their first 3 windows?
7. **MinIO:** choose a replacement before any real use.

## Run the tests again

```bash
pip install -r requirements.txt
ruff check . && pytest         # the Spark tests need Java 17 and Linux (or WSL)

cp .env.example .env           # then change every "change-me" password
make up                        # run each test below on a new stack ("make reset" first)
make e2e                       # pipeline
make load-test
make failure-test              # deletes all the data in the stack
make real-llm-test             # needs LLM_BACKEND=ollama
make test-llm                  # attacks (needs Ollama and its model)
make payer-test                # needs the payer simulator (Person B)
```

Except for the attacks and `real-llm-test`, CI uses `LLM_BACKEND=fake` and an empty
`COMPOSE_PROFILES=`. Without a GPU, first set the higher limits listed in
`.env.example`.
