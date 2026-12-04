# Person B: status and next steps

Updated 2026-12-04, after PR #2 (Person A) was merged into `main` and `main` into
`AyoubK`. Person B aligned with Person A's choices: shared contracts, topics, tables,
stack, pinned requirements, and full-stack tests in GitHub Actions
(see `docs/decisions.md`, "Agreed between Person A and Person B").

## Done

| Item | Where |
|---|---|
| Agreed `payer.responses` cases (8) as a contract test | `tests/contract/test_response_contract.py` (`pytest -m contract`) |
| Payer simulator: rules for PAYER-A to PAYER-D, reason codes, noise, 3-14 day delays, durable queue, Kafka service, CLI | `simulators/payer_simulator/` |
| Scenarios S1, S4, S5 (rule changes) and S3 (generator setting only) | `simulators/scenarios/` |
| Payer simulator tests: every rule type, scenarios before/on/after day 10, delays, noise rates, contract, agreement with the generator | `tests/unit/test_payer_simulator.py` |
| Compose service `payer-simulator`; `make payer`, `make payer-status`, `make scenario S=...` | `docker-compose.yml`, `Makefile` |
| Local streaming demo (folder instead of Kafka, Parquet instead of Delta) | `demos/stream_payer_responses/` |

## Waiting on a decision (A + B)

1. **Rule date.** Task 3 says rules are checked against the date of service
   (`rule_date: date_of_service`, the default). Then S1 and S4 take effect gradually
   after day 10, because claims arrive up to 89 days after the visit. With
   `rule_date: submission_date`, they switch sharply on day 10, as the D2 check
   expects. Compare: `python -m simulators.payer_simulator simulate --scenario S1`
   with and without `--rule-date submission_date`.
2. **S3 (volume spike).** The volume is in the generator (`volume_spikes` in its
   `config.yaml`). `make scenario S=S3` only prints the setting. How should it reach
   the running generator?
3. **S4 and S5 targets.** The cahier names no payer: S4 changes every payer; S5 makes
   PAYER-C stop requiring the therapy plan for 97110.
4. **`outcome` rule for SS4** is recorded in `docs/decisions.md` (decision 5).
5. **Swap task:** which new error type to add to the claim generator, and on which branch.
6. Not started: the review queue table, and the Postgres setup it needs.

## For Person A (found while testing on an arm64 Mac)

- `requirements/spark.txt` pins `xgboost-cpu==3.2.0`, which has no macOS wheel, so
  `pip install -r requirements.txt` fails on a Mac (it needs `cmake` to build).
  `xgboost==3.2.0` installs.
- The full stack does not fit on B's Mac (8 GB memory, 4 GB for Docker), like on A's
  computer: it is tested in GitHub Actions.
- A pull request cannot use the Spark-package cache made on the `atta` branch, so its
  first CI run downloads from Maven Central, which failed once (it passed on retry).

## Next for Person B

SS2 (features), SS4 (outcomes, in one application with SS5), SS6 (metrics and the
Postgres copy), the risk model, datasets, fine-tuning, promotion and rollback:
see `docs/person-a.md`, "What Person B's parts must provide".
