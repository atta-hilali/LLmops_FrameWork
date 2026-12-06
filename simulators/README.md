# Simulators

They replace the real world. Nothing here uses real patient data. The payer
simulator (Person B) will be added here.

## Claim generator

It builds a clean claim, then adds errors on purpose, so the truth lists exactly
what is wrong with the claim. By default, 25% of claims have at least one error.

- **Input:** random visits, or a Synthea `csv` folder. Settings are in
  `claim_generator/config.yaml`.
- **Output:** Kafka `claims.submitted`, with `claim_id` as the key. The truth goes
  to a JSONL file and to the Delta table `truth.claim_labels`, **always before the
  claim is sent**.

```bash
# Print 3 claims, without Kafka or storage
python -m simulators.claim_generator --dry-run --count 3

# With the stack running
make generate RATE=20 DURATION=600
make generate ARGS="--burst --duration 300"
```

| Option | Use |
|---|---|
| `--burst` | 100 claims per second |
| `--malformed-rate 0.05` | Also send unreadable messages, to test the dead letters |
| `--synthea-dir FOLDER` | Build claims from Synthea data |
| `--scenario S3` | Apply the `generator` part of a scenario file, here a volume spike. Payer rules are switched on separately: `make scenario S=S1` |
| `--seed`, `--run-id` and `--virtual-time` together | Send exactly the same messages again |

If the generator stops before all the truth is in Delta, this adds what is
missing. It is safe to run more than once:

```bash
python -m simulators.claim_generator.truth_store --jsonl FILE --table URI
```

To see how much Synthea data `mapping.yaml` covers: `make coverage ARGS=path/to/csv`

## Simulated clock

`clock.py` is shared by both simulators. By default, 1 simulated day is 120 real
seconds. The first simulator saves the start time in a file, and the other one
reads it. To start again from day 1, delete all the data with `make reset`.

**Test:** `pytest tests/unit/test_claim_generator.py tests/unit/test_truth_store.py
tests/unit/test_synthea.py tests/unit/test_clock.py`
