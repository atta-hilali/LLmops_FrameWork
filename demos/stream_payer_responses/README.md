# Demo: streaming payer responses (Spark Structured Streaming)

**What it shows.** The `payer.responses` part of Denial Shield, running locally:

```
producer.py ──files──> inbox/ ──Spark stream──> contract check ──valid──> bronze/  ──Spark stream──> live stats (console)
                                                               └─invalid─> dlq/  (payload + error; never dropped)
```

- Every message is checked against the real contract, `contracts/schemas/response.schema.json`.
- Malformed messages go to `dlq/` with the reason (missing field, bad enum, broken JSON).
- A second streaming query reads bronze and keeps running totals per line status and
  group-code + CARC (`CO-197`, `CO-45`, ...).

**What is a stand-in (temporary).** This is not the production pipeline:
- a folder replaces the Kafka topic: Kafka comes with A's Compose file;
- Parquet replaces Delta Lake on MinIO;
- the producer's outcomes are random, not the payer rules engine (Phase 1);
- the real ingest job (SS1) is A's; this demo does not replace it.

## Run it

Needs Java 17+ and a Python with `pyspark`, `jsonschema[format-nongpl]` and `pyyaml`.
On B's Mac this is `~/spark-env`.

```bash
cd demos/stream_payer_responses
rm -rf _run                                   # fresh start (optional)

# terminal 1: start the streaming job (runs until Ctrl+C)
~/spark-env/bin/python stream_job.py

# terminal 2: send 40 messages, one per second (about 15% malformed)
~/spark-env/bin/python producer.py

# after stopping the job: read back what was stored
~/spark-env/bin/python show_tables.py
```

Restart the job without `rm -rf _run` to show that checkpoints prevent reprocessing:
already-read files are skipped, and only new files are processed.

## Config

`config.yaml`, each key overridable by `DEMO_<KEY>`, for example
`DEMO_MESSAGES=100 DEMO_MALFORMED_RATE=0.3 ~/spark-env/bin/python producer.py`.

| Key | Meaning | Default |
| --- | --- | --- |
| `workdir` | where `inbox/`, `bronze/`, `dlq/`, `checkpoints/` live | `demos/stream_payer_responses/_run` |
| `contract` | JSON Schema used for validation | `contracts/schemas/response.schema.json` |
| `seed` | producer random seed (reproducible runs) | 42 |
| `messages`, `interval_seconds` | how many messages, and the pause between them | 40, 1.0 |
| `malformed_rate` | share of messages broken on purpose | 0.15 |
| `trigger_seconds`, `max_files_per_trigger` | micro-batch interval and size | 5, 10 |

## Inputs and outputs

- **Input:** JSON files in `inbox/`, one message per file.
- **Outputs:**
  - `bronze/` (Parquet: `payload`, `source_file`, `ingest_time`);
  - `dlq/` (the same columns plus `error`);
  - console tables of `status`, `code`, `lines` and `paid_total`, updated every micro-batch.
