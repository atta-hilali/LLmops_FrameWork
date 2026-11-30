# scripts/

One-off setup scripts. Each one is idempotent: you can run it again safely.

## create_topics.py

**What it does.** Creates the six Kafka topics of spec 3.1 and one `<topic>.dlq`
dead-letter topic for each, with the partition count, cleanup policy and retention from
`config/kafka_topics.yaml`. On a re-run it creates only missing topics, raises partition
counts that are too low and resets drifted configs. It never deletes topics. If a topic has
*more* partitions than configured, it reports an error and exits 1, because Kafka cannot
reduce partitions.

**Run it alone.**

```bash
python -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
export KAFKA_BOOTSTRAP_SERVERS=<host:port of the broker from docker-compose.yml>
.venv/bin/python scripts/create_topics.py --dry-run   # show the plan
.venv/bin/python scripts/create_topics.py             # apply it
```

A `make topics` target will wrap this once the Makefile exists (see `docs/phase0-B-todo.md`).

**Inputs.**

| Input | Source | Required |
| --- | --- | --- |
| Topic list, partitions, retention, DLQ policy | `config/kafka_topics.yaml` (or `--config PATH`) | yes |
| Broker address | `KAFKA_BOOTSTRAP_SERVERS` env var | yes |
| Replication factor override | `KAFKA_REPLICATION_FACTOR` env var | no (config default: 1) |
| Wait for broker | `--timeout SECONDS` (default 60) | no |

**Outputs.** 12 topics on the broker; one log line per change. Exit status: 0 = cluster
matches config, 1 = a topic cannot be fixed safely, 2 = missing settings.

**Tests.** `pytest tests/unit/test_create_topics.py` checks the config against spec 3.1
and the create/update plan logic, without a broker.
