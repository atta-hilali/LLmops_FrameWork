# Contracts

The formats shared by every part of the project. The code reads these files
directly. A change needs the agreement of Person A and Person B, and a new
version number.

| File | Content |
|---|---|
| `schemas/*.schema.json` | The messages of each Kafka topic, dead letters, evaluation reports and release bundles |
| `topics.yaml` | Kafka topics: key, partitions and how long messages are kept |
| `tables.yaml` | Delta tables: columns, key and who writes them |
| `features.yaml` | Streaming features, and the exact inputs of the risk model |
| `taxonomy.yaml` | Denial categories, and the category of each injected error |

```python
import contracts

contracts.validation_errors("claim", message)  # an empty list means it is valid
contracts.tables()["silver.claims"]["columns"]
```

A message with an unknown `schema_version` goes to the dead-letter topic. New
optional fields are accepted.

**Test:** `pytest tests/unit/test_contracts.py`. It includes the examples from
the cahier, copied without changes.

`pytest -m contract` runs the agreed `payer.responses` cases (Person B), in
`tests/contract/test_response_contract.py`: what the shared response schema must
accept or refuse.
