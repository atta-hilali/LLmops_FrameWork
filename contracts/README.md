# contracts/

JSON Schemas (draft 2020-12) for every Kafka message. They are the contract between
producers and consumers: a message that fails its schema goes to the topic's `.dlq`.

| Schema | Topic | Owner | Spec | Status |
| --- | --- | --- | --- | --- |
| `payer_response.schema.json` | `payer.responses` | B | 3.4 | draft v1.0 |
| `feedback.schema.json` | `review.feedback` | B | 3.6 | not written yet: spec 3.6 missing |
| claim schema | `claims.submitted` | A | 3.3 | on A's branch |
| prediction schema | `predictions` | A | 3.5 | on A's branch |

**Use it alone.**

```python
import json
from jsonschema import Draft202012Validator, FormatChecker

schema = json.load(open("contracts/payer_response.schema.json"))
Draft202012Validator(schema, format_checker=FormatChecker()).validate(message)
```

**Inputs.** A JSON message. **Outputs.** Valid / a list of validation errors.

**Rules.**
- Every message has a `schema_version`. A breaking change bumps it and needs a PR reviewed
  by the other person.
- Unknown top-level fields are rejected (`additionalProperties: false`), so a producer bug
  shows up in the DLQ instead of silently passing.
- Each schema has contract tests in `tests/contract/`: the spec example (valid) plus at
  least three invalid examples.

## payer_response.schema.json: choices to confirm

- `claim_status` is any non-empty string. Spec 3.4 shows only `PARTIAL`; the allowed values
  are an open question.
- A `DENIED` line must carry `group_code` and `carc` and must have `paid = 0`. `REDUCED`
  lines have no extra rule yet.
- `response_id` must look like `R-` plus at least 6 digits (the payer simulator is B's). The
  format of `claim_id` belongs to A's claim schema, so only "non-empty" is enforced here.
- `group_code` is limited to the X12 group codes CO, CR, OA, PI, PR.
