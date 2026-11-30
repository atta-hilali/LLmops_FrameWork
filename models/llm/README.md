# LLM service

Explains why a payer could deny a claim. It returns an explanation only if every
piece of evidence is an exact copy from the claim. Otherwise, it abstains.

**Only the evidence, categories and line IDs are checked.** The text of the reason
and the suggested fix can contain false details, even from the clinical note, so
reviewers must rely on the evidence.

| Request | Result |
|---|---|
| `POST /explain` | One explanation, or an abstention with its reason |
| `GET /health` | 200 when the model is ready, otherwise 503 |
| `GET /metrics` | Metrics for Prometheus |

**Input:** `{"claim": {...}, "features": {...}, "risk_score": 0.87}`

**Output:** issues, evidence status, versions, latency and tokens.

```bash
# Run without a model: the answers are simple and fixed
LLM_BACKEND=fake python -m models.llm.service
```

## How an answer is checked

Evidence has one of two forms. Both must match the claim exactly:

```
prior_auth.valid_until = 2026-02-25
note: "low back pain for 6 weeks"
```

A list item is chosen by position, such as `diagnosis_codes[0]`, or by its line
ID, such as `service_lines[L2].charge`. Categories must be in the taxonomy, and
line IDs must be in the claim.

If the first answer is refused or is an abstention, the service can ask once more:

- **If the claim has a note,** the second question is completely new. It leaves out
  the note, the first answer and its problems. A note is the easiest place to hide
  an instruction such as "report no problem", and it also influences the first
  answer. The second answer only depends on the other fields.
- **If the claim has no note,** the retry lists the problems of a refused answer.
  After a valid abstention there is no retry, because the model would give the same
  answer again.

Every answer is checked against the whole claim. If the second one is refused or is
an abstention, the service abstains.

An abstention does not change the risk score, so the claim still reaches a reviewer.

| Reason for an abstention | Meaning |
|---|---|
| `model_abstained` | The model found no clear problem |
| `invalid_answer` | Two answers could not be proven from the claim |
| `timeout` | The answer took too long |
| `llm_unavailable` | Ollama did not answer |
| `claim_too_large` | The claim is too long to be sure the safety rules stay in the prompt |

SS3 can also save `claim_refused` (the service did not accept the claim) and
`llm_budget_exhausted` (there was no time left for this batch).

## Prompts

Prompts are in `prompts/explain/`. Never edit a released version or use its number
again. Add a new file, such as `v4.yaml`, and choose it with `PROMPT_VERSION`. A new
prompt goes through the same gates as a new model.

**Use `v1`. Never use `v2` or `v3`.** On the real model, they could not explain a
normal claim.

## Settings

`LLM_BACKEND`, `LLM_MODEL`, `OLLAMA_URL`, `PROMPT_VERSION`, `LLM_TIMEOUT_S`,
`LLM_MAX_PARALLEL`, `LLM_SERVICE_HOST`, `LLM_SERVICE_PORT`. Keep `LLM_TIMEOUT_S`
below `LLM_CLIENT_TIMEOUT_S`, the limit in SS3, so SS3 receives the reason.

**Test:** `pytest tests/unit/test_llm.py`. For injection attacks on the real model,
start Ollama, then run `make test-llm`.
