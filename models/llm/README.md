# LLM service

Explains why a payer could deny a claim. It returns an explanation only if every
piece of evidence is an exact copy from the claim. Otherwise, it abstains.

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
line IDs must be in the claim. After a refused answer, there is one retry. If that
fails too, the service abstains.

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

Prompts are in `prompts/explain/`. Never edit a released version. Add a new file,
such as `v2.yaml`, and choose it with `PROMPT_VERSION`. A new prompt goes through
the same gates as a new model.

## Settings

`LLM_BACKEND`, `LLM_MODEL`, `OLLAMA_URL`, `PROMPT_VERSION`, `LLM_TIMEOUT_S`,
`LLM_MAX_PARALLEL`, `LLM_SERVICE_HOST`, `LLM_SERVICE_PORT`. Keep `LLM_TIMEOUT_S`
below `LLM_CLIENT_TIMEOUT_S`, the limit in SS3, so SS3 receives the reason.

**Test:** `pytest tests/unit/test_llm.py`. For injection attacks on the real model,
start Ollama, then run `make test-llm`.
