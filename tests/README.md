# Tests

| Folder or file | What it tests | Needs |
|---|---|---|
| `unit/` | Logic, contracts, project files and dashboards | Python 3.11 |
| `spark/` | Streaming jobs, with real queries, checkpoints and simulated crashes | Java 17, on Linux |
| `integration/` | Prompt-injection attacks on the real LLM | Ollama and its model |
| `../scripts/e2e.py` | The whole stack: pipeline, crashes and load | Docker and a new stack |

```bash
pip install -r requirements.txt
ruff check .
pytest                    # unit and Spark tests (Spark tests are skipped on Windows)
pytest -m integration tests/integration    # attacks on the real LLM

make up                   # then run one of these on a new stack:
make e2e
make failure-test         # deletes all the data in the stack
make load-test
make real-llm-test        # needs LLM_BACKEND=ollama
make payer-test           # needs the payer simulator (Person B)
```

GitHub Actions runs all of them:
- `ci.yml`: lint, unit and Spark tests, Docker Compose and alert checks, Synthea
  coverage, and a secret scan.
- `stack.yml`: the four stack tests, the pipeline test on arm64, and the injection
  attacks. Only `real-llm` uses the real model with the whole stack. The other stack
  tests use fixed LLM answers, so they say nothing about the speed of a real model.

Add a test for every bug you fix.
