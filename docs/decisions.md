# Open decisions (spec 15.2)

Decisions that A and B settle together. Fill in `date`, `choice` and `reason` once agreed;
keep the row and add a new one if a decision is revisited later.

| date | owner | decision | choice | reason |
| --- | --- | --- | --- | --- |
|  | A + B | Base LLM: 1–3B parameters, licence that allows fine-tuning |  |  |
|  | A + B | LLM serving: vLLM or Ollama |  |  |
|  | A + B | Orchestrator: Prefect or Airflow |  |  |
|  | A + B | Hardware / GPU access (training and serving) |  |  |
|  | A + B | Simulated clock speed (default: 1 simulated day = 2 real minutes) |  |  |
|  | A + B | Numeric thresholds (risk score cut-off, release gates, drift alerts) |  |  |

## Notes for the discussion

- **Apple Silicon (arm64).** B's laptop is an arm64 Mac. vLLM has no Apple Silicon GPU
  backend; Ollama runs natively on macOS with Metal. If GPU access is not available, this
  weighs on the serving choice.
- **Spec mismatch.** The `README.md` on `main` is the requirements spec v2.0 ("Denial
  Analysis and Recovery Assistant"). It does not describe Kafka/Spark/Delta, and its open
  decisions (section 14.2) differ from the Denial Shield spec 15.2 used here. Agree which
  document is the reference before filling this table.
