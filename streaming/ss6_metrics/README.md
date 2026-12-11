# SS6: quality metrics (Person B)

Reads the change feed of `gold.labeled_predictions`, finds the simulated days that
changed, computes them again and MERGEs one row per (day, payer and `ALL`, model
version) into `gold.metrics_windowed`. Then it copies the rows to the Postgres table
`metrics_windowed` (`INSERT ... ON CONFLICT DO UPDATE`) for Grafana.

- **Metrics:** precision, recall, F1 and false-alarm rate of the `high` risk level
  against the outcome (`denied`/`paid` only); abstention rate; LLM share (claims at
  high risk, which SS3 sends to the LLM); p95 latency (risk model + LLM).
- **Trigger:** `SS6_TRIGGER_S`, default 30 s. Postgres: `POSTGRES_HOST` (empty: no copy).

Run alone: `make ss6`.
