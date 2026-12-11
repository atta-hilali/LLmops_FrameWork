# SS4: outcome join (Person B)

Joins each prediction with the payer's answer and MERGEs SS4's columns into
`gold.labeled_predictions` (never the `feedback_*` columns, which are SS5's).

- **outcome:** `denied` if a line is DENIED, `paid` if none is (REDUCED is paid),
  `no_response` after 30 simulated days without an answer. A late answer replaces
  `no_response`. `outcome_category` comes from the first denied line's CARC
  (`config.yaml`).
- **Inputs:** `silver.predictions` and `silver.responses` (two queries, so either
  can come last), `silver.claims` for the current simulated time.
- **Runs with SS5** in one Spark application: `run.py ss4 ss5` (Compose service
  `ss5`, `make ss5`), because both write `gold.labeled_predictions`.
