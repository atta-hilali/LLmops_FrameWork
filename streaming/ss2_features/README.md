# SS2: streaming features (Person B)

Computes the windowed features of `contracts/features.yaml` and MERGEs them into
`gold.features_current`, one row per (`feature_name`, `entity_key`). SS3 reads them.

- **Trigger:** new rows in `silver.claims` (every `SS2_TRIGGER_S`, default 10 s).
- **Inputs:** `silver.claims`, `silver.service_lines`, `silver.responses`.
- **Output:** `gold.features_current`, with `features_version` from the contract.
- **Windows:** each feature uses the window that ends at the last grid point (whole
  day, or whole hour for the 1-hour feature) of the newest claim's simulated time.
  An entity without events in its window goes back to its default value.
- **Training uses the same code** (`values_at_points`), so a claim gets the values
  SS3 saw when it scored it.

Run alone: `make ss2`, or `spark-submit ... streaming/run.py ss2`.
