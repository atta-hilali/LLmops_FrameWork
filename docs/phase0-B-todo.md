# Phase 0 (Setup): Person B, remaining work

State on 2026-11-30: A has not pushed a branch yet. `main` holds only `README.md`, the
requirements spec v2.0. B's branch `AyoubK` holds what does not depend on A.

## Done on this branch

| Task | Files |
| --- | --- |
| Shared tooling: Ruff + Black + pytest config, pre-commit hooks | `pyproject.toml`, `.pre-commit-config.yaml`, `requirements-dev.txt`, `.gitignore` |
| 1. Kafka topics + DLQs, idempotent (script and unit tests) | `scripts/create_topics.py`, `config/kafka_topics.yaml`, `tests/unit/test_create_topics.py` |
| 3a. Payer response contract + tests (1 valid, 3 invalid) | `contracts/payer_response.schema.json`, `tests/contract/test_payer_response_schema.py` |
| 6. Open decisions table (choices left empty) | `docs/decisions.md` |
| Component READMEs | `scripts/README.md`, `contracts/README.md` |

## Blocked: needs input from B (not A)

- [ ] **Spec 3.6 (feedback message).** Paste it, then write `contracts/feedback.schema.json`
      and `tests/contract/test_feedback_schema.py`. Known so far: topic `review.feedback`,
      key `claim_id`, `schema_version`, `feedback_id` = UUID5 of `prediction_id` +
      `reviewer_id`, simulated reviewer `reviewer_id = "SIM"`. Missing: the other fields
      and the exact UUID5 namespace and concatenation rule.
- [ ] **Postgres table definitions** (dashboard tables + review queue). The spec text is
      needed before task 4 (`sql/postgres_init.sql`).
- [ ] **B's draft files** (`denial-shield` folder): not found on this Mac. Compare them with
      what is on this branch once located.

## Blocked: waits for A to push

Do these after A pushes. First: `git fetch --all`, then read A's branch with
`git log/diff main..origin/<A_BRANCH>`. Ask B before merging A's branch into this one.

- [ ] **Reconcile tooling.** If A also added `pyproject.toml` / pre-commit / CI, keep A's
      and drop or merge B's (`pyproject.toml`, `.pre-commit-config.yaml`,
      `requirements-dev.txt`). Pin versions the same way A does.
- [ ] **Taxonomy:** if `contracts/taxonomy.yaml` exists, it is the source of truth for
      prediction categories and evidence status (silver.predictions, gold tables).
- [ ] **Task 1, `make topics`:** add a small Makefile target (separate commit, listed in
      the PR) that waits for the Kafka healthcheck and runs `scripts/create_topics.py` with
      `KAFKA_BOOTSTRAP_SERVERS` from A's `.env` / Compose. Run it twice to prove idempotency.
- [ ] **Task 2, `scripts/create_tables.py` + `make tables`:** MinIO bucket + every Delta
      table of spec 3.2 (bronze, silver, gold, truth) with explicit schemas. Columns must
      match A's claim/prediction schemas and B's response/feedback schemas; report every
      mismatch to B. Bucket name, MinIO endpoint/credentials, Spark and Delta versions
      come from A's Compose file; check that each image has an arm64 build.
- [ ] **Task 4, Postgres init:** `sql/postgres_init.sql` mounted in A's Postgres service
      (small Compose change in its own commit), plus the command for a running container:
      `docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" < sql/postgres_init.sql`
      (service and variable names to be checked against A's Compose).
- [ ] **Task 5, review A's stack:** follow the README alone on the arm64 Mac, record every
      problem in `docs/review-phase0-B.md` (what failed / fix / does A need to act).
- [ ] **`make test` + CI:** make sure the contract and unit tests run in A's `make test`
      and in A's CI; add them in a small separate commit if not.
- [ ] **D1 check:** `make up` healthy → `make topics` and `make tables` (both twice) →
      produce 1 valid claim + 1 valid response → minimal Spark job or A's SS1 writes
      `bronze.claims_raw` / `bronze.responses_raw` → read the rows back from Delta → 1
      malformed message lands in its `.dlq` (if A's SS1 does not do DLQ routing yet,
      report it; SS1 is A's) → write the exact commands down for A.
- [ ] **PR:** merge `main` in (show B any conflict in A's files first), open
      `AyoubK → main` listing every change to A's files (Makefile, Compose, CI,
      README).

## Open questions for A and B

1. Which spec is the reference: Denial Shield (Kafka/Spark/Delta) or `README.md` v2.0 on main?
   Should the Denial Shield spec go into the repo (e.g. `docs/spec.md`)?
2. DLQ topics: same partitions as the source, delete policy, 30-day retention for all
   (proposed in `config/kafka_topics.yaml`)? Including `model.events.dlq`, whose source topic is compacted?
3. `payer.responses.claim_status`: allowed values (`PAID` / `DENIED` / `PARTIAL`?).
4. Must a `REDUCED` line carry `group_code` + `carc` (e.g. CO-45), like `DENIED`?
5. Strict schemas (`additionalProperties: false`) everywhere, so that any unexpected field
   goes to the DLQ? A's schemas must follow the same rule.
6. Bronze column names for Kafka metadata (`kafka_offset`, `kafka_partition`,
   `ingest_time`?). They are shared by SS1 (A) and create_tables (B).
7. Python version and dependency pinning (lock file or pinned requirements).
8. Slow network on B's Mac (about 20 KB/s measured): pulling the Kafka/Spark/MinIO images
   for D1 may need another network.
