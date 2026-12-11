# Denial Shield commands. Run "make help" for the list.
# Before the first "make up": cp .env.example .env, then change the passwords.

# Delta must be the release built for this Spark version (Scala 2.13). The Spark
# image installs io.delta:delta-spark_4.1_2.13, which is built for Spark 4.1.
# tests/unit/test_project.py checks that every file uses these versions.
SPARK_VERSION := 4.1.4
DELTA_VERSION := 4.4.1
export SPARK_VERSION DELTA_VERSION

COMPOSE := docker compose
JOBS := $(COMPOSE) --profile jobs
RATE ?=
DURATION ?=
ARGS ?=
S ?=
V ?=

.DEFAULT_GOAL := help
.PHONY: help env up down reset ps logs package generate ss1 ss3 ss5 drift demo \
        lint test test-llm load-test failure-test real-llm-test e2e dashboards coverage \
        payer payer-status scenario ss2 ss6 learning review retrain model-status promote \
        rollback

help:  ## Show the commands
	@grep -hE '^[a-z0-9-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-14s %s\n", $$1, $$2}'

env:
	@test -f .env || { echo "There is no .env file. Run: cp .env.example .env"; exit 1; }
	@! grep -q '=change-me' .env || { echo "Change every change-me password in .env"; exit 1; }

up: env  ## Build and start the stack, and wait until it is ready
	$(COMPOSE) build
	$(COMPOSE) up -d || { python3 scripts/wait_for_stack.py 0; exit 1; }
	python3 scripts/wait_for_stack.py

down:  ## Stop the stack and keep the data
	$(COMPOSE) --profile '*' down

reset:  ## Stop the stack and delete all its data
	$(COMPOSE) --profile '*' down --volumes

ps:  ## Show the state of every container
	$(COMPOSE) --profile '*' ps --all

logs:  ## Follow the logs, for example: make logs ARGS=ss3
	$(COMPOSE) --profile '*' logs --follow --tail 100 $(ARGS)

package:  ## Build dist/shield.zip
	python3 scripts/package.py

generate: env  ## Send claims, for example: make generate RATE=20 DURATION=600
	$(COMPOSE) run --rm generator $(if $(RATE),--rate $(RATE)) $(if $(DURATION),--duration $(DURATION)) $(ARGS)

ss1: env  ## Start SS1 (ingest)
	$(JOBS) up -d ss1

ss3: env  ## Start SS3 (scoring)
	$(JOBS) up -d ss3

ss5: env  ## Start SS4 and SS5 (outcomes and feedback), which share one application
	$(JOBS) up -d ss5

ss2: env  ## Start SS2 (features, Person B)
	$(JOBS) up -d ss2

ss6: env  ## Start SS6 (metrics to Delta and Postgres, Person B)
	$(JOBS) up -d ss6

learning: env  ## Start Prefect and the trainer (deployment retrain/default)
	GIT_COMMIT=$$(git rev-parse HEAD) $(JOBS) up -d prefect trainer

review: env  ## Start the review screen (http://localhost:8501) and the simulated reviewer
	$(JOBS) up -d review-ui reviewer

retrain: env  ## Retrain now: datasets, training, evaluation, gates, registration
	GIT_COMMIT=$$(git rev-parse HEAD) $(JOBS) run --rm trainer \
		python -m models.risk_b1 release --reason "$(or $(ARGS),manual)"

model-status: env  ## Show the model behind @champion, @challenger and @previous
	$(JOBS) run --rm --no-deps trainer python -m pipelines.promote status

promote: env  ## Promote a challenger, for example: make promote V=2
	@test -n "$(V)" || { echo "Name a version: make promote V=2"; exit 1; }
	$(JOBS) run --rm --no-deps trainer python -m pipelines.promote promote \
		--version $(V) --reason "$(or $(ARGS),manual promotion)"

rollback: env  ## Make @previous the champion again
	$(JOBS) run --rm --no-deps trainer python -m pipelines.promote rollback \
		--reason "$(or $(ARGS),manual rollback)"

drift: env  ## Start the drift monitor
	$(JOBS) up -d drift-monitor

payer: env  ## Start the payer simulator (Person B)
	$(JOBS) up -d payer-simulator

payer-status: env  ## Claims in, answers out, and answers still waiting
	$(JOBS) run --rm --no-deps payer-simulator status

scenario: env  ## Switch a payer scenario on, for example: make scenario S=S1
	@test -n "$(S)" || { echo "Name a scenario: make scenario S=S1"; exit 1; }
	$(JOBS) run --rm --no-deps payer-simulator scenario $(S)

demo: up ss1 ss2 ss3 ss5 ss6 drift payer learning review  ## Start everything, then send claims for 10 minutes
	$(COMPOSE) run --rm generator --duration 600 --malformed-rate 0.01

lint:  ## Check the code style
	ruff check .

test:  ## Run every test that needs no running service
	pytest

test-llm:  ## Test prompt injection on the real model (Ollama must be running)
	pytest -m integration tests/integration

e2e: env  ## Test the whole pipeline on the running stack
	python3 scripts/e2e.py pipeline

failure-test: env  ## Kill the jobs while they work, then check that no row is lost or doubled
	python3 scripts/e2e.py failure

load-test: env  ## Send 100 claims per second for 5 minutes, then check that the lag recovers
	python3 scripts/e2e.py load

real-llm-test: env  ## Test the whole pipeline with the real LLM (LLM_BACKEND=ollama)
	python3 scripts/e2e.py real-llm

dashboards:  ## Build the Grafana dashboards again
	python3 -m monitoring.grafana.build_dashboards

coverage:  ## Show Synthea mapping coverage: make coverage ARGS=path/to/csv
	python3 -m simulators.claim_generator.synthea.loader --dir $(ARGS)

payer-test: env  ## Test the loop with the payer simulator (Person B)
	python3 scripts/e2e.py payer
