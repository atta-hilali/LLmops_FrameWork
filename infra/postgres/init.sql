-- Runs once, when the database is created.

-- MLflow's own database.
CREATE DATABASE mlflow;

-- SS6 (Person B) copies gold.metrics_windowed here, for the Grafana dashboards.
-- tests/unit/test_infra.py checks that the columns match contracts/tables.yaml.
-- SS6 must use INSERT ... ON CONFLICT ... DO UPDATE, so a retry does not fail.
CREATE TABLE metrics_windowed (
    window_start       timestamptz NOT NULL,
    window_end         timestamptz NOT NULL,
    payer_id           text NOT NULL,
    risk_model_version text NOT NULL,
    labeled_count      bigint NOT NULL,
    precision          double precision,
    recall             double precision,
    f1                 double precision,
    false_alarm_rate   double precision,
    abstention_rate    double precision,
    llm_share          double precision,
    p95_latency_ms     double precision,
    PRIMARY KEY (window_start, payer_id, risk_model_version)
);
