# The official MLflow image has no PostgreSQL or S3 driver, so they are added here.
ARG MLFLOW_VERSION=v3.18.0
FROM ghcr.io/mlflow/mlflow:${MLFLOW_VERSION}
RUN pip install --no-cache-dir boto3==1.44.15 psycopg2-binary==2.9.13
