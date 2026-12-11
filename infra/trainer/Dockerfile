# Person B's trainer: the Spark image (Spark, Delta, scikit-learn, MLflow) plus Prefect.
# It trains in Spark's local mode, so it needs no executor of the cluster.
# docker-compose.yml passes the Spark image as the "spark-base" context.
FROM spark-base
USER root
COPY requirements/trainer.txt /tmp/trainer.txt
COPY requirements/spark.txt /tmp/spark.txt
# The Spark packages keep their versions: Spark loads the model with them.
RUN set -eu; \
    uv pip install --python /opt/venv/bin/python --no-cache -r /tmp/trainer.txt -c /tmp/spark.txt; \
    rm /tmp/trainer.txt /tmp/spark.txt; \
    mkdir -p /data; \
    chown spark:spark /data
COPY models /opt/shield/models
COPY pipelines /opt/shield/pipelines
COPY simulators /opt/shield/simulators
COPY tests/integration/injection_cases.yaml /opt/shield/tests/integration/injection_cases.yaml
ENV PYTHONPATH=/opt/shield \
    PATH=/opt/venv/bin:$PATH
USER spark
WORKDIR /opt/shield
CMD ["/opt/venv/bin/python", "-m", "pipelines.retrain_flow", "serve"]
