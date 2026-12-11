# One small image for everything that does not need Spark: the LLM service, the
# claim generator, the drift monitor, the release tools and the setup steps.
FROM python:3.11-slim-bookworm

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app

COPY requirements/app.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && rm /tmp/requirements.txt

RUN useradd --create-home --uid 1000 shield \
    && mkdir /data \
    && chown shield /data

COPY contracts ./contracts
COPY infra/kafka ./infra/kafka
COPY infra/minio ./infra/minio
COPY models ./models
COPY monitoring ./monitoring
COPY pipelines ./pipelines
COPY prompts ./prompts
COPY review_ui ./review_ui
COPY simulators ./simulators
# The drift monitor only uses the table locations, which do not need Spark.
COPY streaming ./streaming

ENV PYTHONPATH=/app
USER shield
VOLUME /data
CMD ["python", "-m", "models.llm.service"]
