# Spark with Delta Lake, Kafka, S3 and Python 3.11, plus the streaming jobs.
# The master, the workers and every job use this image.
ARG SPARK_VERSION=4.1.4
FROM ghcr.io/astral-sh/uv:0.13.10 AS uv

FROM apache/spark:${SPARK_VERSION}-scala2.13-java17-python3-ubuntu
ARG SPARK_VERSION
ARG DELTA_VERSION=4.4.1
# The Hadoop version included in this Spark release.
ARG HADOOP_VERSION=3.4.2
# Google's copy of Maven Central. It is only used when Maven Central fails.
ARG MAVEN_MIRROR=https://maven-central.storage-download.googleapis.com/maven2/

USER root

# Download the jars now, so starting a job needs no internet access. The Delta
# package must be the one built for this Spark version: delta-spark_4.1 for 4.1.x.
# Maven Central sometimes refuses downloads for several minutes, so each file is
# also looked for in the mirror, and the whole download is tried up to 5 times.
COPY infra/spark/add_jars.py /tmp/add_jars.py
RUN set -eu; \
    spark_minor="${SPARK_VERSION%.*}"; \
    downloaded=no; \
    for attempt in 1 2 3 4 5; do \
        if /opt/spark/bin/spark-submit --master 'local[1]' --conf spark.jars.ivy=/tmp/ivy \
            --repositories "${MAVEN_MIRROR}" \
            --packages "io.delta:delta-spark_${spark_minor}_2.13:${DELTA_VERSION},org.apache.spark:spark-sql-kafka-0-10_2.13:${SPARK_VERSION},org.apache.hadoop:hadoop-aws:${HADOOP_VERSION}" \
            --class org.apache.spark.examples.SparkPi \
            "/opt/spark/examples/jars/spark-examples_2.13-${SPARK_VERSION}.jar" 1; \
        then downloaded=yes; break; fi; \
        rm -rf /tmp/ivy; \
        sleep $((attempt * 20)); \
    done; \
    test "$downloaded" = yes; \
    python3 /tmp/add_jars.py /tmp/ivy/jars /opt/spark/jars; \
    rm -rf /tmp/ivy /tmp/add_jars.py

# The base image has Python 3.10. The project uses 3.11 everywhere.
COPY --from=uv /uv /usr/local/bin/uv
COPY requirements/spark.txt /tmp/requirements.txt
RUN set -eu; \
    export UV_PYTHON_INSTALL_DIR=/opt/python; \
    uv venv --python 3.11 /opt/venv; \
    uv pip install --python /opt/venv/bin/python --no-cache -r /tmp/requirements.txt; \
    rm /tmp/requirements.txt
ENV PYSPARK_PYTHON=/opt/venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/venv/bin/python

COPY contracts /opt/shield/contracts
COPY streaming /opt/shield/streaming
COPY scripts/package.py /opt/shield/scripts/package.py
RUN set -eu; \
    cd /opt/shield; \
    /opt/venv/bin/python scripts/package.py; \
    mkdir -p /checkpoints /home/spark; \
    chown -R spark:spark /checkpoints /home/spark

ENV HOME=/home/spark
USER spark
WORKDIR /opt/shield
