# Infrastructure

Docker images and setup steps, used by `docker-compose.yml`.

| Folder | Content |
|---|---|
| `app/` | The image for everything that does not need Spark |
| `spark/` | Spark 4.1.4 with Delta, Kafka, S3 and Python 3.11. All jars are in the image. |
| `minio/` | MinIO built from source, and `init.py`, which creates the buckets and accounts |
| `ollama/` | Ollama without its GPU files |
| `mlflow/` | MLflow with the PostgreSQL and S3 drivers |
| `kafka/` | `create_topics.py`, which creates the topics in `contracts/topics.yaml` |
| `postgres/` | The MLflow database, and the metrics table used by Grafana |

The setup steps can run again without changing anything. `init.sql` is different:
it only runs when the database is created.

## Storage accounts

| Account | Can write | Can read |
|---|---|---|
| `shield-lake` (streaming jobs, drift monitor) | bronze, silver, gold | The same |
| `shield-truth` (simulators, evaluation) | truth | truth, bronze, silver, gold |
| `shield-mlflow` (MLflow) | mlflow | The same |

The streaming jobs cannot read the truth, whatever their code does.

## Security

- Every port is only open on this computer.
- Passwords are in `.env`, which git ignores. CI scans the whole history for secrets.
- MinIO gets no more security updates (see [decisions.md](../docs/decisions.md)), and
  Kafka, Prometheus, MLflow and Ollama have no login. **Use this stack for
  development only.**

## Changing a version

Change `.env.example` and your `.env`. For Spark, Delta, MinIO, Ollama and MLflow,
also change the Dockerfile. For Spark and Delta, change the `Makefile`,
`requirements.txt` and `tests/conftest.py` too. **Use the Delta build made for your
Spark version.** Then run `pytest tests/unit/test_project.py`, which finds the
files you forgot. For MinIO, also change the commit, and for Ollama, both checksums.

## Processors

The stack works on amd64 (Intel and AMD) and arm64. CI runs the pipeline test on
both. Docker on an Apple Silicon Mac also uses arm64 images, but the stack has not
been tested on a real Mac.
