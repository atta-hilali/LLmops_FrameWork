"""Project files agree with each other: versions, settings, Docker setup and contracts."""

import re
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest
import yaml

import contracts
from infra.kafka.create_topics import topic_settings, wait_for_partitions
from infra.minio.init import LAKE_BUCKETS, TRUTH_BUCKET, accounts
from scripts.wait_for_stack import status

ROOT = Path(__file__).resolve().parents[2]


def read(name):
    return (ROOT / name).read_text(encoding="utf-8")


def env_example():
    lines = [line for line in read(".env.example").splitlines() if re.match(r"[A-Z]", line)]
    return dict(line.split("=", 1) for line in lines)


def compose():
    return yaml.safe_load(read("docker-compose.yml"))


# --- Versions ---


def test_every_file_uses_the_same_spark_and_delta_versions():
    env = env_example()
    spark, delta = env["SPARK_VERSION"], env["DELTA_VERSION"]
    minor = spark.rsplit(".", 1)[0]
    assert f"SPARK_VERSION := {spark}\n" in read("Makefile")
    assert f"DELTA_VERSION := {delta}\n" in read("Makefile")
    dockerfile = read("infra/spark/Dockerfile")
    assert f"ARG SPARK_VERSION={spark}\n" in dockerfile
    assert f"ARG DELTA_VERSION={delta}\n" in dockerfile
    assert f"pyspark=={spark}\n" in read("requirements.txt")
    # The Delta release must be the one built for this version of Spark.
    assert f'"io.delta:delta-spark_{minor}_2.13:{delta}"' in read("tests/conftest.py")


def test_the_spark_image_can_download_its_jars_without_maven_central():
    # Bug found in CI: Maven Central refused every download for several minutes,
    # so all 5 attempts failed and the stack did not start.
    dockerfile = read("infra/spark/Dockerfile")
    mirror = re.search(r"^ARG MAVEN_MIRROR=(https://\S+/)$", dockerfile, re.MULTILINE)
    assert mirror and "repo1.maven.org" not in mirror.group(1)
    assert '--repositories "${MAVEN_MIRROR}"' in dockerfile


@pytest.mark.parametrize(
    ("variable", "dockerfile"),
    [
        ("MINIO_TAG", "infra/minio/Dockerfile"),
        ("OLLAMA_VERSION", "infra/ollama/Dockerfile"),
        ("MLFLOW_VERSION", "infra/mlflow/Dockerfile"),
    ],
)
def test_dockerfiles_use_the_version_in_env_example(variable, dockerfile):
    assert f"ARG {variable}={env_example()[variable]}\n" in read(dockerfile)


def test_ollama_checks_a_different_checksum_on_each_processor():
    text = read("infra/ollama/Dockerfile")
    found = dict(re.findall(r"ARG OLLAMA_SHA256_(AMD64|ARM64)=([0-9a-f]{64})\n", text))
    assert set(found) == {"AMD64", "ARM64"}
    assert found["AMD64"] != found["ARM64"]
    assert "ollama-linux-${TARGETARCH}.tar.zst" in text
    # No other image may be limited to one kind of processor.
    for path in (ROOT / "infra").rglob("Dockerfile"):
        content = path.read_text(encoding="utf-8")
        assert "linux-amd64" not in content, path
        assert "--platform" not in content, path
    assert "platform:" not in read("docker-compose.yml")


def test_every_image_and_package_has_an_exact_version():
    for name, value in env_example().items():
        if name.endswith("_IMAGE"):
            assert re.search(r":v?\d+\.\d+(\.\d+)?", value), name
    for path in (ROOT / "requirements").glob("*.txt"):
        for line in path.read_text(encoding="utf-8").splitlines():
            if line and not line.startswith("#"):
                pattern = r"[A-Za-z0-9._-]+==[0-9][A-Za-z0-9.]*(; sys_platform [!=]= \"\w+\")?"
                assert re.fullmatch(pattern, line), line
    for path in (ROOT / "infra").rglob("Dockerfile"):
        assert ":latest" not in path.read_text(encoding="utf-8"), path


def test_every_package_installs_on_a_mac():
    """xgboost-cpu has no macOS version, so a Mac must get xgboost instead."""
    text = read("requirements/spark.txt")
    assert 'xgboost-cpu==3.2.0; sys_platform != "darwin"' in text
    assert 'xgboost==3.2.0; sys_platform == "darwin"' in text


def test_the_same_package_never_has_two_versions():
    versions = {}
    for path in (ROOT / "requirements").glob("*.txt"):
        for line in path.read_text(encoding="utf-8").splitlines():
            requirement = line.split(";")[0].strip()  # without "; sys_platform ..."
            if "==" in requirement:
                name, version = requirement.split("==")
                assert versions.setdefault(name.lower(), version) == version, name


def test_a_rejected_prompt_is_never_the_default():
    from models.llm.service import Settings

    default = env_example()["PROMPT_VERSION"]
    assert default == Settings().prompt_version
    assert "REJECTED" not in read(f"prompts/explain/{default}.yaml")
    for rejected in ("v2", "v3"):
        assert "REJECTED" in read(f"prompts/explain/{rejected}.yaml")


# --- Docker ---


def test_mlflow_uses_the_database_driver_that_is_installed():
    command = " ".join(compose()["services"]["mlflow"]["command"])
    assert "postgresql+psycopg2://" in command
    assert "psycopg2-binary==" in read("infra/mlflow/Dockerfile")


@pytest.mark.parametrize(
    ("service", "state", "health", "code", "expected"),
    [
        ("kafka", "running", "healthy", 0, "ready"),
        ("mlflow", "running", "", 0, "waiting"),  # it has just restarted after a crash
        ("mlflow", "running", "starting", 0, "waiting"),
        ("mlflow", "running", "unhealthy", 0, "waiting"),
        ("mlflow", "restarting", "", 1, "waiting"),
        ("mlflow", "exited", "", 1, "failed"),
        ("ss1", "running", "", 0, "ready"),  # the jobs have no health check
        ("kafka-init", "exited", "", 0, "ready"),
        ("kafka-init", "exited", "", 1, "failed"),
        ("kafka-init", "running", "", 0, "waiting"),
    ],
)
def test_a_service_is_only_ready_when_it_is_healthy(service, state, health, code, expected):
    container = {"Service": service, "State": state, "Health": health, "ExitCode": code}
    assert status(container) == expected


def test_every_compose_variable_is_documented():
    text = read("docker-compose.yml").replace("$$", "")
    required = set(re.findall(r"\$\{([A-Z0-9_]+)\}", text))
    assert required <= set(env_example())


def test_ports_are_only_open_on_this_computer():
    for name, service in compose()["services"].items():
        for port in service.get("ports", []):
            assert str(port).startswith("127.0.0.1:"), name


def test_every_long_running_service_is_checked():
    for name, service in compose()["services"].items():
        profiles = service.get("profiles", [])
        if service.get("restart") and "jobs" not in profiles:
            # MinIO and Ollama define theirs in their Dockerfile.
            assert "healthcheck" in service or name in ("minio", "ollama"), name


def test_spark_master_and_workers_use_options_they_understand():
    # They refuse "--option=value". A worker even uses it as the master's address.
    services = compose()["services"]
    for name in ("spark-master", "spark-worker-1", "spark-worker-2"):
        options = [str(item) for item in services[name]["command"] if str(item).startswith("--")]
        assert options
        assert not any("=" in option for option in options), name


def test_every_job_has_one_executor_and_all_jobs_fit_on_the_workers():
    used = 0
    for name in ("ss1", "ss3", "ss5"):
        command = " ".join(compose()["services"][name]["command"])
        most = int(re.search(r"spark\.cores\.max=(\d+)", command).group(1))
        executor = int(re.search(r"spark\.executor\.cores=(\d+)", command).group(1))
        # With fewer cores for each executor, Spark would start several of them.
        assert executor == most, name
        assert most <= int(env_example()["SPARK_WORKER_CORES"]), name
        used += most
    # SS2, SS4 and SS6 (Person B) must be able to start too.
    assert 2 * int(env_example()["SPARK_WORKER_CORES"]) - used >= 6


def test_only_the_simulators_receive_the_truth_password():
    for name, service in compose()["services"].items():
        settings = " ".join(service.get("environment", {}))
        if name not in ("generator", "payer-simulator", "minio-init"):
            assert "TRUTH" not in settings, name


def test_passwords_in_the_example_must_be_changed():
    for name, value in env_example().items():
        if name.endswith(("PASSWORD", "SECRET_KEY")):
            assert value.startswith("change-me"), name


# --- Access to the truth (FR02) ---


def allowed(document, action, bucket):
    return any(
        action in statement["Action"]
        and any(r.startswith(f"arn:aws:s3:::{bucket}") for r in statement["Resource"])
        for statement in document["Statement"]
    )


def test_the_streaming_account_cannot_reach_the_truth():
    env = dict.fromkeys(
        f"{role}_S3_{kind}_KEY"
        for role in ("LAKE", "TRUTH", "MLFLOW")
        for kind in ("ACCESS", "SECRET")
    )
    policies = {name: document for name, _, _, document in accounts(env)}
    lake, truth = policies["shield-lake"], policies["shield-truth"]
    for action in ("s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"):
        assert not allowed(lake, action, TRUTH_BUCKET)
        assert allowed(truth, action, TRUTH_BUCKET)
    for bucket in LAKE_BUCKETS:
        assert allowed(lake, "s3:PutObject", bucket)
        assert allowed(truth, "s3:GetObject", bucket)
        assert not allowed(truth, "s3:PutObject", bucket)
    for document in policies.values():
        assert "*" not in {a for s in document["Statement"] for a in s["Action"]}


def test_scoring_code_never_uses_the_truth_or_the_simulators():
    for folder in ("streaming", "models"):
        for path in (ROOT / folder).rglob("*.py"):
            text = path.read_text(encoding="utf-8")
            assert "from simulators" not in text, path
            assert "import simulators" not in text, path
            assert "claim_labels" not in text or path.name == "create_tables.py", path


# --- Contracts ---


def test_topics_are_created_from_the_contract():
    topics = topic_settings()
    day = 24 * 60 * 60 * 1000
    assert len(topics) == 9  # 6 topics and 3 dead-letter topics
    assert topics["claims.submitted"] == (
        6,
        {"cleanup.policy": "delete", "retention.ms": str(7 * day)},
    )
    assert topics["model.events"] == (1, {"cleanup.policy": "compact"})
    assert topics["claims.submitted.dlq"][1]["retention.ms"] == str(30 * day)


def test_new_topics_are_given_time_to_appear():
    answers = iter([0, 0, 6])
    waited = []
    assert wait_for_partitions(lambda: next(answers), sleep=waited.append) == 6
    assert len(waited) == 2
    # A wrong number is reported at once, and 0 only when the time is up.
    assert wait_for_partitions(lambda: 3, sleep=waited.append) == 3
    assert len(waited) == 2
    assert wait_for_partitions(lambda: 0, seconds=5, sleep=waited.append) == 0
    assert len(waited) == 12


def test_postgres_table_matches_the_contract():
    sql = read("infra/postgres/init.sql")
    body = sql.split("CREATE TABLE metrics_windowed (")[1].split("PRIMARY KEY")[0]
    found = dict(re.findall(r"^\s+(\w+)\s+(timestamptz|text|bigint|double precision)", body, re.M))
    types = {
        "TIMESTAMP": "timestamptz",
        "STRING": "text",
        "BIGINT": "bigint",
        "DOUBLE": "double precision",
    }
    columns = contracts.tables()["gold.metrics_windowed"]["columns"]
    assert found == {name: types[kind] for name, kind in columns.items()}


# --- Packaging ---


def test_contracts_can_be_read_from_the_zip_sent_to_spark(tmp_path):
    from scripts.package import build

    for package in ("contracts", "streaming"):
        (tmp_path / package).symlink_to(ROOT / package) if sys.platform != "win32" else None
    root = tmp_path if sys.platform != "win32" else ROOT
    target = build(root)
    with zipfile.ZipFile(target) as archive:
        names = set(archive.namelist())
    assert {
        "contracts/tables.yaml",
        "contracts/schemas/claim.schema.json",
        "streaming/ss3_scoring/config.yaml",
        "streaming/run.py",
    } <= names
    code = (
        "import contracts; from streaming.common.config import load_config; "
        "assert contracts.__file__.count('shield.zip'); "
        "assert contracts.load_schema('claim')['title']; "
        "assert len(contracts.tables()) > 10; "
        "assert load_config('streaming.ss1_ingest', {})['trigger_seconds'] == 5"
    )
    subprocess.run(
        [sys.executable, "-c", f"import sys; sys.path.insert(0, {str(target)!r}); {code}"],
        check=True,
        cwd=tmp_path,
    )
