"""Tests the whole pipeline on the running stack. Start it first with "make up".

    python3 scripts/e2e.py pipeline   everything works together
    python3 scripts/e2e.py failure    killed jobs lose and double nothing
    python3 scripts/e2e.py load       100 claims per second for 5 minutes
    python3 scripts/e2e.py real-llm   risky claims are explained by the real model
    python3 scripts/e2e.py payer      the payer simulator answers, and SS1 saves the answers

WARNING: "failure" deletes all the data in the stack. Run each test on a new
stack, because they expect empty tables. It only uses Python's standard library.
"""

from __future__ import annotations

import base64
import json
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ["docker", "compose"]
JOBS = ["ss1", "ss3", "ss5"]
QUERIES = {
    "ss1_claims_bronze",
    "ss1_claims_silver",
    "ss1_responses_bronze",
    "ss1_responses_silver",
    "ss3_scoring",
    "ss5_feedback",
}

Json = dict[str, Any]


class Checks:
    """Counts the checks and prints each result."""

    def __init__(self) -> None:
        self.passed = 0
        self.failed: list[str] = []

    def equal(self, name: str, found: Any, expected: Any) -> None:
        """Check that two values are equal."""
        self.true(name, found == expected, f"{found}" + (
            "" if found == expected else f", expected {expected}"
        ))  # fmt: skip

    def true(self, name: str, ok: bool, detail: Any = "") -> None:
        """Check that something is true."""
        print(f"{'PASS' if ok else 'FAIL'}  {name}: {detail}", flush=True)
        if ok:
            self.passed += 1
        else:
            self.failed.append(name)

    def finish(self) -> None:
        """Print the total. Stop with an error if a check failed."""
        print(f"\nRESULT  {self.passed} checks passed, {len(self.failed)} failed", flush=True)
        if self.failed:
            raise SystemExit("failed: " + "; ".join(self.failed))


def step(text: str) -> None:
    """Print the title of a step."""
    print(f"\n== {text}", flush=True)


def run(*command: str, check: bool = True) -> str:
    """Run a command and return all its output."""
    result = subprocess.run(
        command, cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT
    )
    if check and result.returncode != 0:
        raise SystemExit(f"command failed: {' '.join(command)}\n{result.stdout[-4000:]}")
    return result.stdout


def in_container(service: str, script: str, *args: str, env: tuple[str, ...] = ()) -> str:
    """Run one of the scripts in a new container of a service."""
    python = "/opt/venv/bin/python" if service == "ss3" else "python"
    variables = [item for name in env for item in ("-e", f"{name}={settings()[name]}")]
    return run(
        *COMPOSE, "--profile", "*", "run", "--rm", "--no-deps", "-T", *variables,
        "-v", f"{ROOT / 'scripts'}:/scripts:ro", "--entrypoint", python,
        service, f"/scripts/{script}", *args,
    )  # fmt: skip


def tagged(output: str, tag: str) -> Json:
    """Return the JSON printed after ``tag``."""
    for line in output.splitlines():
        if line.startswith(tag + " "):
            return json.loads(line[len(tag) + 1 :])
    raise SystemExit(f"{tag} is missing from the output:\n{output[-4000:]}")


def settings() -> dict[str, str]:
    """Read the .env file."""
    lines = (ROOT / ".env").read_text(encoding="utf-8").splitlines()
    return dict(
        line.split("=", 1) for line in lines if "=" in line and not line.startswith("#")
    )


def report(*args: str) -> Json:
    """Return what is in the tables and the topics."""
    return tagged(in_container("drift-monitor", "stack_report.py", *args), "REPORT")


def generate(run_id: str, *args: str) -> Json:
    """Send claims and return how many messages were sent."""
    output = run(*COMPOSE, "run", "--rm", "-T", "generator", "--run-id", run_id, *args)
    pattern = (
        r"finished: (\d+) claims in ([\d.]+) s .*?(\d+) resent, (\d+) malformed, "
        r"(\d+) confirmed"
    )
    match = re.search(pattern, output)
    if not match:
        raise SystemExit(f"the generator gave no result:\n{output[-4000:]}")
    claims, seconds, resent, malformed, confirmed = match.groups()
    counts = {
        "claims": int(claims),
        "seconds": float(seconds),
        "resent": int(resent),
        "malformed": int(malformed),
        "confirmed": int(confirmed),
    }
    print(f"sent: {counts}", flush=True)
    return counts


def start_jobs() -> None:
    """Start the three streaming jobs."""
    run(*COMPOSE, "--profile", "jobs", "up", "-d", *JOBS)


def show_job_logs() -> None:
    """Print the end of each job's log, to explain a failure."""
    for job in JOBS:
        print(f"\n--- last log lines of {job}", flush=True)
        log = run(*COMPOSE, "--profile", "jobs", "logs", "--no-color", "--tail", "400", job)
        useful = [
            line for line in log.splitlines()
            if re.search(r"ERROR|WARNING|Exception|Error|Caused by|query ", line)
        ]  # fmt: skip
        print("\n".join(useful[-25:]) or log[-1500:], flush=True)


def wait_until(
    what: str, ready: Callable[[], bool], minutes: float, interval: float = 10
) -> float:
    """Wait for something and return how many seconds it took."""
    started = time.monotonic()
    while not ready():
        if time.monotonic() - started > minutes * 60:
            show_job_logs()
            raise SystemExit(f"timeout after {minutes} minutes: {what}")
        time.sleep(interval)
    seconds = time.monotonic() - started
    print(f"{what}: ready after {seconds:.0f} s", flush=True)
    return seconds


def rows_reached(expected: dict[str, int]) -> Callable[[], bool]:
    """Return a function that tells when the tables have enough rows."""

    def ready() -> bool:
        tables = report("--counts")["tables"]
        found = {name: tables[name]["rows"] for name in expected}
        print(f"   rows: {found}", flush=True)
        return all(found[name] >= count for name, count in expected.items())

    return ready


def wait_for_claims(total: Json, minutes: float = 10) -> float:
    """Wait until every claim is saved and scored, and everything is published.

    Having the predictions in Delta is not the end. SS3 publishes them afterwards,
    and SS1 saves the lines after the claims. A check between these steps would
    find missing rows or messages, although none is lost.
    """

    def finished() -> bool:
        found = report("--progress")
        now, lines = found["progress"], found["tables"]["silver.service_lines"]["rows"]
        print(f"   published: {now}, service lines: {lines}", flush=True)
        return (
            now["published_claims"] >= total["claims"]
            and now["dead_letters"] >= total["malformed"]
            and lines >= now["expected_lines"]
        )

    seconds = wait_until(
        "every claim is scored",
        rows_reached(
            {
                "bronze.claims_raw": total["confirmed"],
                "silver.claims": total["claims"],
                "silver.predictions": total["claims"],
            }
        ),
        minutes,
    )
    return seconds + wait_until("everything is published", finished, minutes, interval=2)


def add(*counts: Json) -> Json:
    """Add the results of several generator runs."""
    return {name: sum(count[name] for count in counts) for name in counts[0]}


def http(url: str, body: Json | None = None, grafana: bool = False) -> Any:
    """Call a JSON API."""
    request = urllib.request.Request(
        url,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json"},
    )
    if grafana:
        env = settings()
        login = f"{env['GRAFANA_ADMIN_USER']}:{env['GRAFANA_ADMIN_PASSWORD']}".encode()
        request.add_header("Authorization", "Basic " + base64.b64encode(login).decode())
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


def prometheus(expression: str) -> list[Json]:
    """Run a Prometheus query."""
    query = urllib.parse.urlencode({"query": expression})
    return http(f"http://127.0.0.1:9090/api/v1/query?{query}")["data"]["result"]


# --- Checks used by several tests ---


def check_claims(checks: Checks, found: Json, total: Json) -> None:
    """Check that every claim is in every place exactly once."""
    tables = found["tables"]
    sent = total["claims"] + total["resent"] + total["malformed"]
    checks.equal("Kafka confirmed every message", total["confirmed"], sent)
    checks.equal("messages in claims.submitted", found["claims_submitted_messages"], sent)
    checks.equal(
        "bronze keeps every message once",
        tables["bronze.claims_raw"],
        {"rows": sent, "keys": sent},
    )
    for name in ("silver.claims", "silver.predictions"):
        checks.equal(
            f"{name} has every claim once",
            tables[name],
            {"rows": total["claims"], "keys": total["claims"]},
        )
    expected_lines = found["progress"]["expected_lines"]
    checks.equal(
        "silver.service_lines has every line of every claim once",
        tables["silver.service_lines"],
        {"rows": expected_lines, "keys": expected_lines},
    )

    letters = found["dead_letters"]["claims.submitted"]
    checks.equal("dead letters for bad claims", letters["different"], total["malformed"])
    checks.equal("dead letters that break the contract", letters["invalid_count"], 0)
    print(f"   reasons: {letters['reasons']}", flush=True)

    kafka = found["kafka_predictions"]
    checks.equal("different predictions in Kafka", kafka["different_ids"], total["claims"])
    checks.equal(
        f"predictions that break the contract {kafka['invalid']}", kafka["invalid_count"], 0
    )
    checks.equal(
        f"predictions different in Kafka and Delta {kafka['different_from_delta']}",
        kafka["different_from_delta_count"],
        0,
    )


def check_health(checks: Checks) -> None:
    """Check that every service is still healthy, so none crashed during the test."""
    result = subprocess.run(
        [sys.executable, "scripts/wait_for_stack.py", "1"],
        cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )  # fmt: skip
    last = result.stdout.strip().splitlines()[-1]
    checks.true("every service is still healthy", result.returncode == 0, last)


def show_response_times(found: Json, run_id: str) -> None:
    """Compare the response times with the targets of cahier 5.7.

    They are shown but cannot fail the test: the targets are for the computer of
    cahier 12.1, and this test uses the fake LLM.
    """
    for group, target in (("without_llm", 3), ("with_llm", 15)):
        times = found["response_times"].get(run_id, {}).get(group)
        if times:
            verdict = "met" if times["p95"] < target else "MISSED"
            print(f"INFO  {run_id}, {group}: {times}. Target p95 under {target} s: {verdict}")
    print(f"INFO  {run_id}, median seconds in each stage: {found['stage_times'].get(run_id)}")


def check_feedback(checks: Checks, found: Json, expected: Json) -> None:
    """Check that the latest decision of each prediction was kept."""
    checks.equal(
        "silver.feedback has every decision once",
        found["tables"]["silver.feedback"],
        {"rows": expected["feedback"], "keys": expected["feedback"]},
    )
    checks.true(
        "gold.labeled_predictions has every latest decision",
        found["decisions"] == expected["decisions"],
        f"{len(found['decisions'])} predictions",
    )
    checks.equal(
        "dead letters for bad feedback",
        found["dead_letters"]["review.feedback"]["different"],
        expected["malformed"],
    )


def wait_for_feedback(expected: Json) -> None:
    """Wait until SS5 processed all the feedback."""

    def ready() -> bool:
        found = report()
        return (
            found["decisions"] == expected["decisions"]
            and found["dead_letters"]["review.feedback"]["different"] >= expected["malformed"]
        )

    wait_until("the feedback is processed", ready, 6)


# --- Tests ---


def check_models(checks: Checks, total: Json) -> Json:
    """Check promotion, shadow, canary and rollback, without restarting SS3."""

    def container() -> str:
        name = run(*COMPOSE, "--profile", "jobs", "ps", "-q", "ss3").strip()
        return run("docker", "inspect", "-f", "{{.Id}} {{.State.StartedAt}}", name).strip()

    def model(*args: str) -> str:
        return in_container("ss3", "fake_model.py", *args)

    def register(score: str, alias: str) -> str:
        match = re.search(r"^VERSION (\d+)$", model("register", score, alias), re.MULTILINE)
        if not match:
            raise SystemExit("the test model was not registered")
        return match.group(1)

    def send(run_id: str, claims: int) -> Json:
        nonlocal total
        total = add(total, generate(run_id, "--count", str(claims), "--virtual-time"))
        wait_for_claims(total)
        return report()["runs"][run_id]

    started = container()
    first = register("0.1", "champion")
    found = send("m1", 60)
    checks.equal("a new champion is used", found["risk_models"], {f"shield-risk:{first}": 60})

    second = register("0.9", "challenger")
    found = send("m2", 60)
    checks.equal("a shadow challenger is never used", found["served_by"], {"champion": 60})
    checks.equal(
        "the shadow model scored every claim",
        found["shadow_challengers"],
        {f"shield-risk:{second}": 60},
    )

    model("stage", second, "canary")
    found = send("m3", 600)
    share = found["served_by"].get("challenger", 0) / 600
    checks.true("the canary gets about 20% of claims", 0.15 < share < 0.25, f"{share:.1%}")

    model("alias", "champion", second)
    found = send("m4", 60)
    checks.equal("promotion", found["risk_models"], {f"shield-risk:{second}": 60})

    model("alias", "champion", first)
    model("stage", second, "shadow")
    found = send("m5", 60)
    checks.equal("rollback", found["risk_models"], {f"shield-risk:{first}": 60})
    checks.equal("SS3 was never restarted", container(), started)
    return total


def check_monitoring(checks: Checks) -> None:
    """Check Prometheus, the alerts and every query of the dashboards."""

    def names() -> set[str]:
        return {row["metric"]["query"] for row in prometheus("shield_stream_batch_id")}

    # Queries without new data send nothing, so payer.responses gets one message.
    wait_until("all 6 queries send metrics", lambda: names() >= QUERIES, 3)
    checks.true("every query sends metrics", names() >= QUERIES, sorted(names()))

    groups = http("http://127.0.0.1:9090/api/v1/rules")["data"]["groups"]
    rules = [rule for group in groups for rule in group["rules"]]
    checks.true(
        "all alert rules work",
        len(rules) == 6 and all(rule["health"] == "ok" for rule in rules),
        sorted((rule["name"], rule["health"]) for rule in rules),
    )

    base = "http://127.0.0.1:3000"
    found = http(f"{base}/api/search?tag=denial-shield", grafana=True)
    checks.equal(
        "Grafana shows the 3 dashboards",
        sorted(item["title"] for item in found),
        ["LLM service and cost", "Model quality and drift", "Streaming health"],
    )
    for source in ("prometheus", "postgres"):
        health = http(f"{base}/api/datasources/uid/{source}/health", grafana=True)
        checks.equal(f"Grafana can use {source}", health["status"], "OK")

    errors, queries = [], 0
    for item in found:
        content = http(f"{base}/api/dashboards/uid/{item['uid']}", grafana=True)["dashboard"]
        for panel in content["panels"]:
            for target in panel.get("targets", []):
                text = json.dumps(target)
                for name, value in {"$job": "ss1", "$version": "bootstrap-0"}.items():
                    text = text.replace(name, value)
                query = {**json.loads(text), "intervalMs": 5000, "maxDataPoints": 100}
                body = {"queries": [query], "from": "now-30m", "to": "now"}
                queries += 1
                try:
                    result = http(f"{base}/api/ds/query", body, grafana=True)["results"]
                    problem = next(iter(result.values())).get("error")
                except urllib.error.HTTPError as error:
                    problem = error.read().decode()[:300]
                if problem:
                    errors.append(f"{panel['title']}: {problem}")
    checks.true(
        "every dashboard query works",
        queries > 20 and not errors,
        f"{queries} queries, errors: {errors}",
    )


def test_pipeline(checks: Checks) -> None:
    """Check that everything works together."""
    step("Send claims, some of them unreadable, then start the jobs")
    total = generate("e2e", "--count", "600", "--malformed-rate", "0.05", "--virtual-time")
    checks.true(
        "the test includes resent and unreadable messages",
        total["resent"] > 0 and total["malformed"] > 0,
        total,
    )
    start_jobs()
    wait_for_claims(total, minutes=12)

    step("Check every message, row and prediction")
    found = report()
    check_claims(checks, found, total)
    first = found["runs"]["e2e"]
    checks.equal(
        "bootstrap-0 scores until there is a model", first["risk_models"], {"bootstrap-0": 600}
    )
    checks.true(
        "the LLM explained risky claims",
        first["explained_by"].get("llm", 0) > 0,
        {**first["explained_by"], "abstentions": first["abstain_reasons"]},
    )
    checks.equal("risky claims not sent to the LLM", first["risky_without_llm_call"], 0)
    checks.equal("safe claims sent to the LLM", first["safe_with_llm_call"], 0)

    step("Check the truth and who can read it")
    lake = ("LAKE_S3_ACCESS_KEY", "LAKE_S3_SECRET_KEY")
    truth = tagged(in_container("generator", "truth_check.py", env=lake), "TRUTH")
    checks.equal("the truth has every claim once", (truth["rows"], truth["keys"]), (600, 600))
    checks.equal(
        "the streaming account can read silver", truth["streaming_account_on_silver"], "allowed"
    )
    checks.equal(
        "the streaming account cannot read the truth",
        truth["streaming_account_on_truth"],
        "AccessDenied",
    )

    step("Send feedback in random order")
    expected = tagged(
        in_container("drift-monitor", "send_test_feedback.py", "30", "50"), "EXPECTED"
    )
    wait_for_feedback(expected)
    check_feedback(checks, report(), expected)

    step("Change the models while SS3 is running")
    total = check_models(checks, total)
    check_claims(checks, report(), total)

    step("Send one payer response, then check the monitoring")
    send_response()
    check_monitoring(checks)

    step("Run the drift monitor once")
    output = run(
        *COMPOSE, "--profile", "jobs", "run", "--rm", "--no-deps", "-T",
        "drift-monitor", "python", "-m", "monitoring.drift", "--once",
    )  # fmt: skip
    checks.true("the drift monitor works", "checked the day ending" in output, output[-300:])


def send_response() -> None:
    """Send the cahier's payer response, so both response queries have data."""
    message = {
        "schema_version": "1.0",
        "response_id": "R-e2e",
        "claim_id": "C-e2e-0000001",
        "event_time": "2026-03-09T08:00:00Z",
        "claim_status": "PAID",
        "lines": [{"line_id": "L1", "status": "PAID", "paid": 120.0}],
    }
    subprocess.run(
        [
            *COMPOSE, "exec", "-T", "kafka",
            "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server", "kafka:9092", "--topic", "payer.responses",
        ],  # fmt: skip
        cwd=ROOT, input=json.dumps(message) + "\n", text=True, check=True,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )  # fmt: skip


def kill_and_restart(job: str) -> None:
    """Stop a job at once, as in a crash, then start it again."""
    run(*COMPOSE, "--profile", "jobs", "kill", "--signal", "SIGKILL", job)
    print(f"   killed {job}", flush=True)
    time.sleep(5)
    run(*COMPOSE, "--profile", "jobs", "up", "-d", "--no-deps", job)
    print(f"   restarted {job}", flush=True)


def one_run(kill: bool) -> tuple[Json, Json, Json, float]:
    """Run everything on an empty stack. With ``kill``, crash each job while it works."""
    run(*COMPOSE, "--profile", "*", "down", "--volumes", "--remove-orphans")
    run(*COMPOSE, "up", "-d")
    print(run(sys.executable, "scripts/wait_for_stack.py"), flush=True)
    start_jobs()
    # Wait for the first rows, so the jobs are working when they are killed.
    warmup = generate("warmup", "--count", "40", "--virtual-time")
    wait_for_claims(warmup, minutes=12)

    result: Json = {}

    def send() -> None:
        result.update(
            generate("same", "--count", "2400", "--malformed-rate", "0.02", "--virtual-time")
        )

    sender = threading.Thread(target=send)
    sender.start()
    if kill:
        for job in ("ss1", "ss3", "ss1", "ss3"):
            time.sleep(20)
            checks_alive = sender.is_alive()
            print(f"   claims are still being sent: {checks_alive}", flush=True)
            kill_and_restart(job)
    recovery_started = time.monotonic()
    sender.join()
    if not result:
        raise SystemExit("the generator failed")
    total = add(warmup, result)
    wait_for_claims(total, minutes=15)
    recovery = time.monotonic() - recovery_started

    feedback: Json = {}

    def send_feedback() -> None:
        output = in_container("drift-monitor", "send_test_feedback.py", "120", "10")
        feedback.update(tagged(output, "EXPECTED"))

    sender = threading.Thread(target=send_feedback)
    sender.start()
    if kill:
        time.sleep(20)
        kill_and_restart("ss5")
    sender.join()
    if not feedback:
        raise SystemExit("sending the feedback failed")
    wait_for_feedback(feedback)
    return report(), total, feedback, recovery


def test_failure(checks: Checks) -> None:
    """Compare a run with crashes to a run without any, on the same messages."""
    step("Run without interruption")
    normal, normal_total, normal_feedback, _ = one_run(kill=False)
    check_claims(checks, normal, normal_total)

    step("Run again, and kill SS1 twice, SS3 twice and SS5 once")
    crashed, crashed_total, feedback, recovery = one_run(kill=True)
    check_claims(checks, crashed, crashed_total)
    check_feedback(checks, crashed, feedback)

    step("Compare both runs")
    for name in ("claims", "resent", "malformed"):
        checks.equal(f"both runs sent the same {name}", crashed_total[name], normal_total[name])
    checks.equal("both runs sent the same feedback", feedback, normal_feedback)
    for name, counts in normal["tables"].items():
        checks.equal(f"{name} is the same in both runs", crashed["tables"][name], counts)
    checks.equal("the decisions are the same", crashed["decisions"], normal["decisions"])
    repeated = crashed["kafka_predictions"]
    print(
        f"INFO  predictions sent to Kafka again after a crash (allowed): "
        f"{repeated['messages'] - repeated['different_ids']}"
    )
    print(
        f"INFO  from the last SS1 or SS3 restart until every claim was scored: {recovery:.0f} s, "
        "including the time to send the remaining claims"
    )


def test_load(checks: Checks) -> None:
    """Send 100 claims per second for 5 minutes and measure the recovery."""
    start_jobs()
    total = generate("warmup", "--count", "40", "--virtual-time")
    wait_for_claims(total, minutes=12)

    # Java gets faster as it runs. The first minutes are shown too, not hidden.
    step("Just after the start: send 20 claims per second for 2 minutes")
    total = add(total, generate("startup", "--duration", "120"))
    wait_for_claims(total)

    step("Normal load: send 20 claims per second for 3 minutes")
    total = add(total, generate("steady", "--duration", "180"))
    steady = wait_for_claims(total)
    checks.true("normal load leaves no growing delay", steady <= 60, f"{steady:.0f} s")
    found = report()
    show_response_times(found, "startup")
    show_response_times(found, "steady")

    step("Burst: send 100 claims per second for 5 minutes")
    stop, highest = threading.Event(), [0.0]

    def watch() -> None:
        while not stop.wait(10):
            lag = sum(
                float(row["value"][1])
                for row in prometheus('shield_stream_kafka_lag{query="ss1_claims_silver"}')
            )
            highest[0] = max(highest[0], lag)
            print(f"   Kafka messages waiting for silver: {lag:.0f}", flush=True)

    watcher = threading.Thread(target=watch, daemon=True)
    watcher.start()
    burst = generate("burst", "--burst", "--duration", "300")
    # The Pushgateway keeps the last value of idle queries, so old values are left out.
    slowest = prometheus(
        "max_over_time(shield_stream_batch_duration_seconds[4m]) "
        "and on (job, query) (time() - push_time_seconds < 60)"
    )
    sent_rate = burst["claims"] / burst["seconds"]
    checks.true("the generator reached the rate", sent_rate >= 95, f"{sent_rate:.1f} per second")

    step("Wait until every claim is scored")
    total = add(total, burst)
    recovery = wait_for_claims(total, minutes=30)
    stop.set()
    watcher.join()
    checks.true("the delay is gone within 5 minutes", recovery <= 300, f"{recovery:.0f} s")
    found = report()
    check_claims(checks, found, total)
    show_response_times(found, "burst")
    print(f"INFO  most Kafka messages waiting for silver: {highest[0]:.0f}")
    for row in slowest:
        query, seconds = row["metric"]["query"], float(row["value"][1])
        print(f"INFO  slowest batch of {query} during the burst: {seconds:.1f} s")

    # A lag of 0 could also mean that the metric does not work. SS1 reads at most
    # 2,000 messages per batch, so with 6,000 waiting, the lag must be seen.
    step("Check the lag metric: stop SS1, send 6,000 claims, then start it again")
    run(*COMPOSE, "--profile", "jobs", "stop", "ss1")
    total = add(total, generate("backlog", "--rate", "1000", "--count", "6000"))
    run(*COMPOSE, "--profile", "jobs", "up", "-d", "--no-deps", "ss1")
    wait_for_claims(total)
    lag = prometheus('max_over_time(shield_stream_kafka_lag{query="ss1_claims_silver"}[10m])')
    largest = max((float(row["value"][1]) for row in lag), default=0.0)
    checks.true("the lag metric shows waiting messages", largest >= 2000, f"{largest:.0f}")
    check_claims(checks, report(), total)


def test_real_llm(checks: Checks) -> None:
    """Check the default setup: Ollama, its model, the LLM service and SS3 together.

    It needs LLM_BACKEND=ollama. Without a GPU, also raise the time limits in .env.
    Claims are sent slowly and all have an error, so several of them are risky.
    """
    env = settings()
    checks.equal("the stack uses the real model", env["LLM_BACKEND"], "ollama")
    health = http("http://127.0.0.1:8000/health")
    checks.equal("the model is ready", health["status"], "ok")
    print(f"INFO  {health}", flush=True)

    start_jobs()
    total = generate(
        "real", "--count", "60", "--rate", "1", "--error-rate", "1", "--virtual-time"
    )
    wait_for_claims(total, minutes=40)
    found = report()
    check_claims(checks, found, total)

    result = found["runs"]["real"]
    explained = result["explained_by"].get("llm", 0)
    checks.true(
        "the real model explained risky claims",
        explained > 0,
        {"explained": explained, "abstentions": result["abstain_reasons"]},
    )
    checks.equal("risky claims not sent to the LLM", result["risky_without_llm_call"], 0)
    checks.equal("safe claims sent to the LLM", result["safe_with_llm_call"], 0)
    expected = f"ollama/{env['LLM_MODEL']}@"
    checks.true(
        "every answer names the real model and its digest",
        bool(result["llm_versions"])
        and all(version.startswith(expected) for version in result["llm_versions"]),
        result["llm_versions"],
    )
    checks.equal(
        "every answer names the chosen prompt",
        set(result["prompts"]),
        {f"explain-{env['PROMPT_VERSION']}"},
    )
    unavailable = {"llm_unavailable", "claim_refused"} & set(result["abstain_reasons"])
    checks.equal("the LLM service was always available", unavailable, set())
    times = found["response_times"]["real"]
    print(f"INFO  response times on this computer, without a GPU: {times}")


def test_payer(checks: Checks) -> None:
    """Check the loop with the payer simulator (Person B).

    Every claim must get one answer that follows the contract, SS1 must save it
    with all its lines, and the truth must have an outcome for it.
    """
    services = run(*COMPOSE, "--profile", "*", "config", "--services").split()
    if "payer-simulator" not in services:
        print("INFO  skipped: this branch has no payer simulator (Person B)", flush=True)
        return
    seconds_per_day = float(settings()["SIM_SECONDS_PER_DAY"])
    run(*COMPOSE, "--profile", "jobs", "up", "-d", *JOBS, "payer-simulator")
    total = generate("payer", "--duration", "60")
    wait_for_claims(total, minutes=12)

    lake = ("LAKE_S3_ACCESS_KEY", "LAKE_S3_SECRET_KEY")

    def check() -> Json:
        return tagged(in_container("generator", "payer_check.py", env=lake), "PAYER")

    def answered() -> bool:
        found = check()
        print(f"   answered claims: {found['answered_claims']} of {total['claims']}", flush=True)
        return found["answered_claims"] >= total["claims"]

    # Answers come 3 to 14 simulated days after their claim.
    wait_until("every claim has its answer in silver", answered, (14 * seconds_per_day + 600) / 60)
    found = check()
    claims = total["claims"]
    kafka = found["kafka"]
    checks.equal("the payer answered every claim once", (kafka["claims"], kafka["responses"]),
                 (claims, claims))  # fmt: skip
    checks.equal("answers that break the contract", kafka["invalid"], 0)
    checks.equal("dead letters for answers", found["dead_letters"], 0)
    checks.equal("SS1 saved one answer for each claim", found["answered_claims"], claims)
    checks.equal("claims with several answers", found["claims_answered_more_than_once"], 0)
    checks.equal("answers for unknown claims", found["answers_for_unknown_claims"], 0)
    lines = found["lines_of_answered_claims"]
    checks.equal(
        "silver.responses has every line of every answer once",
        (found["response_line_rows"], found["response_line_keys"]),
        (lines, lines),
    )
    checks.equal("the truth has the outcome of every claim", found["truth_payer_claims"], claims)
    checks.true(
        "answers agree with the injected errors (noise: 2% random denials)",
        found["agreement"] is not None and found["agreement"] >= 0.95,
        f"{found['agreement']} of {found['judged']} claims, statuses {found['claim_status']}",
    )
    check_learning(checks)


def check_learning(checks: Checks) -> None:
    """Check Person B's learning loop on the answered claims of the payer test.

    SS2 fills the features, SS4 (with SS5) the outcomes, SS6 the metrics in Delta
    and Postgres. Then the first model is trained, passes the gates and becomes the
    champion, and SS3 scores new claims with it.
    """
    services = run(*COMPOSE, "--profile", "*", "config", "--services").split()
    if "trainer" not in services:
        print("INFO  skipped: this branch has no learning loop (Person B)", flush=True)
        return
    step("Start SS2, SS6, the review screen and the simulated reviewer")
    run(*COMPOSE, "--profile", "jobs", "up", "-d", "ss2", "ss6", "review-ui", "reviewer")

    def learning() -> Json:
        return tagged(in_container("drift-monitor", "learning_check.py"), "LEARNING")

    def filled() -> bool:
        found = learning()
        print(f"   features {found['features_rows']}, outcomes {found['labeled_with_outcome']}"
              f", metrics {found['metrics_rows']}", flush=True)  # fmt: skip
        return min(found["features_rows"], found["labeled_with_outcome"], found["metrics_rows"]) > 0

    wait_until("SS2, SS4 and SS6 filled their tables", filled, 10)
    found = learning()
    checks.equal("SS2 wrote every scoring feature", len(found["feature_names"]) >= 5, True)
    checks.true("SS2 keeps one row per feature and entity", found["features_keys_unique"])
    checks.true(
        "SS4 labeled the answered predictions",
        found["labeled_with_outcome"] >= 0.9 * found["labeled_rows"],
        f"{found['labeled_with_outcome']} of {found['labeled_rows']}",
    )
    checks.true("SS4 keeps one row per prediction", found["labeled_keys_unique"])
    checks.true("SS6 wrote windows for every payer and ALL", "ALL" in found["metrics_payers"],
                found["metrics_payers"])  # fmt: skip
    user = settings()["POSTGRES_USER"]
    copied = run(*COMPOSE, "exec", "-T", "postgres", "psql", "-U", user, "-d", "shield", "-tAc",
                 "SELECT count(*) FROM metrics_windowed").strip()  # fmt: skip
    checks.true("SS6 copied the metrics to Postgres", copied.isdigit() and int(copied) > 0, copied)

    step("Train the first model: datasets, evaluation, gates, promotion")
    run(*COMPOSE, "--profile", "jobs", "up", "-d", "prefect")
    commit = run("git", "rev-parse", "HEAD").strip()
    output = run(*COMPOSE, "--profile", "jobs", "run", "--rm", "-T", "-e", f"GIT_COMMIT={commit}",
                 "trainer", "python", "-m", "models.risk_b1", "release", "--reason",
                 "first release (e2e)", check=False)  # fmt: skip
    print(output[-3000:], flush=True)
    outcome = json.loads(output.strip().splitlines()[-1]) if output.strip() else {}
    checks.equal("the first model passed the gates and became the champion",
                 outcome.get("decision"), "promoted")  # fmt: skip
    if outcome.get("decision") != "promoted":
        return
    label = f"shield-risk:{outcome['model_version']}"
    generate("after-release", "--duration", "20")

    def scored_by_champion() -> bool:
        return label in learning()["model_versions"]

    wait_until("SS3 scores new claims with the new champion", scored_by_champion, 5)
    found = learning()
    checks.true("SS3 uses the trained champion", label in found["model_versions"],
                found["served_by"])  # fmt: skip


TESTS = {
    "pipeline": test_pipeline,
    "failure": test_failure,
    "load": test_load,
    "real-llm": test_real_llm,
    "payer": test_payer,
}


def main() -> None:
    """Run the chosen test."""
    if len(sys.argv) != 2 or sys.argv[1] not in TESTS:
        raise SystemExit(f"usage: python3 scripts/e2e.py {{{','.join(TESTS)}}}")
    checks = Checks()
    TESTS[sys.argv[1]](checks)
    step("Check the services again")
    check_health(checks)
    checks.finish()


if __name__ == "__main__":
    main()
