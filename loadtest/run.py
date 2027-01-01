"""Replay the same trips at different speeds and see which service falls behind."""

import argparse
import csv
import json
import os
import re
import socket
import subprocess
import sys
import time
from datetime import date, datetime
from pathlib import Path

from confluent_kafka import ConsumerGroupState
from confluent_kafka.admin import AdminClient

from measure import PARTITIONS, connect, summarize, take_sample

COMPOSE = "podman-compose -p nyc-loadtest -f compose.yaml -f loadtest/compose.yaml"
SERVICES = ["orders", "payments", "dispatch"]
COURIERS = {"A": 20000, "B": 8000}
SAMPLE_SECONDS = 5
MAX_WAIT_SECONDS = 120
STOP_SECONDS = 30
REFUND_SECONDS = 10

# Aiven settings from env.sh would send the test there
ENV = {
    key: value
    for key, value in os.environ.items()
    if not key.startswith(("KAFKA_", "PG_")) and not key.endswith("DATABASE_URL")
} | {"POSTGRESQL_PORT": "5433", "PYTHONUNBUFFERED": "1"}


def sh(command):
    result = subprocess.run(command.split(), env=ENV, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"{command}\n{result.stdout}{result.stderr}")
    return result.stdout


def in_use(port):
    with socket.socket() as sock:
        return sock.connect_ex(("127.0.0.1", port)) == 0


def wait_for(name, check):
    error = None
    for _ in range(120):
        try:
            if check():
                return
        except Exception as e:
            error = e
        time.sleep(1)
    raise RuntimeError(f"{name} is not ready: {error}")


def start(processes, folder, name, service, command):
    with open(folder / f"{name}.log", "a") as log:
        processes[name] = subprocess.Popen(
            [f"services/{service}/.venv/bin/python", *command.split()],
            env=ENV,
            stdout=log,
            stderr=subprocess.STDOUT,
        )


def start_consumers(processes, folder, service, count):
    script = "consumer.py" if service == "orders" else "main.py"
    for i in range(count):
        name = f"{service}-consumer-{i + 1}"
        start(processes, folder, name, service, f"services/{service}/{script}")


def kill(processes, prefix=""):
    for name in [name for name in processes if name.startswith(prefix)]:
        process = processes.pop(name)
        process.kill()
        process.wait()


def check_alive(processes):
    for name, process in processes.items():
        if process.poll():
            raise RuntimeError(f"{name} crashed, see its log")


def start_infrastructure():
    sh(f"{COMPOSE} up -d")
    for service in SERVICES:
        wait_for(f"{service} database", lambda: connect(service))
        with connect(service) as conn:
            conn.execute(Path(f"services/{service}/schema.sql").read_text())
    with connect("dispatch") as conn:
        for fleet, count in COURIERS.items():
            conn.execute(
                "INSERT INTO couriers (fleet) SELECT %s FROM generate_series(1, %s)",
                (fleet, count),
            )

    rpk = "podman exec loadtest-redpanda rpk topic"
    topics = Path("deploy/topics.txt").read_text()
    wait_for("Kafka", lambda: sh(f"{rpk} list"))
    sh(f"{rpk} create -p {PARTITIONS} {topics}")
    wait_for(
        "Debezium", lambda: sh("deploy/debezium/register.sh").count("RUNNING") == 3
    )


def start_services(processes, folder, copies, kafka):
    api = "-m uvicorn --no-access-log --app-dir services"
    start(processes, folder, "orders-api", "orders", f"{api}/orders main:app")
    start(
        processes,
        folder,
        "dispatch-api",
        "dispatch",
        f"{api}/dispatch api:app --port 8001",
    )
    start(processes, folder, "timeouts", "orders", "services/orders/timeouts.py")
    for service in SERVICES:
        start_consumers(processes, folder, service, copies[service])

    def consumers_ready():
        groups = kafka.describe_consumer_groups([f"{s}-service" for s in SERVICES])
        groups = [groups[f"{s}-service"].result() for s in SERVICES]
        return all(g.state == ConsumerGroupState.STABLE for g in groups) and [
            len(g.members) for g in groups
        ] == list(copies.values())

    wait_for("APIs", lambda: in_use(8000) and in_use(8001))
    wait_for("Consumers", consumers_ready)


def replay(args, speed, trips, processes, folder, copies, kafka):
    start(
        processes,
        folder,
        "replayer",
        "replayer",
        f"services/replayer/replay.py --file {trips} --date {args.date}"
        f" --start-hour {args.start_hour} --minutes {args.minutes} --speed {speed}",
    )
    log = folder / "replayer.log"
    wait_for("Replayer", lambda: "orders," in log.read_text())

    databases = {service: connect(service) for service in SERVICES}
    samples, sending = [], True
    stop_at, stopped = args.minutes * 60 / speed / 2, False
    started = sent_at = time.monotonic()
    while sending or (
        samples[-1]["orders_waiting"] and time.monotonic() - sent_at < MAX_WAIT_SECONDS
    ):
        time.sleep(SAMPLE_SECONDS)
        check_alive(processes)
        seconds = time.monotonic() - started
        if args.stop and stopped != (stop_at <= seconds < stop_at + STOP_SECONDS):
            stopped = not stopped
            print(f"  {'stopping' if stopped else 'starting'} {args.stop}")
            if stopped:
                kill(processes, f"{args.stop}-consumer")
            else:
                start_consumers(processes, folder, args.stop, copies[args.stop])

        if sending:
            progress = re.findall(r"(\d+)/(\d+) sent \((.+)s behind", log.read_text())
            sent, total, late = progress[-1] if progress else (0, 1, 0)
            sending = sent != total and processes["replayer"].poll() is None
            sent_at = time.monotonic()

        sample = {"seconds": round(seconds, 1), "sending": sending}
        samples.append(sample | take_sample(kafka, databases) | {"stopped": stopped})
        if len(samples) % 6 == 0:
            print(
                "  " + ", ".join(f"{k} {v}" for k, v in list(samples[-1].items())[:7])
            )

    with open(folder / "samples.csv", "w") as file:
        writer = csv.DictWriter(file, samples[0])
        writer.writeheader()
        writer.writerows(samples)
    kill(processes, "replayer")
    time.sleep(REFUND_SECONDS)
    summary = summarize(samples, databases)
    return {"speed": speed, "sent_late_by_seconds": float(late)} | summary


def run_test(args, speed, trips, folder):
    folder.mkdir()
    processes = {}
    copies = {service: getattr(args, f"{service}_copies") for service in SERVICES}
    try:
        print(f"{speed:g}x: starting")
        start_infrastructure()
        kafka = AdminClient({"bootstrap.servers": "localhost:19092", "log_level": 0})
        start_services(processes, folder, copies, kafka)
        print(f"{speed:g}x: sending for {args.minutes * 60 / speed:.0f}s")
        return replay(args, speed, trips, processes, folder, copies, kafka)
    finally:
        kill(processes)
        sh(f"{COMPOSE} down -v -t 5")


def make_table(results):
    columns = [column for column in results[0] if column != "states"]
    rows = [columns, ["---"] * len(columns)]
    rows += [[str(result[column]) for column in columns] for result in results]
    return "\n".join(f"| {' | '.join(row)} |" for row in rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--speeds", type=float, nargs="+", default=[1, 2, 5])
    parser.add_argument("--date", type=date.fromisoformat, default="2026-01-21")
    parser.add_argument("--start-hour", type=int, default=8)
    parser.add_argument("--minutes", type=float, default=30)
    for service in SERVICES:
        parser.add_argument(f"--{service}-copies", type=int, default=1)
    parser.add_argument("--stop", choices=SERVICES)
    args = parser.parse_args()

    os.chdir(Path(__file__).parents[1])
    # Otherwise it would write to your own databases
    if any(in_use(port) for port in (5433, 19092, 8083, 8000, 8001)):
        sys.exit(
            "Stop the normal stack first. If a load test crashed, run:\n"
            f"{COMPOSE} down -v"
        )

    hour = f"{args.date}T{args.start_hour:02}"
    trips = Path(f"raw_data/loadtest/{hour}_{args.minutes:g}min.parquet")
    if not trips.exists():
        print("Cutting out the trips")
        trips.parent.mkdir(exist_ok=True)
        source = f"raw_data/{args.date:%Y}/fhvhv_tripdata_{args.date:%Y-%m}.parquet"
        sh(
            "services/replayer/.venv/bin/python loadtest/slice_trips.py"
            f" {source} {trips} {hour}:00 {args.minutes}"
        )

    folder = Path(f"results/{datetime.now():%Y-%m-%d_%H%M%S}")
    folder.mkdir(parents=True)
    results = []
    for i, speed in enumerate(args.speeds):
        results.append(run_test(args, speed, trips, folder / f"{i + 1}_{speed:g}x"))
        output = {
            "commit": sh("git describe --always --dirty").strip(),
            "payment_workers": os.getenv("PAYMENT_WORKERS", "default"),
            "args": vars(args),
            "results": results,
        }
        (folder / "results.json").write_text(json.dumps(output, indent=2, default=str))
        (folder / "summary.md").write_text(make_table(results) + "\n")
    print(f"\n{make_table(results)}\n\nSaved in {folder}")


if __name__ == "__main__":
    main()
