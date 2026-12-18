import argparse
import os
import random
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from math import ceil
from subprocess import check_output, STDOUT
from urllib.error import URLError

from demo_http import book, booking_body


def compose(*args):
    return check_output(["docker", "compose", "exec", "-T", *args], text=True, stderr=STDOUT, timeout=20)


def count(database, sql):
    return int(compose("pg-primary", "psql", "-U", "ev", "-d", database,
                       "-At", "-v", "ON_ERROR_STOP=1", "-c", sql).strip())


def lag():
    output = compose("kafka-1", "/opt/kafka/bin/kafka-consumer-groups.sh",
                     "--bootstrap-server", "kafka-1:19092", "--group", "telemetry-service", "--describe")
    rows = [line.split() for line in output.splitlines()]
    values = [int(row[5]) for row in rows if len(row) > 5 and row[1] == "telemetry" and row[5].isdigit()]
    if not values:
        raise RuntimeError("No telemetry offsets. Check that the simulator and consumer are running.")
    return sum(values)


def outbox_pending():
    return {db: count(db + "_db", "SELECT count(*) FROM outbox WHERE sent_at IS NULL")
            for db in ("booking", "payment", "telemetry")}


def traffic(workers, rate, seconds, start):
    first_slot = random.randrange(48, 48 * 250)
    prefix = f"load-{time.time_ns()}"

    def worker(worker_id):
        samples = []
        for index in range(worker_id, seconds * rate, workers):
            due = start + index / rate
            time.sleep(max(0, due - time.monotonic()))
            if time.monotonic() >= start + seconds:
                break
            body = booking_body(f"{prefix}-{index}", first_slot, index)
            before = time.monotonic()
            try:
                status, _ = book(body)
            except (URLError, TimeoutError):
                status = "connection error"
            samples.append((status, (time.monotonic() - before) * 1000))
        return samples

    with ThreadPoolExecutor(max_workers=workers) as pool:
        return [sample for batch in pool.map(worker, range(workers)) for sample in batch]


def main():
    parser = argparse.ArgumentParser(description="Sustained bookings alongside the running telemetry simulator")
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--rate", type=int, default=40, help="target booking requests per second")
    parser.add_argument("--workers", type=int, default=8)
    args = parser.parse_args()
    if min(args.seconds, args.rate, args.workers) < 1:
        parser.error("seconds, rate and workers must be positive")

    print(f"Compose project: {os.getenv('COMPOSE_PROJECT_NAME', 'ev-charging')}")
    print(f"Target: {args.rate} booking requests/s for {args.seconds}s with {args.workers} workers", flush=True)
    initial_lag = lag()
    initial_outbox = outbox_pending()
    start_time = datetime.now(timezone.utc)
    start = time.monotonic()
    samples = traffic(args.workers, args.rate, args.seconds, start)
    elapsed = max(time.monotonic() - start, args.seconds)
    end_time = datetime.now(timezone.utc)
    final_outbox = outbox_pending()
    final_lag = lag()

    start_sql = start_time.replace(tzinfo=None).isoformat()
    end_sql = end_time.replace(tzinfo=None).isoformat()
    readings = count("telemetry_db", f"SELECT count(*) FROM telemetry_readings WHERE ts >= '{start_sql}' AND ts < '{end_sql}'")
    stats = Counter(status for status, _ in samples)
    latencies = sorted(ms for _, ms in samples)

    print(f"Duration: {elapsed:.1f}s")
    print(f"Bookings: {len(samples)} requests, {len(samples) / elapsed:.1f} requests/s, responses {dict(stats)}")
    if latencies:
        p95 = latencies[ceil(0.95 * len(latencies)) - 1]
        p99 = latencies[ceil(0.99 * len(latencies)) - 1]
        print(f"POST latency: p95={p95:.1f}ms, p99={p99:.1f}ms")
    print(f"Telemetry stored: {readings} rows from test window, {readings / elapsed:.1f} rows/s")
    print(f"Telemetry consumer lag: {initial_lag} -> {final_lag}")
    print(f"Unsent outbox rows: {initial_outbox} -> {final_outbox}")
    if not stats or stats[201] != len(samples) or readings == 0:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
