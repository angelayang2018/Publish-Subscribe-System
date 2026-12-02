import argparse
import json
import math
import os
import statistics
import subprocess
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from urllib.error import URLError
from urllib.request import Request, urlopen

from tls import https_context


TLS_CONTEXT = https_context()

def request(broker, path, body=None):
    port = os.environ.get(f"PUBSUB_{broker}_PORT", str(8101 + "ABC".index(broker)))
    headers = {"X-API-Key": os.environ["PUBSUB_API_KEY"], "Content-Type": "application/json"}
    data = None if body is None else json.dumps(body).encode()
    with urlopen(
        Request(f"https://127.0.0.1:{port}/{path}", data=data, headers=headers),
        timeout=5, context=TLS_CONTEXT
    ) as response:
        return json.load(response)


def broker_metrics():
    return {broker: request(broker, "metrics") for broker in "ABC"}


def sent_bytes(metrics):
    totals = {}
    for stats in metrics.values():
        for kind, count in stats["peer_bytes_sent"].items():
            totals[kind] = totals.get(kind, 0) + count
    return totals


def byte_delta(baseline, metrics):
    return {kind: count - baseline.get(kind, 0) for kind, count in sent_bytes(metrics).items()}


def publish(topic, token):
    request("A", "publish", {
        "topic": topic,
        "origin": "benchmark",
        "message": {"event_type": "new_release", "track_name": token, "artist": "benchmark"},
    })


def poll(subscriber, on_message):
    for publication in request("C", f"messages/{subscriber}"):
        on_message(publication["message"]["track_name"], time.perf_counter())


def measure_load(args, subscriber, topic):
    start_times = {}
    latencies = {}

    def send(index):
        token = str(index)
        start_times[token] = time.perf_counter()
        publish(topic, token)

    def record(token, arrived):
        if token in start_times:
            latencies.setdefault(token, arrived - start_times[token])

    baseline = sent_bytes(broker_metrics())
    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        pending = [pool.submit(send, index) for index in range(args.messages)]
        deadline = started + args.timeout
        while len(latencies) < args.messages and time.perf_counter() < deadline:
            poll(subscriber, record)
            if all(future.done() for future in pending):
                for future in pending:
                    future.result()
            if len(latencies) < args.messages:
                time.sleep(0.01)
        for future in pending:
            future.result()

    elapsed = time.perf_counter() - started
    latest = broker_metrics()
    overhead = byte_delta(baseline, latest)
    origin_end = latest["A"]["replay_positions"].get("A", 0)
    convergence_deadline = time.perf_counter() + args.timeout
    while any(latest[peer]["replay_positions"].get("A", 0) < origin_end for peer in "BC"):
        if time.perf_counter() >= convergence_deadline:
            break
        time.sleep(0.05)
        latest = broker_metrics()
    converged = all(latest[peer]["replay_positions"].get("A", 0) >= origin_end for peer in "BC")
    total_overhead = byte_delta(baseline, latest)
    samples = sorted(value * 1000 for value in latencies.values())
    return {
        "published": args.messages,
        "delivered": len(samples),
        "delivery_rate": len(samples) / args.messages,
        "delivered_per_second": len(samples) / elapsed,
        "mean_publish_to_poll_ms": statistics.mean(samples) if samples else None,
        "p95_publish_to_poll_ms": samples[math.ceil(0.95 * len(samples)) - 1] if samples else None,
        "peer_payload_bytes": sum(overhead.values()),
        "peer_payload_bytes_by_type": overhead,
        "peer_bytes_per_delivery": sum(overhead.values()) / len(samples) if samples else None,
        "journal_converged": converged,
        "peer_payload_bytes_through_journal_check": sum(total_overhead.values()),
        "peer_payload_bytes_through_journal_check_by_type": total_overhead,
    }


def measure_recovery(args, subscriber, topic):
    compose = ["docker", "compose"]
    if args.project:
        compose.extend(["-p", args.project])

    def broker_command(action):
        subprocess.run([*compose, action, "broker-c"], check=True, stdout=subprocess.DEVNULL)

    token = "outage-" + uuid.uuid4().hex
    outage_start = time.perf_counter()
    try:
        broker_command("stop")
        publish(topic, token)
    finally:
        restart = time.perf_counter()
        broker_command("start")

    arrival = None

    def record(received, arrived):
        nonlocal arrival
        if received == token:
            arrival = arrived

    while arrival is None and time.perf_counter() - restart < args.timeout:
        try:
            poll(subscriber, record)
        except (URLError, TimeoutError, ConnectionError):
            pass
        time.sleep(0.05)

    return {
        "outage_publication_delivered": arrival is not None,
        "restart_to_replay_delivery_seconds": arrival - restart if arrival is not None else None,
        "stop_to_replay_delivery_seconds": arrival - outage_start if arrival is not None else None,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--messages", type=int, default=100)
    parser.add_argument("--concurrency", type=int, default=10)
    parser.add_argument("--timeout", type=float, default=30)
    parser.add_argument("--recovery", action="store_true", help="stop and restart broker C")
    parser.add_argument("--project", help="Compose project name for the recovery test")
    args = parser.parse_args()
    if args.messages < 1 or args.concurrency < 1 or args.timeout <= 0:
        parser.error("counts and timeout must be positive")
    if not os.environ.get("PUBSUB_API_KEY"):
        parser.error("set PUBSUB_API_KEY for this deployment")

    subscriber = "benchmark-" + uuid.uuid4().hex
    topic = "artist/" + subscriber
    subscription = {"subscriber_id": subscriber, "topic": topic}
    request("C", "subscribe", subscription)
    result = {}
    try:
        result["load"] = measure_load(args, subscriber, topic)
        if args.recovery:
            result["recovery"] = measure_recovery(args, subscriber, topic)
    finally:
        request("C", "unsubscribe", subscription)
    print(json.dumps(result, indent=2))
    if not result["load"]["journal_converged"] or result["load"]["delivered"] != args.messages or (
        args.recovery and not result["recovery"]["outage_publication_delivered"]
    ):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
