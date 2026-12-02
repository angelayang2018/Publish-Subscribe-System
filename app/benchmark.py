import argparse
import json
import os
import ssl
from functools import lru_cache
import subprocess
import uuid
from pathlib import Path
import statistics
import time
import math
import urllib.request

from concurrent.futures import ThreadPoolExecutor, as_completed

# Local HTTP ports used by the three broker processes.
BROKER_PORTS = {
    "A": 8101,
    "B": 8102,
    "C": 8103
}

MESSAGE_TIMEOUT = 2.0


@lru_cache(maxsize=1)
def client_credentials():
    directory = Path(os.environ.get("PUBSUB_SECURITY_DIR", Path.home() / ".pubsub/security")).expanduser()
    token_file = Path(os.environ.get("PUBSUB_TOKEN_FILE", directory / "tokens" / "benchmark"))
    return ssl.create_default_context(cafile=directory / "http-ca.crt"), token_file.read_text().strip()


def request_json(method, url, data=None):
    context, token = client_credentials()
    headers = {"Authorization": f"Bearer {token}"}

    if data is not None:
        body = json.dumps(data).encode()
        headers["Content-Type"] = "application/json"
    else:
        body = None

    request = urllib.request.Request(
        url,
        data = body,
        headers = headers,
        method = method
    )

    with urllib.request.urlopen(
        request,
        timeout=5, context=context
    ) as response:

        body = response.read().decode()

        if not body:
            return None

        return json.loads(body)

def acknowledge(messages_url, message_ids):
    for start in range(0, len(message_ids), 1000):
        request_json("POST", messages_url + "/ack", {"message_ids": message_ids[start:start + 1000]})


# Concurrent mode measures publish request latency while multiple clients run in parallel.
def run_concurrent_benchmark(
        message_count,
        concurrency,
        publish_url,
        messages_url,
        topic,
        origin,
):

    publish_latencies = []
    published_ids = set()
    failures = 0

    def publish_message(i):
        payload = {
            "topic": topic,
            "message": {
                "event_type": "new_release",
                "track_name": f"Benchmark Track {i}",
                "artist": "Benchmark Artist"
            },
            "origin": origin
        }

        start = time.perf_counter()

        publication = request_json(
            "POST",
            publish_url,
            payload
        )

        latency = (time.perf_counter() - start) * 1000

        return(
            publication["message_id"],
            latency
        )

    benchmark_start = time.perf_counter()

    with ThreadPoolExecutor(
        max_workers = concurrency
    ) as executor:

        futures = [
            executor.submit(
                publish_message,
                i
            )
            for i in range(message_count)
        ]

        for future in as_completed(futures):

            try:

                message_id, latency = future.result()

                published_ids.add(message_id)
                publish_latencies.append(latency)

            except Exception as error:

                failures += 1
                print(f"Publish failed: {error}")

    # Collects delivered message IDs from the subscriber queue
    delivered_ids = set()

    deadline = time.perf_counter() + 5.0

    while(time.perf_counter() < deadline and len(delivered_ids) < len(published_ids)):
        messages = request_json(
            "GET",
            messages_url
        )

        received = [message["message_id"] for message in messages if message["message_id"] in published_ids]
        acknowledge(messages_url, received)
        delivered_ids.update(received)

        if len(delivered_ids) < len(published_ids):
            time.sleep(0.005)

    total_time = time.perf_counter() - benchmark_start

    delivered = len(delivered_ids)

    # Successful Publications that failed due to missing deadline delivery
    delivery_failures = len(published_ids) - delivered

    total_failures = failures + delivery_failures

    if publish_latencies:
        sorted_latencies = sorted(publish_latencies)

        p95_index = math.ceil(0.95 * len(sorted_latencies)) - 1
        p95_index = max(0, p95_index)

        average_latency = statistics.mean(publish_latencies)
        median_latency = statistics.median(publish_latencies)

        p95_latency = sorted_latencies[p95_index]

        minimum_latency = min(publish_latencies)
        maximum_latency = max(publish_latencies)

    else:
        average_latency = 0
        median_latency = 0
        p95_latency = 0
        minimum_latency = 0
        maximum_latency = 0

    if (total_time > 0):
        throughput = delivered / total_time
    else:
        throughput = 0

    delivery_rate = (delivered / message_count) * 100

    # print()
    # print("=" * 60)
    print("\nBENCHMARK RESULTS")
    print("-" * 60)
    print(f"Requested     : {message_count}")
    print(f"Delivered     : {delivered}")
    print(f"Failed        : {total_failures}")
    print(f"Delivery Rate : {delivery_rate:.2f}%")
    print(f"Concurrency   : {concurrency}")
    print(f"Total Time    : {total_time:.3f} seconds")
    print(f"Throughput    : {throughput:.2f} msg/sec")
    print(" -" * 30)
    print("HTTP PUBLISH LATENCY")
    print(f"Average       : {average_latency:.2f} ms")
    print(f"Median        : {median_latency:.2f} ms")
    print(f"P95           : {p95_latency:.2f} ms")
    print(f"Minimum       : {minimum_latency:.2f} ms")
    print(f"Maximum       : {maximum_latency:.2f} ms")
    print(" -" * 30)


def run_benchmark(message_count, publisher_broker, subscriber_broker, concurrency):
    origin = "benchmark"
    topic = f"benchmark/{uuid.uuid4()}"
    subscription = {"subscriber_id": origin, "topic": topic}
    publish_url = broker_url(publisher_broker, "publish")
    messages_url = broker_url(subscriber_broker, f"messages/{origin}")

    print("-" * 60)
    print("\n--------PUBLISH/SUBSCRIBE PERFORMANCE BENCHMARK--------\n")
    print("-" * 60)
    print(f"Messages      : {message_count}")
    print(f"Publisher     : Broker {publisher_broker}")
    print(f"Subscriber    : Broker {subscriber_broker}")
    print(f"Concurrency   : {concurrency}")
    print(f"Topic         : {topic}")
    print(" -" * 30)

    request_json("POST", broker_url(subscriber_broker, "subscribe"), subscription)
    try:
        if concurrency > 1:
            run_concurrent_benchmark(message_count, concurrency, publish_url, messages_url, topic, origin)
        else:
            run_sequential_benchmark(message_count, publish_url, messages_url, topic, origin)
    finally:
        request_json("POST", broker_url(subscriber_broker, "unsubscribe"), subscription)
        remaining = request_json("GET", messages_url)
        acknowledge(messages_url, [message["message_id"] for message in remaining if message["topic"] == topic])


def run_sequential_benchmark(message_count, publish_url, messages_url, topic, origin):
    # Sequential mode measures end-to-end publish to delivery latency
    latencies = []
    failures = 0

    benchmark_start = time.perf_counter()

    for i in range(message_count):

        payload = {
            "topic": topic,
            "message": {
                "event_type": "new_release",
                "track_name": f"Benchmark Track {i}",
                "artist": "Benchmark Artist"
            },
            "origin": origin
        }

        try:

            start = time.perf_counter()

            publication = request_json(
                "POST",
                publish_url,
                payload
            )

            message_id = publication["message_id"]

            deadline = time.perf_counter() + MESSAGE_TIMEOUT

            delivered = False

            while time.perf_counter() < deadline:

                messages = request_json(
                    "GET", 
                    messages_url
                )

                for message in messages:

                    if message["message_id"] == message_id:

                        latency = (time.perf_counter() - start) * 1000

                        acknowledge(messages_url, [message_id])
                        latencies.append(latency)

                        delivered = True
                        break

                if delivered:
                    break

                time.sleep(0.005)

            if not delivered:
                failures += 1

        except Exception as error:

            failures += 1

            print(f"Message {i} failed: {error}")

    total_time = time.perf_counter() - benchmark_start

    successful = len(latencies)

    if successful > 0:

        sorted_latencies = sorted(latencies)

        p95_index = math.ceil(0.95 * len(sorted_latencies)) - 1

        p95_index = max(0, p95_index)

        average_latency = statistics.mean(latencies)

        median_latency = statistics.median(latencies)

        p95_latency = sorted_latencies[p95_index]

        minimum_latency = min(latencies)
        maximum_latency = max(latencies)

        throughput = successful / total_time

    else:
        average_latency = 0
        median_latency = 0
        p95_latency = 0
        minimum_latency = 0
        maximum_latency = 0
        throughput = 0

    delivery_rate = (successful / message_count) * 100

    # print()
    # print("=" * 60)
    print("\nBENCHMARK RESULTS")
    print("-" * 60)
    print(
        f"Requested     : {message_count}"
    )
    print(
        f"Delivered     : {successful}"
    )
    print(
        f"Failed        : {failures}"
    )
    print(
        f"Delivery Rate : {delivery_rate:.2f}%"
    )
    print(
        f"Total Time    : {total_time:.3f} seconds"
    )
    print(
        f"Throughput    : {throughput:.2f} msg/sec"
    )
    print(" -" * 30)
    print("END-TO-END DELIVERY LATENCY")
    print(
        f"Average       : {average_latency:.2f} ms"
    )
    print(
        f"Median        : {median_latency:.2f} ms"
    )
    print(
        f"P95           : {p95_latency:.2f} ms"
    )
    print(
        f"Minimum       : {minimum_latency:.2f} ms"
    )
    print(
        f"Maximum       : {maximum_latency:.2f} ms"
    )
    print(" -" * 30)


def broker_url(broker, path):
    return f"https://127.0.0.1:{BROKER_PORTS[broker]}/{path}"


def peer_totals():
    totals = {}
    for broker in BROKER_PORTS:
        for metric, value in request_json("GET", broker_url(broker, "metrics/peer")).items():
            totals[metric] = totals.get(metric, 0) + value
    return totals


def wait_for_leader(brokers, leader, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            health = {broker: request_json("GET", broker_url(broker, "health"))
                      for broker in brokers}
            if all(
                status["leader"] == leader
                and all(status["peers"][peer]["alive"] for peer in brokers if peer != broker)
                for broker, status in health.items()
            ):
                return
        except OSError:
            pass
        time.sleep(0.1)
    raise RuntimeError(f"Brokers {brokers} did not agree on leader {leader} within {timeout}s")


def verify_delivery(subscriber):
    identity = "benchmark"
    topic = f"benchmark/{uuid.uuid4()}"
    subscription = {"subscriber_id": identity, "topic": topic}
    request_json("POST", broker_url(subscriber, "subscribe"), subscription)
    try:
        publication = request_json("POST", broker_url("A", "publish"), {
            "topic": topic,
            "origin": identity,
            "message": {"event_type": "new_release", "track_name": "Probe", "artist": "Benchmark"},
        })
        deadline = time.monotonic() + MESSAGE_TIMEOUT
        messages_url = broker_url(subscriber, f"messages/{identity}")
        while time.monotonic() < deadline:
            messages = request_json("GET", messages_url)
            if any(message["message_id"] == publication["message_id"] for message in messages):
                acknowledge(messages_url, [publication["message_id"]])
                return
            time.sleep(0.05)
        raise RuntimeError(f"Broker {subscriber} did not deliver the recovery probe")
    finally:
        request_json("POST", broker_url(subscriber, "unsubscribe"), subscription)


def run_recovery_benchmark():
    project = Path(__file__).resolve().parent.parent

    def compose(action):
        subprocess.run(["docker", "compose", action, "broker-c"], cwd=project, check=True)

    wait_for_leader("ABC", "C")
    stopped = time.monotonic()
    try:
        compose("stop")
        wait_for_leader("AB", "B")
        verify_delivery("B")
        print(f"Leader failover and fresh delivery: {time.monotonic() - stopped:.3f} s")
    finally:
        restarted = time.monotonic()
        compose("start")

    wait_for_leader("ABC", "C")
    verify_delivery("C")
    print(f"Broker restart, leader convergence, and fresh delivery: "
          f"{time.monotonic() - restarted:.3f} s")


def main():
    parser = argparse.ArgumentParser(description="Benchmark the three-broker Pub/Sub cluster")
    parser.add_argument("messages", type=int, nargs="?", default=100)
    parser.add_argument("publisher", type=str.upper, choices=BROKER_PORTS, nargs="?", default="A")
    parser.add_argument("subscriber", type=str.upper, choices=BROKER_PORTS, nargs="?", default="C")
    parser.add_argument("concurrency", type=int, nargs="?", default=1)
    parser.add_argument("--overhead", action="store_true", help="measure broker-to-broker traffic")
    parser.add_argument("--recovery", action="store_true", help="stop and restart Compose broker C")
    args = parser.parse_args()
    if args.messages < 1 or args.concurrency < 1:
        parser.error("messages and concurrency must be positive")

    if args.recovery:
        run_recovery_benchmark()
        return

    before = peer_totals() if args.overhead else None
    run_benchmark(args.messages, args.publisher, args.subscriber, args.concurrency)
    if before is not None:
        after = peer_totals()
        if any(after[key] < before[key] for key in before):
            raise RuntimeError("Peer counters reset during the benchmark")
        print("PEER COMMUNICATION OVERHEAD")
        for category in ("publication", "control"):
            messages = after[f"{category}_messages"] - before[f"{category}_messages"]
            size = after[f"{category}_bytes"] - before[f"{category}_bytes"]
            print(f"{category.capitalize()}: {messages} messages, {size} payload bytes")


if __name__ == "__main__":
    main()
