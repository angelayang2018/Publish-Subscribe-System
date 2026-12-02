import json
import statistics
import sys
import time
import math
import os
import urllib.request

from concurrent.futures import ThreadPoolExecutor, as_completed

from tls import http_scheme, https_context

# Local HTTP ports used by the three broker processes.
BROKER_PORTS = {
    broker: int(os.environ.get(f"PUBSUB_{broker}_PORT", 8101 + index))
    for index, broker in enumerate("ABC")
}

MESSAGE_TIMEOUT = 2.0
API_KEY = os.environ.get("PUBSUB_API_KEY", "")
HTTP_SCHEME = http_scheme()
TLS_CONTEXT = https_context() if HTTP_SCHEME == "https" else None


def request_json(method, url, data=None):

    headers = {}

    if API_KEY:
        headers["X-API-Key"] = API_KEY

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
        timeout=5,
        context=TLS_CONTEXT
    ) as response:

        body = response.read().decode()

        if not body:
            return None

        return json.loads(body)


# Restores Angela's activity after benchmark traffic changes it.
def restore_activity(publish_url, activity):

    if activity is None:
        return

    request_json(
        "POST",
        publish_url,
        {
            "topic": "activity/angela",
            "message": {
                "event_type": "track_started",
                "track_name": activity["track_name"],
                "artist": activity["artist"],
                "album": activity.get("album")
            },
            "origin": "angela"
        }
    )

# Concurrent mode measures publish request latency while multiple clients run in parallel.
def run_concurrent_benchmark(
        message_count,
        concurrency,
        publish_url,
        messages_url
):

    publish_latencies = []
    published_ids = set()
    failures = 0

    def publish_message(i):
        payload = {
            "topic": "activity/angela",
            "message": {
                "event_type": "track_started",
                "track_name": f"Benchmark Track {i}",
                "artist": "Benchmark Artist"
            },
            "origin": "angela"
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

        for message in messages:
            message_id = message["message_id"]

            if message_id in published_ids:
                delivered_ids.add(message_id)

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


def main():

    if len(sys.argv) > 1:
        message_count = int(sys.argv[1])
    else:
        message_count = 100

    publisher_broker = (
        sys.argv[2].upper()
        if len(sys.argv) > 2
        else "A"
    )

    subscriber_broker = (
        sys.argv[3].upper()
        if len(sys.argv) > 3
        else "C"
    )

    concurrency = (
        int(sys.argv[4])
        if len(sys.argv) > 4
        else 1
    )

    publisher_port = BROKER_PORTS[publisher_broker]
    subscriber_port = BROKER_PORTS[subscriber_broker]

    publish_url = f"{HTTP_SCHEME}://127.0.0.1:{publisher_port}/publish"

    subscribe_url = f"{HTTP_SCHEME}://127.0.0.1:{subscriber_port}/subscribe"

    messages_url = f"{HTTP_SCHEME}://127.0.0.1:{subscriber_port}/messages/will"

    activity_url = f"{HTTP_SCHEME}://127.0.0.1:{publisher_port}/activity"
    previous_activity = None

    for activity in request_json("GET", activity_url).get("activity", []):
        if activity["user_id"] == "angela":
            previous_activity = activity
            break

    if previous_activity and previous_activity.get("jam_id"):
        print("Benchmark cannot run while Angela is in an active Jam.")
        return

    print("-" * 60)
    print("\n--------PUBLISH/SUBSCRIBE PERFORMANCE BENCHMARK--------\n")
    print("-" * 60)
    print(f"Messages      : {message_count}")
    print(f"Publisher     : Broker {publisher_broker}")
    print(f"Subscriber    : Broker {subscriber_broker}")
    print(f"Concurrency   : {concurrency}")
    print("Topic         : activity/angela")
    print(" -" * 30)

    # Subscribes the benchmark receiver and clear any queued messages
    request_json(
        "POST",
        subscribe_url,
        {
            "subscriber_id": "will",
            "topic": "activity/angela"
        }
    )

    request_json(
        "GET",
        messages_url
    )

    if concurrency > 1:
        run_concurrent_benchmark(
            message_count,
            concurrency,
            publish_url,
            messages_url
        )

        restore_activity(publish_url, previous_activity)
        return

    # Sequential mode measures end-to-end publish to delivery latency
    latencies = []
    failures = 0

    benchmark_start = time.perf_counter()

    for i in range(message_count):

        payload = {
            "topic": "activity/angela",
            "message": {
                "event_type": "track_started",
                "track_name": f"Benchmark Track {i}",
                "artist": "Benchmark Artist"
            },
            "origin": "angela"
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

    restore_activity(publish_url, previous_activity)


if __name__ == "__main__":
    main()
