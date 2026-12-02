# Distributed Publish/Subscribe System for Spotify-Style Activity

**William Wenger and Angela Yang**

## Project Files

```text
Publish-Subscribe-System/
    README.md
    servers.json
    app/
        main.py
        models.py
        broker.py
        benchmark.py
```

## Dependencies and Setup Instructions

The project requires Python 3, curl for manual testing, and the FastAPI, Uvicorn,
and Pydantic Python packages. Linux or WSL can be used.

Install the required Python packages using:

```bash
python3 -m pip install -r requirements.txt
```

Make sure `servers.json` is in the project root and `main.py`, `models.py`,
`broker.py`, and `benchmark.py` are inside the `app` directory.

The brokers use the following settings from `servers.json`:

| Broker | Address | HTTP Port | Peer TCP Port | Priority |
|---|---|---:|---:|---:|
| A | 127.0.0.1 | 8101 | 9101 | 1 |
| B | 127.0.0.1 | 8102 | 9102 | 2 |
| C | 127.0.0.1 | 8103 | 9103 | 3 |

## Docker Compose Deployment

From the repository root, start the three independent broker containers:

```bash
docker compose up --build -d
docker compose ps
curl http://127.0.0.1:8101/health
curl http://127.0.0.1:8102/health
curl http://127.0.0.1:8103/health
```

The brokers use service names on the Compose network. Only the client HTTP ports
are published on the host, bound to loopback. Wait until all three health responses
report C as leader before running the benchmarks. The local Python startup
commands below also remain available.

Run the benchmark from the repository root:

```bash
python3 app/benchmark.py 100 A C 1 --overhead
python3 app/benchmark.py 500 A C 10 --overhead
python3 app/benchmark.py --recovery
```

The sequential run measures end-to-end delivery latency. The concurrent run
measures HTTP publish latency. Both report delivered messages per second and
the percentage of requested publications retrieved by the subscriber.

Run `--overhead` on an idle cluster. It reports the change in successful
broker-to-broker sends and serialized payload bytes across all three brokers
during the run, with publication and control traffic reported separately.
TCP/IP headers, failed sends, and client HTTP traffic are excluded. These are
snapshots, so sends still in flight when the benchmark ends can fall outside
the measurement window.

Run `--recovery` on a dedicated test cluster. It stops broker C, waits for A and B
to agree on B as leader, and verifies a fresh publication reaches B. It then
starts C, waits for all brokers to agree on C as leader, and verifies fresh
delivery to C. Both elapsed times include the corresponding Compose command.
The probe measures when new messages can be delivered again. See
[Durable Broker Recovery](#durable-broker-recovery) for the missed-message test.

Stop the cluster with `docker compose down`.

## Local Python Startup

Open three terminals in the `app` directory and start the brokers using:

**Broker C**

```bash
BROKER_ID=C python3 -m uvicorn main:app --host 127.0.0.1 --port 8103
```

**Broker B**

```bash
BROKER_ID=B python3 -m uvicorn main:app --host 127.0.0.1 --port 8102
```

**Broker A**

```bash
BROKER_ID=A python3 -m uvicorn main:app --host 127.0.0.1 --port 8101
```

Starting C, B, and A in this order reduces temporary leader changes during startup.
Each broker starts its HTTP server, peer TCP listener, heartbeat failure detection,
and leader election system.

Use Ctrl+C in each broker terminal to stop the processes.

## Testing Instructions

Start all three brokers using Docker Compose or the local Python commands. Run
the `curl` examples from the host. Both setups use the same addresses:
`127.0.0.1:8101` for A, `127.0.0.1:8102` for B, and `127.0.0.1:8103` for C.

For the steps that inspect gossip, Lamport timestamps, or election logs, set
`PRETTY_LOGS: "1"` under `x-broker-env` in `compose.yaml` before starting the
demo. Apply the setting and follow the logs from the repository root:

```bash
docker compose up -d
docker compose logs -f broker-a broker-b broker-c
```

Applying an environment change recreates the containers. The named volumes keep
subscriptions and unread messages. Press Ctrl+C in the log terminal to exit the
log viewer. For local Python brokers, read the logs in their startup terminals.

Run Steps 1 through 9 in order when demonstrating the full application because
later Jam tests use activity created in earlier steps.

### Reading and acknowledging messages

`GET /messages/{subscriber_id}` returns pending messages in queue order. Reads
leave the inbox intact, so polling again returns the same `message_id` until the
client acknowledges it. After processing a message, acknowledge it on the same
broker and subscriber inbox. For example, replace `MESSAGE_ID` with the ID
returned by Broker C:

```bash
curl -fsS -X POST http://127.0.0.1:8103/messages/will/ack \
  -H "Content-Type: application/json" \
  -d '{"message_ids":["MESSAGE_ID"]}'
```

The response reports how many pending entries the broker removed. You can send
up to 1,000 IDs per request. Retrying an acknowledgment is safe. An ID that is
already acknowledged or absent from that inbox contributes zero to the count.
Acknowledge the messages you process during the tests below so later reads show
new deliveries.

### Step 1: Verify Broker Health and Leader

```bash
curl http://127.0.0.1:8101/health
curl http://127.0.0.1:8102/health
curl http://127.0.0.1:8103/health
```

All three brokers should return status `"ok"`. Under normal operation, C should be
reported as leader.

### Step 2: Demonstrate User Activity Subscriptions

Subscribe Will to Angela's activity through Broker C:

```bash
curl -X POST http://127.0.0.1:8103/subscribe \
  -H "Content-Type: application/json" \
  -d '{"subscriber_id":"will","topic":"activity/angela"}'
```

Publish Angela's activity through Broker A:

```bash
curl -X POST http://127.0.0.1:8101/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic":"activity/angela",
    "message":{
      "event_type":"track_started",
      "track_name":"Sad Machine",
      "artist":"Porter Robinson",
      "album":"Worlds"
    },
    "origin":"angela"
  }'
```

Retrieve Will's messages through Broker C:

```bash
curl -s http://127.0.0.1:8103/messages/will | python3 -m json.tool
```

Will should receive the activity publication even though the publish request entered
the system through a different broker.

### Step 3: Demonstrate Gossip and Duplicate Suppression

Use the User Activity publication from Step 2 and watch the A, B, and C broker
terminals.

A publication should appear as:

```text
GOSSIP SENT
PUBLICATION RECEIVED
```

as it travels between brokers.

When the publication reaches a broker that already processed the same message ID,
the log should display:

```text
DUPLICATE IGNORED
```

This demonstrates Gossip propagation and duplicate suppression.

### Step 4: Demonstrate Lamport Logical Timestamps

Use the same distributed publication and compare the Lamport values displayed in
the broker logs.

A typical sequence has the following form:

```text
Broker A GOSSIP SENT           Lamport 169
Broker C PUBLICATION RECEIVED  Lamport 170
Broker C GOSSIP SENT           Lamport 171
Broker B PUBLICATION RECEIVED  Lamport 172
```

The values do not need to match these example numbers. The receive value should
follow:

```text
max(local_clock, received_timestamp) + 1
```

This demonstrates logical ordering across broker processes.

### Step 5: Demonstrate Artist Subscription

Subscribe Will to an artist topic:

```bash
curl -X POST http://127.0.0.1:8103/subscribe \
  -H "Content-Type: application/json" \
  -d '{"subscriber_id":"will","topic":"artist/porter_robinson"}'
```

Publish a new release:

```bash
curl -X POST http://127.0.0.1:8101/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic":"artist/porter_robinson",
    "message":{
      "event_type":"new_release",
      "track_name":"Cheerleader",
      "artist":"Porter Robinson",
      "album":"SMILE!:D"
    },
    "origin":"porter_robinson"
  }'
```

Retrieve Will's messages:

```bash
curl -s http://127.0.0.1:8103/messages/will | python3 -m json.tool
```

Will should receive the `new_release` event through the distributed Pub/Sub system.

### Step 6: Demonstrate Jam Invitation

Subscribe Will to Jam invitations:

```bash
curl -X POST http://127.0.0.1:8102/subscribe \
  -H "Content-Type: application/json" \
  -d '{"subscriber_id":"will","topic":"jam/will"}'
```

Angela sends a Jam invitation:

```bash
curl -X POST http://127.0.0.1:8101/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic":"jam/will",
    "message":{
      "event_type":"jam_invite",
      "jam_id":"jam_001",
      "host":"angela"
    },
    "origin":"angela"
  }'
```

Retrieve Will's messages:

```bash
curl -s http://127.0.0.1:8102/messages/will | python3 -m json.tool
```

Will should receive a `jam_invite` event for `jam_001`.

### Step 7: Demonstrate Jam Member Join

Will accepts the Jam by subscribing to its session topic:

```bash
curl -X POST http://127.0.0.1:8102/subscribe \
  -H "Content-Type: application/json" \
  -d '{"subscriber_id":"will","topic":"jam_session/jam_001"}'
```

This subscription internally creates:

```text
event_type = jam_member_joined
```

The `jam_member_joined` event is propagated through Gossip. Check the broker logs
for:

```text
PUBLICATION RECEIVED
Event         : jam_member_joined
Member        : will
```

Check current activity:

```bash
curl -s http://127.0.0.1:8103/activity | python3 -m json.tool
```

Angela and Will should show the same current Jam track and `jam_001` while they are
active members.

### Step 8: Demonstrate Jam Track Synchronization

Will adds a track:

```bash
curl -X POST http://127.0.0.1:8102/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic":"jam_session/jam_001",
    "message":{
      "event_type":"jam_track_added",
      "jam_id":"jam_001",
      "track_name":"Dracula",
      "artist":"Tame Impala",
      "album":"Deadbeat",
      "added_by":"will"
    },
    "origin":"will"
  }'
```

Check User Activity:

```bash
curl -s http://127.0.0.1:8103/activity | python3 -m json.tool
```

All active Jam members should show `Dracula` as their current track.

### Step 9: Demonstrate Jam Member Leave

Will leaves the Jam:

```bash
curl -X POST http://127.0.0.1:8102/unsubscribe \
  -H "Content-Type: application/json" \
  -d '{"subscriber_id":"will","topic":"jam_session/jam_001"}'
```

This unsubscribe request internally creates:

```text
event_type = jam_member_left
```

The `jam_member_left` event is propagated through Gossip. Check the broker logs for:

```text
PUBLICATION RECEIVED
Event         : jam_member_left
Member        : will
```

Check activity again:

```bash
curl -s http://127.0.0.1:8103/activity | python3 -m json.tool
```

Will keeps the last played track but is no longer associated with the Jam. If Will
was the only non-host member, the Jam closes and the host also keeps the last track
without a Jam association.

## Failure and Recovery Tests

The following tests demonstrate fault tolerance and leader election. Wait longer
than the heartbeat timeout after stopping a broker before checking `/health`.

### Failure Test 1: Non-Leader Broker Failure

For Compose, stop Broker B from the repository root:

```bash
docker compose stop broker-b
```

For local Python brokers, press Ctrl+C in Broker B's terminal.

After the timeout, check Broker A:

```bash
curl http://127.0.0.1:8101/health
```

Broker B should be reported unavailable while C remains leader.

To verify the remaining brokers still deliver publications, subscribe Will through
Broker C:

```bash
curl -X POST http://127.0.0.1:8103/subscribe \
  -H "Content-Type: application/json" \
  -d '{"subscriber_id":"will","topic":"activity/angela"}'
```

Publish through Broker A:

```bash
curl -X POST http://127.0.0.1:8101/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic":"activity/angela",
    "message":{
      "event_type":"track_started",
      "track_name":"Shelter",
      "artist":"Porter Robinson & Madeon",
      "album":"Shelter"
    },
    "origin":"angela"
  }'
```

Retrieve the publication through Broker C:

```bash
curl -s http://127.0.0.1:8103/messages/will | python3 -m json.tool
```

The remaining brokers should continue to propagate and deliver the publication.

### Failure Test 2: Leader Broker Failure and Bully Election

For Compose, bring Broker B back first:

```bash
docker compose start broker-b
```

Check Broker A's `/health` until B is reported alive, then stop Broker C:

```bash
docker compose stop broker-c
```

For local Python brokers, rerun B's startup command and wait for it to be
reported alive, then press Ctrl+C in C's terminal.

After the timeout, check:

```bash
curl http://127.0.0.1:8101/health
curl http://127.0.0.1:8102/health
```

C should be reported unavailable and B should become leader.

The broker logs should show events such as:

```text
LEADER FAILURE DETECTED
ELECTION STARTED
ELECTION RESPONSE
BECAME LEADER
NEW LEADER
```

To verify the surviving brokers still deliver publications, subscribe Will through
Broker B:

```bash
curl -X POST http://127.0.0.1:8102/subscribe \
  -H "Content-Type: application/json" \
  -d '{"subscriber_id":"will","topic":"activity/angela"}'
```

Publish through Broker A:

```bash
curl -X POST http://127.0.0.1:8101/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic":"activity/angela",
    "message":{
      "event_type":"track_started",
      "track_name":"Something Comforting",
      "artist":"Porter Robinson",
      "album":"Nurture"
    },
    "origin":"angela"
  }'
```

Retrieve the publication through Broker B:

```bash
curl -s http://127.0.0.1:8102/messages/will | python3 -m json.tool
```

The remaining brokers should continue accepting publications and subscriptions.

### Failure Test 3: Broker Recovery

For Compose, bring Broker C back:

```bash
docker compose start broker-c
```

For local Python brokers, run this from the `app` directory:

```bash
BROKER_ID=C python3 -m uvicorn main:app --host 127.0.0.1 --port 8103
```

After heartbeat communication resumes, check:

```bash
curl http://127.0.0.1:8101/health
curl http://127.0.0.1:8102/health
curl http://127.0.0.1:8103/health
```

The other brokers should report C as available again. Because C has the highest
priority, leadership should return to C.

The broker logs should show:

```text
BROKER RECOVERED
NEW LEADER
```

### Durable Broker Recovery

Each broker stores its subscriptions, publication log, and unread deliveries in
SQLite. Compose gives each broker a separate named volume at `/var/lib/pubsub`.
`docker compose down` preserves these volumes. `docker compose down -v` deletes
them. Local Python brokers use `~/.pubsub` by default. Set `BROKER_DATA_DIR` to
use a different directory.

Gossip forwards new publications immediately. In parallel, brokers periodically
ask every configured peer for missing publications. Each request advertises the
highest consecutive sequence stored for each origin broker. Peers send up to
64 publications per origin per response, and subsequent rounds catch up the
rest. The original message ID prevents a replay from creating another inbox
entry. Each broker assigns sequence numbers using its own SQLite log.

To verify recovery, subscribe a test subscriber to a topic on C. Stop C with
`docker compose stop broker-c`, publish to that topic on A, then bring C back
with `docker compose start broker-c`. Poll that subscriber's inbox on C without
resubscribing. Compare the returned message ID with A's publish response. Read
again before acknowledging and verify that you get the same ID. Acknowledge it,
then check after another sync round that it does not reappear. The same test can
be run with a temporary Compose network disconnect while C stays running.

The broker offers **at-least-once delivery** for messages that reach a subscriber's
durable inbox. Readers can see a message multiple times, so clients should
deduplicate by `message_id` and acknowledge only after processing succeeds.
Unsubscribing stops future matches and leaves already queued messages pending.
Subscriptions are matched when a broker first processes a publication, including
during catch-up. A successful publish commits one local copy before gossip, so
recovery depends on a broker retaining the publication. The log currently has no
automatic retention limit.

Run the recovery regression tests from the repository root:

```bash
PYTHONPATH=app python3 -m unittest discover -s tests
```

## Performance Benchmark

For Compose, use the benchmark commands in [Docker Compose Deployment](#docker-compose-deployment).
Compose disables Uvicorn access logs and defaults to `PRETTY_LOGS: "0"`. If you
enabled detailed logs for the demo, restore that setting and apply it with
`docker compose up -d` before benchmarking.

For local Python performance tests, start the three brokers with detailed
broker logs and Uvicorn access logs disabled:

**Broker C**

```bash
PRETTY_LOGS=0 BROKER_ID=C python3 -m uvicorn main:app \
  --host 127.0.0.1 --port 8103 --no-access-log
```

**Broker B**

```bash
PRETTY_LOGS=0 BROKER_ID=B python3 -m uvicorn main:app \
  --host 127.0.0.1 --port 8102 --no-access-log
```

**Broker A**

```bash
PRETTY_LOGS=0 BROKER_ID=A python3 -m uvicorn main:app \
  --host 127.0.0.1 --port 8101 --no-access-log
```

Run the benchmark from the `app` directory:

```bash
python3 benchmark.py 100 A C 1
python3 benchmark.py 500 A C 10
python3 benchmark.py 500 A C 100
```

The arguments are:

```text
benchmark.py <message_count> <publisher_broker> <subscriber_broker> <concurrency>
```

The sequential test measures end-to-end publish-to-delivery latency. Concurrent
tests measure HTTP publish request latency while delivery is checked separately.

## Division of Work

### William Wenger

Responsibilities:
- Scope of Project
- Report

Implementation:
TBA

### Angela Yang

Responsibilities:
- Scope of Project
- Report

Implementation:
TBA