# Distributed Publish/Subscribe System for Spotify-Style Activity

**William Wenger and Angela Yang**

## Project Files

```text
Publish-Subscibe-System/
    README.md
    COMMANDS.txt
    servers.json
    .gitignore
    app/
        main.py
        models.py
        broker.py
        database.py
        accounts.py
        music.py
        commands.py
        client.py
        benchmark.py
```

The `data/` and `state/` directories are created locally at runtime. `data/`
contains the SQLite application database, while `state/` contains broker snapshot
files used for restart recovery. Both directories should remain excluded from Git.

## Dependencies and Setup Instructions

The project requires Python 3, curl for manual testing, and the FastAPI, Uvicorn,
and Pydantic Python packages. Linux or WSL can be used. SQLite is provided through
Python's standard library and does not require a separate installation.

No separate compilation step is required because the project runs directly with
Python 3.

Install the required Python packages using:

```bash
python3 -m pip install fastapi uvicorn pydantic
```

Make sure `servers.json` is in the project root and the Python source files are
inside the `app` directory.

The final tested security configuration uses:

```bash
export PUBSUB_API_KEY=test-key
export PUBSUB_PEER_SECRET=test-secret
```

`PUBSUB_API_KEY` protects client-facing application endpoints. The command-line
client reads this value when it starts.

`PUBSUB_PEER_SECRET` is shared by the brokers and is used to authenticate
broker-to-broker messages with HMAC-SHA256. HMAC provides message authentication
and integrity, but it does not encrypt HTTP or TCP traffic.

The brokers use the following settings from `servers.json`:

| Broker | Address | HTTP Port | Peer TCP Port | Priority |
|---|---|---:|---:|---:|
| A | 127.0.0.1 | 8101 | 9101 | 1 |
| B | 127.0.0.1 | 8102 | 9102 | 2 |
| C | 127.0.0.1 | 8103 | 9103 | 3 |

The implementation also supports configurable Gossip fanout, heartbeat timing,
bounded subscriber queues, peer-send retries, and periodic broker-state snapshots.
The default Gossip fanout is 1 and the default maximum subscriber queue size is
1000 messages.

## Broker Startup Commands

Open three terminals in the `app` directory and start the brokers using:

**Broker C**

```bash
PRETTY_LOGS=1 \
PUBSUB_API_KEY=test-key \
PUBSUB_PEER_SECRET=test-secret \
BROKER_ID=C python3 -m uvicorn main:app \
  --host 127.0.0.1 --port 8103 --no-access-log
```

**Broker B**

```bash
PRETTY_LOGS=1 \
PUBSUB_API_KEY=test-key \
PUBSUB_PEER_SECRET=test-secret \
BROKER_ID=B python3 -m uvicorn main:app \
  --host 127.0.0.1 --port 8102 --no-access-log
```

**Broker A**

```bash
PRETTY_LOGS=1 \
PUBSUB_API_KEY=test-key \
PUBSUB_PEER_SECRET=test-secret \
BROKER_ID=A python3 -m uvicorn main:app \
  --host 127.0.0.1 --port 8101 --no-access-log
```

Starting C, B, and A in this order reduces temporary leader changes during startup.
Each broker starts its HTTP server, peer TCP listener, heartbeat failure detection,
leader election system, periodic state persistence, and recovery synchronization.

Under normal operation, C should become leader because it has the highest priority.

Use Ctrl+C in each broker terminal to stop the processes.

## User Command Reference

The command-line client supports account, music, playlist, album, social, artist,
and Jam operations. A complete list of commands with short descriptions is provided
in `COMMANDS.txt`.

Enter `HELP` in the client to display the commands available during a session.

## Testing Instructions

Start all three brokers first, then use another terminal for the following commands.
Commands are shown for Linux or WSL.

The `/health` endpoint remains public. The other protected HTTP examples include
the configured API key:

```text
X-API-Key: test-key
```

Run Steps 1 through 11 in order when demonstrating the full application because
later Jam tests use activity created in earlier steps.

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
  -H "X-API-Key: test-key" \
  -H "Content-Type: application/json" \
  -d '{"subscriber_id":"will","topic":"activity/angela"}'
```

Publish Angela's activity through Broker A:

```bash
curl -X POST http://127.0.0.1:8101/publish \
  -H "X-API-Key: test-key" \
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
curl -s http://127.0.0.1:8103/messages/will \
  -H "X-API-Key: test-key" | python3 -m json.tool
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
  -H "X-API-Key: test-key" \
  -H "Content-Type: application/json" \
  -d '{"subscriber_id":"will","topic":"artist/porter_robinson"}'
```

Publish a new release:

```bash
curl -X POST http://127.0.0.1:8101/publish \
  -H "X-API-Key: test-key" \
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
curl -s http://127.0.0.1:8103/messages/will \
  -H "X-API-Key: test-key" | python3 -m json.tool
```

Will should receive the `new_release` event through the distributed Pub/Sub system.

### Step 6: Demonstrate Jam Invitation

Subscribe Will to Jam invitations:

```bash
curl -X POST http://127.0.0.1:8102/subscribe \
  -H "X-API-Key: test-key" \
  -H "Content-Type: application/json" \
  -d '{"subscriber_id":"will","topic":"jam/will"}'
```

Angela sends a Jam invitation:

```bash
curl -X POST http://127.0.0.1:8101/publish \
  -H "X-API-Key: test-key" \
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
curl -s http://127.0.0.1:8102/messages/will \
  -H "X-API-Key: test-key" | python3 -m json.tool
```

Will should receive a `jam_invite` event for `jam_001`.

### Step 7: Demonstrate Jam Member Join

Will accepts the Jam by subscribing to its session topic:

```bash
curl -X POST http://127.0.0.1:8102/subscribe \
  -H "X-API-Key: test-key" \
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
curl -s http://127.0.0.1:8103/activity \
  -H "X-API-Key: test-key" | python3 -m json.tool
```

Angela and Will should show the same current Jam track and `jam_001` while they are
active members.

### Step 8: Demonstrate Jam Track Synchronization

Will adds a track:

```bash
curl -X POST http://127.0.0.1:8102/publish \
  -H "X-API-Key: test-key" \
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
curl -s http://127.0.0.1:8103/activity \
  -H "X-API-Key: test-key" | python3 -m json.tool
```

All active Jam members should show `Dracula` as their current track.

### Step 9: Demonstrate Jam Member Leave

Will leaves the Jam:

```bash
curl -X POST http://127.0.0.1:8102/unsubscribe \
  -H "X-API-Key: test-key" \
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
curl -s http://127.0.0.1:8103/activity \
  -H "X-API-Key: test-key" | python3 -m json.tool
```

Will keeps the last played track but is no longer associated with the Jam.

### Step 10: Demonstrate the Command-Line Application

Open an authentication terminal for the contact used by Will. For example:

```bash
PUBSUB_API_KEY=test-key python3 client.py --auth-terminal will@test.local
```

Open another terminal and start the normal client:

```bash
PUBSUB_API_KEY=test-key python3 client.py
```

If the account does not already exist, use:

```text
SIGN UP
```

Complete the account prompts and enter `ACCEPT` in the authentication terminal.

Then use:

```text
LOGIN
```

Approve the login in the authentication terminal and enter the generated
six-character 2FA code in the normal client.

After login, the following commands demonstrate persistent social and music data:

```text
FOLLOWING
MY PLAYLISTS
ALBUMS
TRACKS angela
FEED
```

The client also supports playlist, album, artist, following, User Activity, and Jam
commands. If its current broker becomes unavailable, it automatically attempts
another configured broker from `servers.json`.

### Step 11: Demonstrate Security, Persistence, and Metrics

Verify that a protected endpoint rejects a request without the API key:

```bash
curl -i http://127.0.0.1:8101/activity
```

The response should return HTTP 401.

The same request should succeed with the API key:

```bash
curl -s http://127.0.0.1:8101/activity \
  -H "X-API-Key: test-key" | python3 -m json.tool
```

Check broker metrics:

```bash
curl -s http://127.0.0.1:8101/metrics \
  -H "X-API-Key: test-key" | python3 -m json.tool
```

The metrics include the state version, queue depths, dropped-message count,
configured maximum queue size, Gossip fanout, and peer-send retry count.

Stop all three brokers with Ctrl+C and restart them using the normal startup
commands. Do not delete the `data/` or `state/` directories.

Account, social, playlist, album, and other SQLite data should remain available.
Each broker also loads its local JSON snapshot and can synchronize replicated
application state from another broker during recovery.

When `PUBSUB_PEER_SECRET` is enabled, broker TCP messages are authenticated with
HMAC-SHA256. A message without a valid authentication value is rejected before its
distributed contents are processed.

## Failure and Recovery Tests

The following tests demonstrate fault tolerance, client availability, state
recovery, and leader election. Wait longer than the heartbeat timeout after stopping
a broker before checking `/health`.

### Failure Test 1: Non-Leader Broker Failure

Stop Broker B using Ctrl+C in its terminal.

After the timeout, check Broker A:

```bash
curl http://127.0.0.1:8101/health
```

Broker B should be reported unavailable while C remains leader.

To verify the remaining brokers still deliver publications, subscribe Will through
Broker C:

```bash
curl -X POST http://127.0.0.1:8103/subscribe \
  -H "X-API-Key: test-key" \
  -H "Content-Type: application/json" \
  -d '{"subscriber_id":"will","topic":"activity/angela"}'
```

Publish through Broker A:

```bash
curl -X POST http://127.0.0.1:8101/publish \
  -H "X-API-Key: test-key" \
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
curl -s http://127.0.0.1:8103/messages/will \
  -H "X-API-Key: test-key" | python3 -m json.tool
```

The remaining brokers should continue to propagate and deliver the publication.

### Failure Test 2: Leader Broker Failure and Bully Election

Restart Broker B if needed, then stop Broker C.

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

The command-line client should also continue operating by attempting another
configured broker without requiring the user to manually change ports.

To verify the surviving brokers still deliver publications, subscribe Will through
Broker B:

```bash
curl -X POST http://127.0.0.1:8102/subscribe \
  -H "X-API-Key: test-key" \
  -H "Content-Type: application/json" \
  -d '{"subscriber_id":"will","topic":"activity/angela"}'
```

Publish through Broker A:

```bash
curl -X POST http://127.0.0.1:8101/publish \
  -H "X-API-Key: test-key" \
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
curl -s http://127.0.0.1:8102/messages/will \
  -H "X-API-Key: test-key" | python3 -m json.tool
```

The remaining brokers should continue accepting publications and subscriptions.

### Failure Test 3: Broker Recovery

Restart Broker C:

```bash
PRETTY_LOGS=1 \
PUBSUB_API_KEY=test-key \
PUBSUB_PEER_SECRET=test-secret \
BROKER_ID=C python3 -m uvicorn main:app \
  --host 127.0.0.1 --port 8103 --no-access-log
```

After heartbeat communication resumes, check:

```bash
curl http://127.0.0.1:8101/health
curl http://127.0.0.1:8102/health
curl http://127.0.0.1:8103/health
```

The other brokers should report C as available again. Because C has the highest
priority, leadership should return to C.

The broker logs should show events such as:

```text
BROKER RECOVERED
STATE SYNCHRONIZED
NEW LEADER
```

Broker snapshots are periodically written to the `state/` directory. A restarted
broker loads its local snapshot and can request replicated application state from
another broker. Another broker's local subscriptions and subscriber queues are not
copied during recovery.

## Performance Benchmark

For performance testing, restart the three brokers with readable broker logs and
Uvicorn access logs disabled:

**Broker C**

```bash
PRETTY_LOGS=0 \
PUBSUB_API_KEY=test-key \
PUBSUB_PEER_SECRET=test-secret \
BROKER_ID=C python3 -m uvicorn main:app \
  --host 127.0.0.1 --port 8103 --no-access-log
```

**Broker B**

```bash
PRETTY_LOGS=0 \
PUBSUB_API_KEY=test-key \
PUBSUB_PEER_SECRET=test-secret \
BROKER_ID=B python3 -m uvicorn main:app \
  --host 127.0.0.1 --port 8102 --no-access-log
```

**Broker A**

```bash
PRETTY_LOGS=0 \
PUBSUB_API_KEY=test-key \
PUBSUB_PEER_SECRET=test-secret \
BROKER_ID=A python3 -m uvicorn main:app \
  --host 127.0.0.1 --port 8101 --no-access-log
```

Export the API key in the benchmark terminal:

```bash
export PUBSUB_API_KEY=test-key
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

The benchmark uses synthetic User Activity for Angela during the test. Before
running, it saves Angela's current activity and restores that activity after the
timed benchmark completes. The benchmark does not run while Angela is in an active
Jam.

The final secured and persistent system produced:

```text
MESSAGES    CONCURRENCY    DELIVERY RATE    THROUGHPUT       AVERAGE LATENCY
100         1              100.00%          264.20 msg/sec   3.78 ms end-to-end
500         10             100.00%          442.69 msg/sec   21.97 ms HTTP publish
500         100            100.00%          442.40 msg/sec   201.62 ms HTTP publish
```

All 1100 requested publications were delivered with zero benchmark failures.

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
