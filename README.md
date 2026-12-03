# Distributed Publish/Subscribe System for Spotify-Style Activity

**William Wenger and Angela Yang**

## Project Files

```text
Publish-Subscribe-System/
    README.md
    Dockerfile
    compose.yaml
    requirements.txt
    scripts/generate_tls.py
    COMMANDS.txt
    servers.json
    .gitignore
    app/
        main.py
        models.py
        broker.py
        broker_store.py
        server_config.py
        tls.py
        database.py
        accounts.py
        music.py
        commands.py
        client.py
        benchmark.py
        compose_benchmark.py
```

## Docker Compose

From the project root, generate development certificates with OpenSSL on the
first run, set shared credentials, and start the brokers. Reuse the existing
`certs/` directory on subsequent starts.

```bash
python3 scripts/generate_tls.py
export PUBSUB_CA_FILE="$PWD/certs/ca.crt"
export PUBSUB_HTTP_SCHEME=https
export PUBSUB_API_KEY=replace-with-a-client-key
export PUBSUB_PEER_SECRET=replace-with-a-peer-secret
export PRETTY_LOGS=1
docker compose up --build -d --wait
curl --cacert "$PUBSUB_CA_FILE" https://127.0.0.1:8101/health
```

Compose runs three containers on a private bridge network. The host's HTTPS ports
are 8101, 8102, and 8103, bound to loopback. The CLI and both benchmarks verify
HTTPS using the configured CA. The CLI can run from the project root with
`python3 app/client.py`.

`servers.json` contains both address profiles. The Docker image selects
`compose` via `PUBSUB_NETWORK`. The CLI and benchmarks use the host-facing
address settings. To override a published host port, set
`PUBSUB_A_PORT`, `PUBSUB_B_PORT`, or `PUBSUB_C_PORT` before launching Compose
and use the same value in the client or benchmark shell.

Broker traffic uses mutual TLS on the Compose network. The dialing broker verifies
the destination's DNS identity, and the receiver checks that the sender field
matches the DNS SAN in the connecting broker's certificate. Each container mounts
only its own certificate and private key plus the public CA certificate, read-only.
The generator keeps the CA signing key on the host. For a different certificate
directory, set `PUBSUB_CERT_DIR` for Compose and point `PUBSUB_CA_FILE` at its CA
certificate for host clients. Replace the development certificates with certificates
issued for your deployment. Peer certificates need both server and client
authentication usage and the DNS identities `broker-a`, `broker-b`, and
`broker-c`. HTTPS clients must connect to a name or IP covered by the certificate.

Each broker has a named volume mounted at `/var/lib/pubsub`
and writes its own `broker_<ID>.sqlite3` there. Each container also has its
own `accounts.db`. Accounts and playlists are local to the container's volume, so
application login and playlist state do not follow a client to another broker.
TLS covers connections in transit, while the SQLite volumes use ordinary
filesystem storage.

See [Performance Benchmark](#performance-benchmark) for the Compose commands.

The load run reports mean and p95 publish-to-poll latency, delivered messages per
second, delivery rate, and broker-to-broker payload bytes by message type. It
reports both load-window traffic and cumulative traffic through journal
convergence. The byte counts include peer control messages and exclude TCP/IP
headers. The optional recovery run stops C, publishes through A while C is down,
restarts C, and times receipt of the missed publication. Run it on a test cluster.
Use `--project` for a named Compose project. `docker compose down` preserves
the broker volumes.

### Publication Recovery

Brokers commit publications and matching pending deliveries in the same SQLite
transaction. Each publication has a broker of origin and a per-origin sequence
number. Gossip and direct topic routing carry live updates. Brokers ask reachable
peers for batches beyond their last contiguous sequence for each origin every
two seconds by default (`PUBSUB_REPLAY_INTERVAL`). A missing earlier entry prevents the cursor from
skipping the gap. SQLite rejects duplicate journal entries, including after
restart. Replay can recover a publication after its live forwarding deadline.

Peers synchronize the full journal, including releases that were routed only to
interested brokers during live delivery. Replay checks current local subscriptions.
The journal has no automatic retention policy, so provision disk space for its
growth. The existing polling API removes pending messages when read, and the
configured queue cap still drops the oldest pending message on overflow.
Lost volumes and exactly-once client delivery are outside this recovery model.

### Routing and Broker Settings

The implementation also supports configurable Gossip fanout, heartbeat timing,
bounded subscriber queues, peer-send retries, and periodic publication replay.
The default Gossip fanout is 1 and the default maximum subscriber queue size is
1000 messages.

In the configured full mesh, new-release publications go directly to brokers
with subscribers for the topic. Brokers advertise the first local subscription and
the last removal, then refresh their topic lists in heartbeats. A reachable peer
with unknown or stale interests also receives the publication. Track activity and
Jam events continue to use gossip because every broker maintains that application
state, including brokers without local subscribers.

`PUBLICATION_TTL` sets the forwarding lifetime in seconds (default 60).
`MAX_SEEN_MESSAGES` limits the per-broker duplicate cache (default 50,000).
The deadline travels with the publication and does not expire messages already
in subscriber queues. Use synchronized broker clocks and upgrade all brokers
together for the current publication and replay protocol. Once the cache fills,
the oldest entry is evicted. SQLite still rejects duplicate journal entries.
Check `seen_cache_size` and `seen_cache_evictions` in `/metrics`.

### Testing Instructions

Start the TLS-enabled Docker Compose cluster above. Run the commands below from the
project root with the same `PUBSUB_CA_FILE` and `PUBSUB_API_KEY` values in every
test terminal. The examples use the default host ports.

If you opened a new terminal and used the default certificate directory, set
the CA path from the project root:

```bash
export PUBSUB_CA_FILE="$PWD/certs/ca.crt"
```

For the log-based steps, keep `PRETTY_LOGS=1` in the Compose environment and
follow the broker logs in a separate terminal:

```bash
docker compose logs --follow broker-a broker-b broker-c
```

The `/health` endpoint is public. The remaining endpoints in these examples
require the configured API key.

Run Steps 1 through 11 in order when demonstrating the full application because
later Jam tests use activity created in earlier steps.

#### Step 1: Verify Broker Health and Leader

```bash
curl --cacert "$PUBSUB_CA_FILE" https://127.0.0.1:8101/health
curl --cacert "$PUBSUB_CA_FILE" https://127.0.0.1:8102/health
curl --cacert "$PUBSUB_CA_FILE" https://127.0.0.1:8103/health
```

All three brokers should return status `"ok"`. Under normal operation, C should be
reported as leader.

#### Step 2: Demonstrate User Activity Subscriptions

Subscribe Will to Angela's activity through Broker C:

```bash
curl --cacert "$PUBSUB_CA_FILE" -X POST https://127.0.0.1:8103/subscribe \
  -H "X-API-Key: $PUBSUB_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"subscriber_id":"will","topic":"activity/angela"}'
```

Publish Angela's activity through Broker A:

```bash
curl --cacert "$PUBSUB_CA_FILE" -X POST https://127.0.0.1:8101/publish \
  -H "X-API-Key: $PUBSUB_API_KEY" \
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
curl --cacert "$PUBSUB_CA_FILE" -s https://127.0.0.1:8103/messages/will \
  -H "X-API-Key: $PUBSUB_API_KEY" | python3 -m json.tool
```

Will should receive the activity publication even though the publish request entered
the system through a different broker.

#### Step 3: Demonstrate Gossip and Duplicate Suppression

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
DUPLICATE OR INVALID PUBLICATION IGNORED
```

This demonstrates Gossip propagation and duplicate suppression.

#### Step 4: Demonstrate Lamport Logical Timestamps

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

#### Step 5: Demonstrate Artist Subscription

Subscribe Will to an artist topic:

```bash
curl --cacert "$PUBSUB_CA_FILE" -X POST https://127.0.0.1:8103/subscribe \
  -H "X-API-Key: $PUBSUB_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"subscriber_id":"will","topic":"artist/porter_robinson"}'
```

Publish a new release:

```bash
curl --cacert "$PUBSUB_CA_FILE" -X POST https://127.0.0.1:8101/publish \
  -H "X-API-Key: $PUBSUB_API_KEY" \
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
curl --cacert "$PUBSUB_CA_FILE" -s https://127.0.0.1:8103/messages/will \
  -H "X-API-Key: $PUBSUB_API_KEY" | python3 -m json.tool
```

Will should receive the `new_release` event through the distributed Pub/Sub system.

#### Step 6: Demonstrate Jam Invitation

Subscribe Will to Jam invitations:

```bash
curl --cacert "$PUBSUB_CA_FILE" -X POST https://127.0.0.1:8102/subscribe \
  -H "X-API-Key: $PUBSUB_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"subscriber_id":"will","topic":"jam/will"}'
```

Angela sends a Jam invitation:

```bash
curl --cacert "$PUBSUB_CA_FILE" -X POST https://127.0.0.1:8101/publish \
  -H "X-API-Key: $PUBSUB_API_KEY" \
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
curl --cacert "$PUBSUB_CA_FILE" -s https://127.0.0.1:8102/messages/will \
  -H "X-API-Key: $PUBSUB_API_KEY" | python3 -m json.tool
```

Will should receive a `jam_invite` event for `jam_001`.

#### Step 7: Demonstrate Jam Member Join

Will accepts the Jam by subscribing to its session topic:

```bash
curl --cacert "$PUBSUB_CA_FILE" -X POST https://127.0.0.1:8102/subscribe \
  -H "X-API-Key: $PUBSUB_API_KEY" \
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
curl --cacert "$PUBSUB_CA_FILE" -s https://127.0.0.1:8103/activity \
  -H "X-API-Key: $PUBSUB_API_KEY" | python3 -m json.tool
```

Angela and Will should show the same current Jam track and `jam_001` while they are
active members.

#### Step 8: Demonstrate Jam Track Synchronization

Will adds a track:

```bash
curl --cacert "$PUBSUB_CA_FILE" -X POST https://127.0.0.1:8102/publish \
  -H "X-API-Key: $PUBSUB_API_KEY" \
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
curl --cacert "$PUBSUB_CA_FILE" -s https://127.0.0.1:8103/activity \
  -H "X-API-Key: $PUBSUB_API_KEY" | python3 -m json.tool
```

All active Jam members should show `Dracula` as their current track.

#### Step 9: Demonstrate Jam Member Leave

Will leaves the Jam:

```bash
curl --cacert "$PUBSUB_CA_FILE" -X POST https://127.0.0.1:8102/unsubscribe \
  -H "X-API-Key: $PUBSUB_API_KEY" \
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
curl --cacert "$PUBSUB_CA_FILE" -s https://127.0.0.1:8103/activity \
  -H "X-API-Key: $PUBSUB_API_KEY" | python3 -m json.tool
```

Will keeps the last played track but is no longer associated with the Jam.

#### Step 10: Demonstrate the Command-Line Application

Open an authentication terminal for Will. Use the same broker in both terminals because authentication requests and accounts are broker-local:

```bash
CLIENT_BROKER=A PUBSUB_HTTP_SCHEME=https python3 app/client.py --auth-terminal will@test.local
```

Open another terminal and start the normal client:

```bash
CLIENT_BROKER=A PUBSUB_HTTP_SCHEME=https python3 app/client.py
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
another configured broker from `servers.json`. In Compose, accounts and sessions remain local to the original broker.

#### Step 11: Demonstrate Security, Persistence, and Metrics

Verify that a protected endpoint rejects a request without the API key:

```bash
curl --cacert "$PUBSUB_CA_FILE" -i https://127.0.0.1:8101/activity
```

The response should return HTTP 401.

The same request should succeed with the API key:

```bash
curl --cacert "$PUBSUB_CA_FILE" -s https://127.0.0.1:8101/activity \
  -H "X-API-Key: $PUBSUB_API_KEY" | python3 -m json.tool
```

Check broker metrics:

```bash
curl --cacert "$PUBSUB_CA_FILE" -s https://127.0.0.1:8101/metrics \
  -H "X-API-Key: $PUBSUB_API_KEY" | python3 -m json.tool
```

The metrics include the state version, queue depths, dropped-message count,
configured queue limit, gossip fanout, peer-send retries, replay positions, and
peer payload bytes by message type.

Stop and start all three containers with their existing named volumes:

```bash
docker compose stop
docker compose up -d --wait
```

Account, social, playlist, album, and other SQLite data should remain available.
Each broker restores local subscriptions and pending deliveries from SQLite and can
synchronize application state and missed publications from peers during recovery.

When `PUBSUB_PEER_SECRET` is enabled, broker TCP messages are authenticated with
HMAC-SHA256. A message without a valid authentication value is rejected before its
distributed contents are processed.

### Failure and Recovery Tests

The following tests demonstrate fault tolerance, client availability, state
recovery, and leader election. Wait longer than the heartbeat timeout after stopping
a broker before checking `/health`.

#### Failure Test 1: Non-Leader Broker Failure

Stop Broker B:

```bash
docker compose stop broker-b
```

After the timeout, check Broker A:

```bash
curl --cacert "$PUBSUB_CA_FILE" https://127.0.0.1:8101/health
```

Broker B should be reported unavailable while C remains leader.

To verify the remaining brokers still deliver publications, subscribe Will through
Broker C:

```bash
curl --cacert "$PUBSUB_CA_FILE" -X POST https://127.0.0.1:8103/subscribe \
  -H "X-API-Key: $PUBSUB_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"subscriber_id":"will","topic":"activity/angela"}'
```

Publish through Broker A:

```bash
curl --cacert "$PUBSUB_CA_FILE" -X POST https://127.0.0.1:8101/publish \
  -H "X-API-Key: $PUBSUB_API_KEY" \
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
curl --cacert "$PUBSUB_CA_FILE" -s https://127.0.0.1:8103/messages/will \
  -H "X-API-Key: $PUBSUB_API_KEY" | python3 -m json.tool
```

The remaining brokers should continue to propagate and deliver the publication.

#### Failure Test 2: Leader Broker Failure and Bully Election

Start Broker B again, then stop Broker C:

```bash
docker compose up -d --wait --no-deps broker-b
docker compose stop broker-c
```

After the timeout, check:

```bash
curl --cacert "$PUBSUB_CA_FILE" https://127.0.0.1:8101/health
curl --cacert "$PUBSUB_CA_FILE" https://127.0.0.1:8102/health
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
configured broker without requiring a port change. An account session on the
stopped broker stays with that broker.

To verify the surviving brokers still deliver publications, subscribe Will through
Broker B:

```bash
curl --cacert "$PUBSUB_CA_FILE" -X POST https://127.0.0.1:8102/subscribe \
  -H "X-API-Key: $PUBSUB_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"subscriber_id":"will","topic":"activity/angela"}'
```

Publish through Broker A:

```bash
curl --cacert "$PUBSUB_CA_FILE" -X POST https://127.0.0.1:8101/publish \
  -H "X-API-Key: $PUBSUB_API_KEY" \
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
curl --cacert "$PUBSUB_CA_FILE" -s https://127.0.0.1:8102/messages/will \
  -H "X-API-Key: $PUBSUB_API_KEY" | python3 -m json.tool
```

The remaining brokers should continue accepting publications and subscriptions.

#### Failure Test 3: Broker Recovery

Start Broker C with its existing volume:

```bash
docker compose up -d --wait --no-deps broker-c
```

After heartbeat communication resumes, check:

```bash
curl --cacert "$PUBSUB_CA_FILE" https://127.0.0.1:8101/health
curl --cacert "$PUBSUB_CA_FILE" https://127.0.0.1:8102/health
curl --cacert "$PUBSUB_CA_FILE" https://127.0.0.1:8103/health
```

The other brokers should report C as available again. Because C has the highest
priority, leadership should return to C.

The broker logs should show events such as:

```text
BROKER RECOVERED
STATE SYNCHRONIZED
NEW LEADER
```

A restarted broker loads subscriptions and pending deliveries from its own SQLite
database. It requests missing publications from peers and delivers the ones that
match its local subscriptions. Subscription state and pending queues stay on their
original broker.

To verify replay of an update published while C was down, use the
`--recovery` run in [Performance Benchmark](#performance-benchmark). Its output
includes whether the outage publication was delivered and how long replay took.

### Performance Benchmark

For the TLS-enabled Compose cluster, turn off verbose broker logs and run the
benchmark from the project root. Keep the API key, peer secret, and CA settings
from the Compose setup in the same shell.

```bash
PRETTY_LOGS=0 docker compose up -d --wait
python3 app/compose_benchmark.py --messages 100 --concurrency 10
python3 app/compose_benchmark.py --messages 500 --concurrency 25 --recovery
```

## User Command Reference

The command-line client supports account, music, playlist, album, social, artist,
and Jam operations. A complete list of commands with short descriptions is provided
in `COMMANDS.txt`.

Enter `HELP` in the client to display the commands available during a session.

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

## Native Python

Run this setup for local development over plaintext HTTP on loopback.

With native Python startup, `data/accounts.db` holds application data and
`state/broker_<ID>.sqlite3` holds each broker's subscriptions, publication journal,
and pending deliveries. The broker imports subscriptions and pending messages
from a legacy JSON snapshot once when it initializes an empty SQLite database.

### Dependencies

The project requires Python 3, curl for manual testing, and the FastAPI, Uvicorn,
and Pydantic Python packages. Linux or WSL can be used. SQLite is provided through
Python's standard library and does not require a separate installation.

No separate compilation step is required because the project runs directly with
Python 3.

Install the required Python packages using:

```bash
python3 -m pip install -r requirements.txt
```

Make sure `servers.json` is in the project root and the Python source files are
inside the `app` directory.

For the native loopback examples, set these development credentials:

```bash
export PUBSUB_API_KEY=test-key
export PUBSUB_PEER_SECRET=test-secret
```

`PUBSUB_API_KEY` protects client-facing application endpoints. The command-line
client reads this value when it starts.

`PUBSUB_PEER_SECRET` is shared by the brokers and provides message authentication
and integrity with HMAC-SHA256.

The brokers use the following settings from `servers.json`:

| Broker | Address | HTTP Port | Peer TCP Port | Priority |
|---|---|---:|---:|---:|
| A | 127.0.0.1 | 8101 | 9101 | 1 |
| B | 127.0.0.1 | 8102 | 9102 | 2 |
| C | 127.0.0.1 | 8103 | 9103 | 3 |

### Native Broker Startup Commands

Open three terminals in the project root, the directory containing `servers.json`. Use `--app-dir app` to tell Uvicorn where to find `main.py`.

**Broker C**

```bash
PRETTY_LOGS=1 \
PUBSUB_API_KEY=test-key \
PUBSUB_PEER_SECRET=test-secret \
BROKER_ID=C python3 -m uvicorn --app-dir app main:app \
  --host 127.0.0.1 --port 8103 --no-access-log
```

**Broker B**

```bash
PRETTY_LOGS=1 \
PUBSUB_API_KEY=test-key \
PUBSUB_PEER_SECRET=test-secret \
BROKER_ID=B python3 -m uvicorn --app-dir app main:app \
  --host 127.0.0.1 --port 8102 --no-access-log
```

**Broker A**

```bash
PRETTY_LOGS=1 \
PUBSUB_API_KEY=test-key \
PUBSUB_PEER_SECRET=test-secret \
BROKER_ID=A python3 -m uvicorn --app-dir app main:app \
  --host 127.0.0.1 --port 8101 --no-access-log
```

Starting C, B, and A in this order reduces temporary leader changes during startup.
Each broker starts its HTTP server, peer TCP listener, heartbeat failure detection,
leader election system, SQLite persistence, and recovery synchronization.

Under normal operation, C should become leader because it has the highest priority.

### Health and Shutdown

Check the native brokers from a separate terminal:

```bash
curl http://127.0.0.1:8101/health
curl http://127.0.0.1:8102/health
curl http://127.0.0.1:8103/health
```

Use Ctrl+C in a broker's terminal to stop that broker. Re-run its startup command
to restart it with its existing SQLite database.

### Command-Line Client

From the project root, start the authentication terminal and client in separate
terminals. Both commands use Broker A initially.

```bash
CLIENT_BROKER=A PUBSUB_HTTP_SCHEME=http PUBSUB_API_KEY=test-key python3 app/client.py --auth-terminal will@test.local
```

```bash
CLIENT_BROKER=A PUBSUB_HTTP_SCHEME=http PUBSUB_API_KEY=test-key python3 app/client.py
```

### Native Benchmark

Start the native brokers with `PRETTY_LOGS=0` and run the benchmark from the
project root:

```bash
export PUBSUB_API_KEY=test-key
export PUBSUB_HTTP_SCHEME=http
python3 app/benchmark.py 100 A C 1
python3 app/benchmark.py 500 A C 10
python3 app/benchmark.py 500 A C 100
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

The earlier native Python benchmark, performed before the Compose and SQLite
journal changes, produced:

```text
MESSAGES    CONCURRENCY    DELIVERY RATE    THROUGHPUT       AVERAGE LATENCY
100         1              100.00%          264.20 msg/sec   3.78 ms end-to-end
500         10             100.00%          442.69 msg/sec   21.97 ms HTTP publish
500         100            100.00%          442.40 msg/sec   201.62 ms HTTP publish
```

All 1100 requested publications were delivered with zero benchmark failures.
