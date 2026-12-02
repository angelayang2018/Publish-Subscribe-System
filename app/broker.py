import json
import socket
import threading
import uuid

import time
import random

import os
from contextlib import contextmanager
from math import inf, isfinite, nextafter
from pathlib import Path

from storage import BrokerStorage, CapacityExceeded, PayloadTooLarge
from topology import PeerTopology
from security import peer_contexts, peer_name

from models import (
    Publication, PublishRequest, Subscription,
    TrackStartedEvent, JamMemberJoinedEvent, JamMemberLeftEvent
)

def positive_setting(name, default):
    value = int(os.environ.get(name, default))
    if value < 1:
        raise ValueError(f"{name} must be positive")
    return value


def needs_activity_projection(publication):
    return publication.message.event_type != "new_release"


class Broker:
    def __init__(self, broker_id: str, config: dict):

        self.broker_id = broker_id
        self.config = config

        self.host = os.environ.get("PEER_BIND_HOST", config[broker_id]["host"])
        self.peer_port = config[broker_id]["peer_port"]
        self.priority = config[broker_id]["priority"]

        data_dir = Path(os.environ.get("BROKER_DATA_DIR", Path.home() / ".pubsub"))
        self.storage = BrokerStorage(
            data_dir / f"broker-{broker_id}.sqlite3",
            inbox_limit=positive_setting("BROKER_INBOX_LIMIT", 1000),
            queue_limit=positive_setting("BROKER_QUEUE_LIMIT", 20000),
            log_limit=positive_setting("BROKER_LOG_LIMIT", 50000),
            retention=positive_setting("BROKER_RETENTION_SECONDS", 86400),
        )

        # Lamport clock orderrs local and received distributed events
        self.logical_clock = 0

        # Gossip forwards each publication to one peer at a time
        self.gossip_fanout = 1

        self.heartbeat_interval = 2
        self.topology = PeerTopology(
            broker_id, config, positive_setting("BROKER_NEIGHBOR_RADIUS", 2), self.heartbeat_interval
        )
        self.peer_status = self.topology.status

        # Bull election state tracks the higher-priority available broker
        self.leader_id = None
        self.election_in_progress = False

        # Locks and events protect shared state used by concurrent broker threads
        self.election_lock = threading.Lock()
        self.election_ok_event = threading.Event()
        self.coordinator_event = threading.Event()

        self.clock_lock = threading.Lock()
        self.print_lock = threading.Lock()
        self.peer_metrics_lock = threading.Lock()
        self.peer_metrics = {"publication_messages": 0, "publication_bytes": 0,
                             "control_messages": 0, "control_bytes": 0}

        # !--Disable for performance--!
        self.pretty_logs_enabled = (
            os.environ.get("PRETTY_LOGS", "1") == "1"
        )

        with self.storage.transaction():
            self.restore_activity()
            clock = self.storage.state("publication_clock")
            if clock is not None:
                self.update_clock(int(clock))
            self.storage.prune(self.broker_id)

    def restore_activity(self):
        snapshot = self.storage.state("activity")
        if snapshot is not None:
            activity = json.loads(snapshot)
            self.current_activity = activity["current_activity"]
            self.jam_hosts = activity["jam_hosts"]
            self.jam_members = {jam: set(members) for jam, members in activity["jam_members"].items()}
            self.jam_current_track = activity["jam_current_track"]
            self.update_clock(activity["logical_clock"])
            return
        self.current_activity = {}
        self.jam_hosts = {}
        self.jam_members = {}
        self.jam_current_track = {}
        for publication in self.storage.history():
            self.logical_clock = max(self.logical_clock, publication.lamport_timestamp)
            self.process_application_event(publication, restoring=True)
        self.save_activity()

    def save_activity(self):
        self.storage.save_state("activity", json.dumps({
            "current_activity": self.current_activity,
            "jam_hosts": self.jam_hosts,
            "jam_members": {jam: sorted(members) for jam, members in self.jam_members.items()},
            "jam_current_track": self.jam_current_track,
            "logical_clock": self.logical_clock,
        }))

    @contextmanager
    def publication_transaction(self):
        with self.storage.lock:
            try:
                with self.storage.transaction():
                    yield
            except Exception:
                self.restore_activity()
                raise

    def subscribe(self, subscription: Subscription):
        return self.change_subscription(subscription, removing=False)

    def unsubscribe(self, subscription: Subscription):
        return self.change_subscription(subscription, removing=True)

    def change_subscription(self, subscription, removing):
        topic = subscription.topic
        subscriber = subscription.subscriber_id
        publication = None
        with self.publication_transaction():
            if removing:
                if not self.storage.has_topic(topic):
                    return {"status": "error", "message": "Topic not found"}
                changed = self.storage.unsubscribe(topic, subscriber)
                if not changed:
                    return {"status": "error", "message": "Subscriber is not subscribed to this topic"}
            else:
                changed = self.storage.subscribe(topic, subscriber)

            if changed and topic.startswith("jam_session/"):
                jam_id = topic.split("/", 1)[1]
                event = (
                    JamMemberLeftEvent(event_type="jam_member_left", jam_id=jam_id, member=subscriber)
                    if removing else
                    JamMemberJoinedEvent(event_type="jam_member_joined", jam_id=jam_id, member=subscriber)
                )
                publication = self.record_local(PublishRequest(
                    topic=f"jam_membership/{jam_id}", message=event, origin=subscriber
                ))
        if publication is not None:
            self.gossip_publication(publication)
        return {"status": "ok", "subscriber_id": subscriber, "topic": topic}

    def publish(self, request: PublishRequest):
        with self.publication_transaction():
            publication = self.record_local(request)
        self.gossip_publication(publication)
        return publication

    def record_local(self, request):
        self.storage.prune(self.broker_id)
        publication = Publication(
            **request.model_dump(),
            message_id=str(uuid.uuid4()),
            lamport_timestamp=self.increment_clock(),
            origin_broker=self.broker_id,
            origin_sequence=self.storage.next_sequence(self.broker_id),
            created_at=max(time.time(), nextafter(self.storage.retention_cutoff(), inf)),
        )
        if request.message.event_type == "jam_invite":
            self.storage.subscribe(f"jam_session/{request.message.jam_id}", request.message.host)
        self.storage.accept(publication, local=True)
        self.storage.save_state("publication_clock", str(publication.lamport_timestamp))
        self.deliver_local(publication)
        if needs_activity_projection(publication):
            self.process_application_event(publication)
            self.save_activity()
        return publication

    def accept_remote(self, publication, timestamp):
        with self.publication_transaction():
            if not self.storage.accept(publication):
                return None
            receive_timestamp = self.update_clock(max(timestamp, publication.lamport_timestamp))
            self.storage.save_state("publication_clock", str(receive_timestamp))
            self.deliver_local(publication)
            if needs_activity_projection(publication):
                self.process_application_event(publication)
                self.save_activity()
            return receive_timestamp

    def get_messages(self, subscriber_id: str):
        with self.storage.lock:
            return self.storage.pending(subscriber_id)

    def acknowledge_messages(self, subscriber_id: str, message_ids: list[str]):
        with self.storage.transaction():
            return self.storage.acknowledge(subscriber_id, message_ids)

    def get_subscriptions(self):
        with self.storage.lock:
            topics = self.storage.subscriptions()
        return {
            "broker": self.broker_id,
            "topic_count": len(topics),
            "subscriptions": [
                {"topic": topic, "subscribers": subscribers, "subscriber_count": len(subscribers)}
                for topic, subscribers in topics.items()
            ],
        }

    # Retruns the latest known listening activity for each user
    def get_activity(self):

        activity = []

        for user_id in sorted(self.current_activity):
            current = self.current_activity[user_id]

            activity_entry = {
                "user_id": user_id,
                "track_name": current["track_name"],
                "artist": current["artist"],
                "album": current["album"],
            }

            if current["jam_id"] is not None:
                activity_entry["jam_id"] = current["jam_id"]

            activity.append(activity_entry)

        return {
            "broker": self.broker_id,
            "activity": activity
        }

    # Delivers a publication to subscribers stored on the local broker
    def deliver_local(self, publication: Publication):

        self.storage.enqueue(publication)

    # Updates the user's retained listening activity
    def update_current_activity(
        self,
        user_id,
        track_name,
        artist,
        album = None,
        jam_id = None
    ):
        self.current_activity[user_id] = {
            "track_name": track_name,
            "artist": artist,
            "album": album,
            "jam_id": jam_id
        }

    # Updates a Jam member's activity and delivers it to local activity subscribers
    def deliver_jam_activity(
        self,
        user_id,
        track,
        lamport_timestamp,
        restoring=False,
    ):
        self.update_current_activity(
            user_id,
            track["track_name"],
            track["artist"],
            track.get("album"),
            track.get("jam_id")
        )

        if restoring:
            return

        activity = TrackStartedEvent(
            event_type = "track_started",
            track_name = track["track_name"],
            artist = track["artist"],
            album = track.get("album"),
        )

        publication = Publication(
            message_id = str(uuid.uuid4()),
            topic = f"activity/{user_id}",
            message = activity,
            origin = user_id,
            lamport_timestamp = lamport_timestamp
        )

        # Every broker receives the Jam event; Derived activity is delivered only locally
        self.deliver_local(publication)

    # Removes a user's Jam association without changing their last played track
    def clear_jam_activity(self, user_id, jam_id):
        activity = self.current_activity.get(user_id)

        if activity and activity.get("jam_id") == jam_id:
            activity["jam_id"] = None

    # Applies Spotify-like activity and Jam events to the broker's replicated application state
    def process_application_event(self, publication, restoring=False):
        event = publication.message

        if event.event_type == "track_started":
            
            self.update_current_activity(
                publication.origin,
                event.track_name,
                event.artist,
                event.album,
            )

        elif event.event_type == "jam_invite":

            self.jam_hosts[event.jam_id] = event.host

            if event.jam_id not in self.jam_members:
                self.jam_members[event.jam_id] = set()

            self.jam_members[event.jam_id].add(event.host)

            # The host's current track becomes the initial Jam track
            host_activity = self.current_activity.get(event.host)

            if host_activity:

                self.jam_current_track[event.jam_id] = {
                    "jam_id": event.jam_id,
                    "track_name": host_activity["track_name"],
                    "artist": host_activity["artist"],
                    "album": host_activity["album"]
                }

                self.update_current_activity(
                    event.host,
                    host_activity["track_name"],
                    host_activity["artist"],
                    host_activity["album"],
                    event.jam_id
                )

        elif event.event_type == "jam_member_joined":
            
            if event.jam_id not in self.jam_members:
                self.jam_members[event.jam_id] = set()

            self.jam_members[event.jam_id].add(event.member)

            track = self.jam_current_track.get(event.jam_id)

            # User add to Jam receives Jam's current track
            if track:
                self.deliver_jam_activity(
                    event.member,
                    track,
                    publication.lamport_timestamp,
                    restoring=restoring,
                )

        elif event.event_type == "jam_member_left":

            members = self.jam_members.get(
                event.jam_id,
                set()
            )

            members.discard(event.member)

            self.clear_jam_activity(
                event.member,
                event.jam_id
            )

            host = self.jam_hosts.get(event.jam_id)

            # Preserves the last track on leave; Jam closes when only host is remaining.
            if host and members == {host}:

                self.clear_jam_activity(
                    host,
                    event.jam_id
                )

                self.jam_members.pop(
                    event.jam_id,
                    None
                )
                self.jam_hosts.pop(
                    event.jam_id,
                    None
                )

                self.jam_current_track.pop(
                    event.jam_id,
                    None
                )

                session_topic = f"jam_session/{event.jam_id}"

                if not restoring:
                    self.storage.unsubscribe(session_topic, host)
        
        elif event.event_type == "jam_track_added":
            track = {
                "jam_id": event.jam_id,
                "track_name": event.track_name,
                "artist": event.artist,
                "album": event.album
            }

            self.jam_current_track[event.jam_id] = track
            members = self.jam_members.get(
                event.jam_id,
                set()
            )

            # Jam track update synchronizes the activity of every active member
            for member in list(members):
                self.deliver_jam_activity(
                    member,
                    track,
                    publication.lamport_timestamp,
                    restoring=restoring,
                )

    # Gossip forwards a publication to one reachable peer while avoiding the immediate sender
    def gossip_publication(self, publication, exclude_peer=None):

        available_peers = []

        for peer_id, status in self.peer_status.items():

            if peer_id == exclude_peer:
                continue

            if not status["alive"]:
                continue

            if not needs_activity_projection(publication) and not self.topology.interested(peer_id, publication.topic):
                continue
            available_peers.append(peer_id)

        if not available_peers:
            return

        random.shuffle(available_peers)

        successful_sends = 0

        for peer_id in available_peers:

            if successful_sends >= self.gossip_fanout:
                break

            message = {
                "type": "PUBLICATION",
                "sender": self.broker_id,
                "lamport_timestamp": self.increment_clock(),
                "data": publication.model_dump()
            }

            sent = self.send_peer_message(peer_id, message)      

            if sent:

                successful_sends += 1

                self.pretty_log(
                    "GOSSIP SENT",
                    {
                        "Message ID": publication.message_id,
                        "To": f"Broker {peer_id}",
                        "Topic": publication.topic,
                        "Lamport": message["lamport_timestamp"]
                    }
                )
            else:
                self.pretty_log(
                    "GOSSIP PEER UNREACHABLE",
                    {
                        "Message ID": publication.message_id,
                        "Peer": f"Broker {peer_id}",
                        "Action": "Trying another peer"
                    }
                )

    # Sends one newline-delimited JSON message over the broker-to-broker TCP connection
    def send_peer_message(self, peer_id, message):

        peer = self.config[peer_id]

        try:
            with socket.create_connection(
                (
                    peer["host"],
                    peer["peer_port"]
                ),
                timeout = 2
            ) as sock:

                data = json.dumps(message) + "\n"
                payload = data.encode()
                with self.peer_client_tls.wrap_socket(sock, server_hostname=peer_name(peer_id)) as secure:
                    secure.sendall(payload)

            category = (
                "publication" if message["type"] in {"PUBLICATION", "SYNC_PUBLICATIONS"} else "control"
            )
            with self.peer_metrics_lock:
                self.peer_metrics[f"{category}_messages"] += 1
                self.peer_metrics[f"{category}_bytes"] += len(payload)
            return True

        except Exception:
            return False

    def get_peer_metrics(self):
        with self.peer_metrics_lock:
            return dict(self.peer_metrics)

    # Starts the TCP listener used for broker-to-broker communication
    def start_peer_server(self):
        self.peer_server_tls, self.peer_client_tls = peer_contexts(self.broker_id)

        thread = threading.Thread(
            target=self.run_tcp_server,
            daemon=True
        )

        thread.start()

    # Runs the TCP listener; Each accepted peer connection receives its own thread
    def run_tcp_server(self):

        server_socket = socket.socket(
            socket.AF_INET,
            socket.SOCK_STREAM
        )

        server_socket.setsockopt(
            socket.SOL_SOCKET,
            socket.SO_REUSEADDR,
            1
        )

        server_socket.bind(
            (
                self.host,
                self.peer_port
            )
        )

        server_socket.listen()

        print(
            f"[{self.broker_id}] "
            f"[mTLS] listening on "
            f"{self.host}:{self.peer_port}"
        )

        while True:

            conn, _ = server_socket.accept()

            thread = threading.Thread(
                target = self.handle_peer_connection,
                args = (conn,),
                daemon = True
            )

            thread.start()

    def handle_peer_connection(self, conn):
        try:
            with conn:
                conn.settimeout(2)
                with self.peer_server_tls.wrap_socket(conn, server_side=True) as secure:
                    names = set(secure.getpeercert().get("subjectAltName", ()))
                    matches = [peer for peer in self.peer_status if ("DNS", peer_name(peer)) in names]
                    if len(matches) != 1:
                        return
                    sender = matches[0]
                    with secure.makefile("rb") as stream:
                        for line in stream:
                            message = json.loads(line)
                            if not isinstance(message, dict) or message.get("sender") != sender:
                                return
                            if message.get("type") == "COORDINATOR" and message.get("leader") != sender:
                                return
                            self.handle_peer_message(message)
        except (OSError, ValueError, PayloadTooLarge):
            self.pretty_log("PEER CONNECTION REJECTED", {"Transport": "mTLS"})

    # Processes publications, heartbeats, election messages, and coordinator announcements
    def handle_peer_message(self, message):

        message_type = message.get("type")

        if not message_type:
            print(
                f"[{self.broker_id}] "
                f"Ignoring peer message with no type: {message}"
            )
            return

        if message_type == "PUBLICATION":

            publication = Publication(
                **message["data"]
            )

            if not self.valid_origin(publication):
                return

            try:
                receive_timestamp = self.accept_remote(publication, message["lamport_timestamp"])
            except CapacityExceeded:
                # The origin keeps its copy for a later catch-up attempt.
                return
            if receive_timestamp is None:

                self.pretty_log(
                    "DUPLICATE IGNORED",
                    {
                        "Message ID": publication.message_id,
                        "From": f"Broker {message['sender']}"
                    }
                )

                return


            event = publication.message

            details = {
                "Message ID": publication.message_id,
                "From": f"Broker {message['sender']}",
                "Topic": publication.topic,
                "Event": event.event_type,
                "Origin": publication.origin,
            }

            if event.event_type in ("track_started", "new_release"):
                details["Track"] = event.track_name
                details["Artist"] = event.artist

                if event.album:
                    details["Album"] = event.album

            elif event.event_type == "jam_invite":
                details["Jam ID"] = event.jam_id
                details["Host"] = event.host

            elif event.event_type == "jam_track_added":
                details["Jam ID"] = event.jam_id
                details["Track"] = event.track_name
                details["Artist"] = event.artist
                details["Added By"] = event.added_by

                if event.album:
                    details["Album"] = event.album

            elif event.event_type in ("jam_member_joined", "jam_member_left"):
                details["Jam ID"] = event.jam_id
                details["Member"] = event.member


            details["Lamport"] = receive_timestamp

            self.pretty_log(
                "PUBLICATION RECEIVED",
                details
            )

            self.gossip_publication(
                publication, 
                exclude_peer = message["sender"]
            )

        elif message_type == "SYNC_REQUEST":
            self.reply_to_sync(message)

        elif message_type == "SYNC_PUBLICATIONS":
            self.receive_sync(message)

        elif message_type == "HEARTBEAT":
            self.update_clock(message["lamport_timestamp"])
            for peer in self.topology.receive(message.get("sender"), message.get("records")):
                self.pretty_log("BROKER RECOVERED", {"Broker": peer})

        elif message_type == "ELECTION":

            sender = message.get("sender")

            if sender is None:
                return

            self.update_clock(message["lamport_timestamp"])

            sender_priority = self.config[sender]["priority"]

            if self.priority > sender_priority:
                response = {
                    "type": "ELECTION_OK",
                    "sender": self.broker_id,
                    "lamport_timestamp": self.increment_clock()
                }

                self.send_peer_message(sender, response)

                self.pretty_log(
                    "ELECTION REQUEST RECEIVED",
                    {
                        "From": f"Broker {sender}",
                        "My Priority": self.priority,
                        "Sender Priority": sender_priority
                    }
                )

                # Existing leader answers directly; Another election does not start
                if self.leader_id == self.broker_id:
                    coordinator_message ={
                        "type": "COORDINATOR",
                        "sender": self.broker_id,
                        "leader": self.broker_id,
                        "lamport_timestamp": self.increment_clock()
                    }

                    self.send_peer_message(sender, coordinator_message)

                elif not self.election_in_progress:
                    self.trigger_election()

        elif message_type == "ELECTION_OK":
            sender = message.get("sender")

            if sender is None:
                return

            self.update_clock(message["lamport_timestamp"])

            self.election_ok_event.set()

            self.pretty_log(
                "ELECTION RESPONSE",
                {
                    "From": f"Broker {sender}",
                    "Result": "Higher-priority broker is alive"
                }
            )

        elif message_type == "COORDINATOR":
            sender = message.get("sender")
            leader = message.get("leader")

            if sender is None or leader is None:
                return

            self.update_clock(message["lamport_timestamp"])

            previous_leader = self.leader_id

            self.leader_id = leader
            self.election_in_progress = False

            self.coordinator_event.set()

            if previous_leader != leader:

                self.pretty_log(
                    "NEW LEADER",
                    {
                        "Leader": f"Broker {leader}",
                        "Priority": self.config[leader]["priority"]
                    }
                )

    # Increments the Lamport clock for local/send events
    def increment_clock(self):
        with self.clock_lock:
            self.logical_clock += 1
            return self.logical_clock

    # Applies the Lamport receive rule using the incoming timestamp
    def update_clock(self, received_timestamp):
        with self.clock_lock:
            self.logical_clock = max(self.logical_clock, received_timestamp) + 1
            return self.logical_clock

    def valid_origin(self, publication):
        return (
            publication.origin_broker in self.config
            and publication.origin_sequence is not None
            and 0 < publication.origin_sequence <= 2**63 - 1
            and publication.created_at is not None and isfinite(publication.created_at)
        )

    def start_publication_sync(self):
        threading.Thread(target=self.sync_publications, daemon=True).start()

    def sync_publications(self):
        origins = list(self.peer_status)
        batch_size = max(1, len(self.topology.neighbors))
        offset = 0
        while True:
            with self.storage.transaction():
                self.storage.prune(self.broker_id)
                topics = self.storage.interested_topics()
                selected = (origins + origins)[offset:offset + batch_size]
                cursors = {peer: self.storage.cursor(peer) for peer in selected}
            for peer_id, cursor in cursors.items():
                self.request_sync(peer_id, cursor, topics)
            if origins:
                offset = (offset + batch_size) % len(origins)
            time.sleep(2)

    def request_sync(self, peer_id, cursor, topics):
        self.send_peer_message(peer_id, {
            "type": "SYNC_REQUEST", "sender": self.broker_id,
            "after": cursor, "topics": topics,
        })

    def reply_to_sync(self, message):
        sender = message.get("sender")
        after = message.get("after")
        topics = message.get("topics")
        if (sender not in self.peer_status or type(after) is not int or not 0 <= after <= 2**63 - 1
                or not isinstance(topics, list) or not all(isinstance(topic, str) for topic in topics)):
            return
        interested = set(topics)
        with self.storage.lock:
            through, batch = self.storage.scan(self.broker_id, after, limit=64)
            more = through < self.storage.latest_sequence(self.broker_id)
        if through > after:
            self.send_peer_message(sender, {
                "type": "SYNC_PUBLICATIONS", "sender": self.broker_id,
                "lamport_timestamp": self.increment_clock(), "after": after, "through": through,
                "topics": topics, "more": more,
                "publications": [
                    publication.model_dump() for publication in batch
                    if needs_activity_projection(publication) or publication.topic in interested
                ],
            })

    def receive_sync(self, message):
        sender = message.get("sender")
        after = message.get("after")
        through = message.get("through")
        if (sender not in self.peer_status or type(after) is not int or type(through) is not int
                or not 0 <= after < through <= 2**63 - 1):
            return
        batch = [Publication.model_validate(data) for data in message["publications"]]
        previous = after
        for publication in batch:
            if (publication.origin_broker != sender or not self.valid_origin(publication)
                    or not previous < publication.origin_sequence <= through):
                return
            previous = publication.origin_sequence
        count = 0
        with self.storage.lock:
            topics = self.storage.interested_topics()
            if self.storage.cursor(sender) != after or topics != message.get("topics"):
                return
            blocked = False
            for publication in batch:
                try:
                    if self.accept_remote(publication, message["lamport_timestamp"]) is not None:
                        count += 1
                except CapacityExceeded:
                    # Leave the blocked sequence eligible for retry when capacity is freed.
                    through = publication.origin_sequence - 1
                    blocked = True
                    break
            with self.storage.transaction():
                self.storage.advance_cursor(sender, through)
        if count:
            self.pretty_log("PUBLICATIONS RECOVERED", {"From": sender, "Count": count})
        if not blocked and message.get("more"):
            self.request_sync(sender, through, topics)

    # Starts heartbeat transmission and peer failure monitoring in separate threads
    def start_heartbeat_monitoring(self):

        heartbeat_thread = threading.Thread(
            target = self.send_heartbeats,
            daemon = True
        )

        monitor_thread = threading.Thread(
            target = self.monitor_peers,
            daemon = True
        )

        heartbeat_thread.start()
        monitor_thread.start()

    # Periodically sends heartbeats to all configured peer brokers
    def send_heartbeats(self):
        while True:
            with self.storage.lock:
                records = self.topology.heartbeat(self.storage.interested_topics())
            for peer_id in self.topology.neighbors:
                self.send_peer_message(peer_id, {
                    "type": "HEARTBEAT", "sender": self.broker_id,
                    "lamport_timestamp": self.increment_clock(), "records": records,
                })
            time.sleep(self.heartbeat_interval)

    def monitor_peers(self):
        while True:
            for peer_id, elapsed in self.topology.expire():
                self.pretty_log("BROKER FAILURE DETECTED", {"Broker": peer_id, "Timeout": f"{elapsed:.1f} seconds"})
                if peer_id == self.leader_id:
                    self.pretty_log("LEADER FAILURE DETECTED", {"Leader": peer_id, "Action": "Starting election"})
                    self.leader_id = None
                    self.trigger_election()
            time.sleep(1)

    # Starts a Bully election in a separate thread
    def trigger_election(self):
        thread = threading.Thread(
            target = self.start_election,
            daemon = True
        )
        thread.start()

    def start_election_system(self):

        thread = threading.Thread(
            target = self.delayed_initial_election,
            daemon = True
        )

        thread.start()

    # Runs Bully election; Contacts higher-priority live brokers before choosing a leader
    def start_election(self):

        with self.election_lock:
            if self.election_in_progress:
                return

            self.election_in_progress = True

        self.election_ok_event.clear()
        self.coordinator_event.clear()

        self.leader_id = None

        higher_peers = []

        for peer_id, status in self.peer_status.items():

            peer_priority = self.config[peer_id]["priority"]

            if (status["alive"] and peer_priority > self.priority):
                higher_peers.append(peer_id)

        self.pretty_log(
            "ELECTION STARTED",
            {
                "Priority": self.priority,
                "Higher Brokers": (
                    ", ".join(higher_peers)
                     if higher_peers
                     else "None"
                )
            }
        )

        # No higher-priority broker exists; Broker becomes leader
        if not higher_peers:
            self.become_leader()
            return

        contacted_higher_broker = False

        for peer_id in higher_peers:

            message = {
                "type": "ELECTION",
                "sender": self.broker_id,
                "lamport_timestamp": self.increment_clock()
            }

            sent = self.send_peer_message(peer_id, message)

            if sent:
                contacted_higher_broker = True

        # Stale hearbeat state can list unreachable higher brokers as alive.

        if not contacted_higher_broker:
            self.become_leader()
            return

        # Waits for a higher-priority broker to respond
        received_ok = self.election_ok_event.wait(timeout = 2)

        if not received_ok:
            self.become_leader()
            return

        # Higher-priority broker announces the coordinator if it exists.
        coordinator_received = self.coordinator_event.wait(timeout = 4)

        if coordinator_received:
            return

        # Restarts election if no coordinator announcement is received
        with self.election_lock:
            self.election_in_progress = False

        self.trigger_election()

    def delayed_initial_election(self):
        time.sleep(2)
        self.trigger_election()

    # Anounces this broker as coordinator to all peers after winning election
    def become_leader(self):

        self.leader_id = self.broker_id

        with self.election_lock:
            self.election_in_progress = False

        self.coordinator_event.set()

        self.pretty_log(
            "BECAME LEADER",
            {
                "Leader": self.broker_id,
                "Priority": self.priority,
                "Lamport": self.logical_clock
            }
        )

        for peer_id in self.peer_status:
            message = {
                "type": "COORDINATOR",
                "sender": self.broker_id,
                "leader": self.broker_id,
                "lamport_timestamp": self.increment_clock()
            }

            self.send_peer_message(peer_id, message)

    # --Readable Logs for Testing Only--
    def pretty_log(self, event, details):

        if not self.pretty_logs_enabled:
            return
        
        with self.print_lock:

            print()
            print("-" * 60)
            print(f"BROKER {self.broker_id} | {event}")
            print("-" * 60)

            for key, value in details.items():
                print(f"{key:<14}: {value}")

            print(" -" * 30)
