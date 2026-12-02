import hashlib
import hmac
import json
import socket
import threading
import uuid
from pathlib import Path

import time
import random

import os

from models import (
    Publication, PublishRequest, Subscription,
    TrackStartedEvent, JamMemberJoinedEvent, JamMemberLeftEvent
)

class Broker:
    def __init__(self, broker_id: str, config: dict):

        self.broker_id = broker_id
        self.config = config

        self.host = config[broker_id]["host"]
        self.peer_port = config[broker_id]["peer_port"]
        self.priority = config[broker_id]["priority"]

        self.state_dir = (
            Path(__file__).resolve().parent.parent
            / "state"
        )
        self.state_dir.mkdir(exist_ok = True)
        self.state_path = self.state_dir / f"broker_{broker_id}.json"

        # Local Pub/Sub subscriptions and queued publications
        self.subscriptions = {}

        self.message_queues = {}

        # Retains each user's last listening activity for followers
        self.current_activity = {}

        # Replcated Jam session state
        self.jam_hosts = {}
        self.jam_members = {}
        self.jam_current_track = {}

        # Message IDs prevent duplicate processing when gossip returns to a broker
        self.seen_messages = set()

        self.state_version = 0
        self.dropped_messages = 0

        # Lamport clock orderrs local and received distributed events
        self.logical_clock = 0

        # Gossip forwards each publication to one peer at a time
        self.gossip_fanout = max(
            1,
            int(os.environ.get("GOSSIP_FANOUT", "1"))
        )

        # Heartbeats track peer availability for failure detection
        self.peer_status = {}

        for peer_id in self.config:
            if peer_id != self.broker_id:
                self.peer_status[peer_id] = {
                    "alive": True,
                    "last_heartbeat": time.time()
                }

        self.heartbeat_interval = float(
            os.environ.get("HEARTBEAT_INTERVAL", "2")
        )
        self.heartbeat_timeout = float(
            os.environ.get("HEARTBEAT_TIMEOUT", "6")
        )

        # Bull election state tracks the higher-priority available broker
        self.leader_id = None
        self.election_in_progress = False

        # Locks and events protect shared state used by concurrent broker threads
        self.election_lock = threading.Lock()
        self.election_ok_event = threading.Event()
        self.coordinator_event = threading.Event()

        self.clock_lock = threading.Lock()
        self.print_lock = threading.Lock()
        self.state_lock = threading.RLock()
        self.persistence_lock = threading.Lock()

        self.max_queue_size = max(
            1,
            int(os.environ.get("MAX_QUEUE_SIZE", "1000"))
        )
        self.peer_send_retries = max(
            1,
            int(os.environ.get("PEER_SEND_RETRIES", "2"))
        )
        self.state_persist_interval = max(
            0.25,
            float(os.environ.get("STATE_PERSIST_INTERVAL", "1"))
        )
        self.peer_secret = os.environ.get(
            "PUBSUB_PEER_SECRET",
            ""
        )

        # !--Disable for performance--!
        self.pretty_logs_enabled = (
            os.environ.get("PRETTY_LOGS", "1") == "1"
        )

        self.load_state()

    # Loads the broker's last local snapshot after a restart
    def load_state(self):
        if not self.state_path.exists():
            return

        try:
            with self.state_path.open("r", encoding = "utf-8") as file:
                state = json.load(file)

            with self.state_lock:
                self.subscriptions = {
                    topic: set(subscribers)
                    for topic, subscribers in state.get(
                        "subscriptions",
                        {}
                    ).items()
                }

                self.message_queues = {
                    subscriber_id: [
                        Publication(**publication)
                        for publication in publications
                    ]
                    for subscriber_id, publications in state.get(
                        "message_queues",
                        {}
                    ).items()
                }

                self.current_activity = state.get(
                    "current_activity",
                    {}
                )
                self.jam_hosts = state.get(
                    "jam_hosts",
                    {}
                )
                self.jam_members = {
                    jam_id: set(members)
                    for jam_id, members in state.get(
                        "jam_members",
                        {}
                    ).items()
                }
                self.jam_current_track = state.get(
                    "jam_current_track",
                    {}
                )
                self.seen_messages = set(
                    state.get("seen_messages", [])
                )
                self.state_version = int(
                    state.get("state_version", 0)
                )
                self.logical_clock = max(
                    self.logical_clock,
                    int(state.get("logical_clock", 0))
                )
                self.dropped_messages = int(
                    state.get("dropped_messages", 0)
                )

            self.pretty_log(
                "STATE RESTORED",
                {
                    "File": self.state_path.name,
                    "State Version": self.state_version
                }
            )

        except Exception as error:
            self.pretty_log(
                "STATE RESTORE FAILED",
                {"Error": str(error)}
            )

    # Writes local broker state atomically so a restart can recover it
    def persist_state(self):
        with self.persistence_lock:
            with self.state_lock:
                state = {
                    "subscriptions": {
                        topic: sorted(list(subscribers))
                        for topic, subscribers in self.subscriptions.items()
                    },
                    "message_queues": {
                        subscriber_id: [
                            publication.model_dump(mode = "json")
                            for publication in publications
                        ]
                        for subscriber_id, publications in self.message_queues.items()
                    },
                    "current_activity": self.current_activity,
                    "jam_hosts": self.jam_hosts,
                    "jam_members": {
                        jam_id: sorted(list(members))
                        for jam_id, members in self.jam_members.items()
                    },
                    "jam_current_track": self.jam_current_track,
                    "seen_messages": sorted(list(self.seen_messages)),
                    "state_version": self.state_version,
                    "logical_clock": self.logical_clock,
                    "dropped_messages": self.dropped_messages
                }

            temporary_path = self.state_path.with_suffix(".tmp")

            try:
                with temporary_path.open("w", encoding = "utf-8") as file:
                    json.dump(
                        state,
                        file,
                        indent = 2
                    )

                os.replace(temporary_path, self.state_path)

            except Exception as error:
                self.pretty_log(
                    "STATE SAVE FAILED",
                    {"Error": str(error)}
                )

    # Starts periodic broker state snapshots in a background thread
    def start_persistence_system(self):
        thread = threading.Thread(
            target = self.persistence_loop,
            daemon = True
        )
        thread.start()

    def persistence_loop(self):
        while True:
            time.sleep(self.state_persist_interval)
            self.persist_state()

    # Exports only application state that should converge across brokers
    def export_replicated_state(self):
        with self.state_lock:
            return {
                "state_version": self.state_version,
                "current_activity": self.current_activity,
                "jam_hosts": self.jam_hosts,
                "jam_members": {
                    jam_id: sorted(list(members))
                    for jam_id, members in self.jam_members.items()
                },
                "jam_current_track": self.jam_current_track
            }

    # Applies newer replicated application state received after recovery
    def apply_replicated_state(self, state):
        remote_version = int(
            state.get("state_version", 0)
        )

        with self.state_lock:
            if remote_version < self.state_version:
                return False

            if (
                remote_version == self.state_version
                and self.current_activity
            ):
                return False

            self.current_activity = state.get(
                "current_activity",
                {}
            )
            self.jam_hosts = state.get(
                "jam_hosts",
                {}
            )
            self.jam_members = {
                jam_id: set(members)
                for jam_id, members in state.get(
                    "jam_members",
                    {}
                ).items()
            }
            self.jam_current_track = state.get(
                "jam_current_track",
                {}
            )
            self.state_version = remote_version

        self.persist_state()
        return True

    # Requests replicated state after startup so recovered brokers can catch up
    def start_state_sync_system(self):
        thread = threading.Thread(
            target = self.delayed_state_sync,
            daemon = True
        )
        thread.start()

    def delayed_state_sync(self):
        time.sleep(4)
        self.request_state_sync()

    def request_state_sync(self):
        candidates = [
            peer_id
            for peer_id, status in self.peer_status.items()
            if status["alive"]
        ]

        if not candidates:
            return

        if self.leader_id in candidates:
            target = self.leader_id
        else:
            target = max(
                candidates,
                key = lambda peer_id: self.config[peer_id]["priority"]
            )

        message = {
            "type": "STATE_REQUEST",
            "sender": self.broker_id,
            "lamport_timestamp": self.increment_clock()
        }

        self.send_peer_message(target, message)

    def send_state_sync(self, peer_id):
        message = {
            "type": "STATE_SYNC",
            "sender": self.broker_id,
            "lamport_timestamp": self.increment_clock(),
            "state": self.export_replicated_state()
        }

        self.send_peer_message(peer_id, message)

    # Adds a message ID once and reports whether it was new
    def mark_seen(self, message_id):
        with self.state_lock:
            if message_id in self.seen_messages:
                return False

            self.seen_messages.add(message_id)
            return True

    # Creates an HMAC signature when broker authentication is enabled
    def sign_peer_message(self, message):
        unsigned = {
            key: value
            for key, value in message.items()
            if key != "signature"
        }

        payload = json.dumps(
            unsigned,
            sort_keys = True,
            separators = (",", ":")
        ).encode()

        return hmac.new(
            self.peer_secret.encode(),
            payload,
            hashlib.sha256
        ).hexdigest()

    # Verifies peer messages when a shared broker secret is configured
    def verify_peer_message(self, message):
        if not self.peer_secret:
            return True

        signature = message.get("signature", "")
        expected = self.sign_peer_message(message)

        return hmac.compare_digest(
            signature,
            expected
        )

    # Reports queue depth and reliability settings used for evaluation
    def get_metrics(self):
        with self.state_lock:
            return {
                "broker": self.broker_id,
                "state_version": self.state_version,
                "queue_depths": {
                    subscriber_id: len(messages)
                    for subscriber_id, messages in self.message_queues.items()
                },
                "dropped_messages": self.dropped_messages,
                "max_queue_size": self.max_queue_size,
                "gossip_fanout": self.gossip_fanout,
                "peer_send_retries": self.peer_send_retries
            }

    # Hanldes subscriptions and publishes Jam membership when a user joins a session
    def subscribe(self, subscription: Subscription):
        topic = subscription.topic
        subscriber_id  = subscription.subscriber_id

        with self.state_lock:
            if topic not in self.subscriptions:
                self.subscriptions[topic] = set()

            already_subscribed = (
                subscriber_id in self.subscriptions[topic]
            )

            self.subscriptions[topic].add(subscriber_id)

            if subscriber_id not in self.message_queues:
                self.message_queues[subscriber_id] = []

        if topic.startswith("jam_session/") and not already_subscribed:
            jam_id = topic.split("/", 1)[1]

            join_event = JamMemberJoinedEvent(
                event_type = "jam_member_joined",
                jam_id = jam_id,
                member = subscriber_id
            )

            self.publish(
                PublishRequest(
                    topic = f"jam_membership/{jam_id}",
                    message = join_event,
                    origin = subscriber_id
                )
            )

        return {
            "status": "ok",
            "subscriber_id": subscriber_id,
            "topic": topic
        }

    # Removes subscriptions and publishes Jam membership changes when a user leaves
    def unsubscribe(self, subscription: Subscription):
        topic = subscription.topic
        subscriber_id = subscription.subscriber_id

        with self.state_lock:
            if topic not in self.subscriptions:
                return {
                    "status": "error",
                    "message": "Topic not found"
                }

            if subscriber_id not in self.subscriptions[topic]:
                return {
                    "status": "error",
                    "message": "Subscriber is not subscribed to this topic"
                }

            self.subscriptions[topic].remove(subscriber_id)

        if topic.startswith("jam_session/"):
            jam_id = topic.split("/", 1)[1]

            leave_event = JamMemberLeftEvent(
                event_type = "jam_member_left",
                jam_id = jam_id,
                member = subscriber_id
            )

            self.publish(
                PublishRequest(
                    topic = f"jam_membership/{jam_id}",
                    message = leave_event,
                    origin = subscriber_id
                )
            )

        return {
            "status": "ok",
            "subscriber_id": subscriber_id,
            "topic": topic
        }

    # Creates a publication, assigns a Lamport timestamp, delivers it locally, and starts gossip
    def publish(self, request: PublishRequest):

        if request.message.event_type == "jam_invite":

            jam_id = request.message.jam_id
            host = request.message.host

            session_topic = f"jam_session/{jam_id}"

            with self.state_lock:
                if session_topic not in self.subscriptions:
                    self.subscriptions[session_topic] = set()

                self.subscriptions[session_topic].add(host)

                if host not in self.message_queues:
                    self.message_queues[host] = []

        message_id = str(uuid.uuid4())

        timestamp = self.increment_clock()

        publication = Publication(
            message_id = message_id,
            topic = request.topic,
            message = request.message,
            origin = request.origin,
            lamport_timestamp = timestamp
        )

        self.mark_seen(message_id)

        self.process_application_event(publication)

        self.deliver_local(publication)

        self.gossip_publication(publication)


        return publication

    # Gets queued publications and clear them after retrieval
    def get_messages(self, subscriber_id: str):
        with self.state_lock:
            if subscriber_id not in self.message_queues:
                return []

            messages = self.message_queues[subscriber_id]

            # Clear subscriber's queued publications after retrieving them
            self.message_queues[subscriber_id] = []

            return messages

    def get_subscriptions(self):
        with self.state_lock:
            subscription_list = []

            for topic, subscribers in self.subscriptions.items():
                subscription_list.append({
                    "topic": topic,
                    "subscribers": sorted(list(subscribers)),
                    "subscriber_count": len(subscribers)
                })

            return {
                "broker": self.broker_id,
                "topic_count": len(self.subscriptions),
                "subscriptions": subscription_list
            }

    # Retruns the latest known listening activity for each user
    def get_activity(self):

        with self.state_lock:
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

        with self.state_lock:
            subscribers = self.subscriptions.get(
                publication.topic,
                set()
            )

            for subscriber_id in subscribers:

                if subscriber_id not in self.message_queues:
                    self.message_queues[subscriber_id] = []

                queue = self.message_queues[subscriber_id]

                if len(queue) >= self.max_queue_size:
                    queue.pop(0)
                    self.dropped_messages += 1

                queue.append(publication)

    # Updates the user's retained listening activity
    def update_current_activity(
        self,
        user_id,
        track_name,
        artist,
        album = None,
        jam_id = None
    ):
        with self.state_lock:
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
        lamport_timestamp
    ):
        self.update_current_activity(
            user_id,
            track["track_name"],
            track["artist"],
            track.get("album"),
            track.get("jam_id")
        )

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
        with self.state_lock:
            activity = self.current_activity.get(user_id)

            if activity and activity.get("jam_id") == jam_id:
                activity["jam_id"] = None

    # Applies Spotify-like activity and Jam events to the broker's replicated application state
    def process_application_event(self, publication):
        with self.state_lock:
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
                        publication.lamport_timestamp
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

                # Preserves the last track on leave; Jam closes when only host remains or the host ends it
                if host and (members == {host} or event.member == host):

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

                    if session_topic in self.subscriptions:
                        self.subscriptions[session_topic].discard(host)
        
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
                        publication.lamport_timestamp
                    )
            if event.event_type != "new_release":
                self.state_version = max(
                    self.state_version,
                    publication.lamport_timestamp
                )

    # Gossip forwards a publication to one reachable peer while avoiding the immediate sender
    def gossip_publication(self, publication, exclude_peer=None):

        available_peers = []

        for peer_id, status in self.peer_status.items():

            if peer_id == exclude_peer:
                continue

            if not status["alive"]:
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

    # Sends one authenticated newline-delimited JSON message over the broker-to-broker TCP connection
    def send_peer_message(self, peer_id, message):

        peer = self.config[peer_id]
        outbound = dict(message)

        if self.peer_secret:
            outbound["signature"] = self.sign_peer_message(outbound)

        retry_types = {
            "PUBLICATION",
            "STATE_REQUEST",
            "STATE_SYNC"
        }

        attempts = (
            self.peer_send_retries
            if message.get("type") in retry_types
            else 1
        )

        for attempt in range(attempts):
            try:
                with socket.create_connection(
                    (
                        peer["host"],
                        peer["peer_port"]
                    ),
                    timeout = 2
                ) as sock:

                    data = json.dumps(outbound) + "\n"
                    sock.sendall(data.encode())

                return True

            except Exception:
                if attempt + 1 < attempts:
                    time.sleep(0.05 * (attempt + 1))

        return False

    # Starts the TCP listener used for broker-to-broker communication
    def start_peer_server(self):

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
            f"[TCP] listening on "
            f"{self.host}:{self.peer_port}"
        )

        while True:

            conn, addr = server_socket.accept()

            thread = threading.Thread(
                target = self.handle_peer_connection,
                args = (conn,),
                daemon = True
            )

            thread.start()

    # Buffers the TCP stream until complete newline-delimited JSON messages are received
    def handle_peer_connection(self, conn):

        try:

            buffer = ""

            while True:

                data = conn.recv(4096)

                if not data:
                    break

                buffer += data.decode()

                while "\n" in buffer:

                    line, buffer = buffer.split("\n", 1)

                    if not line:
                        continue

                    message = json.loads(line)

                    self.handle_peer_message(message)

        finally:

            conn.close()

    # Processes publications, heartbeats, election messages, and coordinator announcements
    def handle_peer_message(self, message):

        if not self.verify_peer_message(message):
            self.pretty_log(
                "PEER AUTH FAILED",
                {"From": message.get("sender", "unknown")}
            )
            return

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

            if not self.mark_seen(publication.message_id):

                self.pretty_log(
                    "DUPLICATE IGNORED",
                    {
                        "Message ID": publication.message_id,
                        "From": f"Broker {message['sender']}"
                    }
                )

                return

            receive_timestamp = self.update_clock(message["lamport_timestamp"])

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

            self.process_application_event(publication)

            self.deliver_local(publication)

            self.gossip_publication(
                publication, 
                exclude_peer = message["sender"]
            )

        elif message_type == "HEARTBEAT":

            sender = message.get("sender")

            if sender is None:
                print(
                    f"[{self.broker_id}] "
                    f"Invalid HEARTBEAT message: {message}"
                )
                return

            self.update_clock(message["lamport_timestamp"])

            if sender not in self.peer_status:
                return

            # --Only for Debugging--
            # print(f"DEBUG peer_status = {self.peer_status}")
            # print(f"DEBUG sender = {sender}")

            was_alive = self.peer_status[sender]["alive"]

            self.peer_status[sender]["alive"] = True
            self.peer_status[sender]["last_heartbeat"] = time.time()

            if not was_alive:
                self.pretty_log(
                    "BROKER RECOVERED",
                    {
                        "Broker": sender
                    }
                )

                self.send_state_sync(sender)

        elif message_type == "STATE_REQUEST":

            sender = message.get("sender")

            if sender is None:
                return

            self.update_clock(message["lamport_timestamp"])
            self.send_state_sync(sender)

        elif message_type == "STATE_SYNC":

            sender = message.get("sender")

            if sender is None:
                return

            self.update_clock(message["lamport_timestamp"])

            applied = self.apply_replicated_state(
                message.get("state", {})
            )

            if applied:
                self.pretty_log(
                    "STATE SYNCHRONIZED",
                    {
                        "From": f"Broker {sender}",
                        "State Version": self.state_version
                    }
                )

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

            for peer_id in self.peer_status:

                message = {
                    "type": "HEARTBEAT",
                    "sender": self.broker_id,
                    "lamport_timestamp": self.increment_clock()
                }

                self.send_peer_message(
                    peer_id,
                    message
                )

            time.sleep(self.heartbeat_interval)

    # Detects failed brokers when heartbeats exceed the timeout
    def monitor_peers(self):

        while True:

            current_time = time.time()

            for peer_id, status in self.peer_status.items():

                elapsed = current_time - status["last_heartbeat"]

                if (elapsed > self.heartbeat_timeout and status["alive"]):
                    
                    status["alive"] = False

                    self.pretty_log(
                        "BROKER FAILURE DETECTED",
                        {
                            "Broker": peer_id,
                            "Timeout": f"{elapsed:.1f} seconds"
                        }
                    )

                    if peer_id == self.leader_id:
                        self.pretty_log(
                            "LEADER FAILURE DETECTED",
                            {
                                "Leader": peer_id,
                                "Action": "Starting election"
                            }
                        )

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
