import hashlib
import hmac
import json
import math
import socket
import threading
import uuid
from collections import OrderedDict
from contextlib import contextmanager
from copy import deepcopy
from pathlib import Path

import time
import random

import os

from broker_store import BrokerStore
from tls import PeerTLS
from models import (
    Publication, PublishRequest, Subscription,
    TrackStartedEvent, JamMemberJoinedEvent, JamMemberLeftEvent
)

class Broker:
    def __init__(self, broker_id: str, config: dict):

        self.broker_id = broker_id
        self.config = config
        self.peer_tls = PeerTLS(config)

        self.host = config[broker_id].get("bind_host", config[broker_id]["host"])
        self.peer_port = config[broker_id]["peer_port"]
        self.priority = config[broker_id]["priority"]

        self.state_dir = (
            Path(__file__).resolve().parent.parent
            / "state"
        )
        self.state_dir = Path(os.environ.get("PUBSUB_DATA_DIR", self.state_dir))
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.legacy_state_path = self.state_dir / f"broker_{broker_id}.json"
        self.store = BrokerStore(self.state_dir / f"broker_{broker_id}.sqlite3")
        self.replay_interval = max(0.25, float(os.environ.get("PUBSUB_REPLAY_INTERVAL", "2")))
        self.replay_batch_size = 100
        self.replayed_publications = 0
        self.peer_bytes_sent = {}
        self.peer_bytes_received = {}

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
        self.seen_messages = OrderedDict()
        self.publication_ttl = max(1, int(os.environ.get("PUBLICATION_TTL", "60")))
        self.max_seen_messages = max(1, int(os.environ.get("MAX_SEEN_MESSAGES", "50000")))
        self.seen_cache_evictions = 0
        self.peer_interests = {}
        self.interest_sequence = 0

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

        self.migrate_legacy_state()
        self.load_state()
        self.persist_state()

    def migrate_legacy_state(self):
        if self.store.load_state() is not None or not self.legacy_state_path.exists():
            return

        state = json.loads(self.legacy_state_path.read_text(encoding="utf-8"))
        with self.store.connection:
            for topic, subscribers in state.pop("subscriptions", {}).items():
                for subscriber_id in subscribers:
                    self.store.subscribe(topic, subscriber_id)
            for subscriber_id, publications in state.pop("message_queues", {}).items():
                for item in publications:
                    self.store.enqueue(subscriber_id, Publication.model_validate(item))
            state.pop("seen_messages", None)
            self.store.save_state(state)

    def load_state(self):
        state = self.store.load_state() or {}
        self.subscriptions = {}
        for topic, subscriber_id in self.store.subscriptions():
            self.subscriptions.setdefault(topic, set()).add(subscriber_id)
        self.message_queues = {}
        for subscriber_id, payload in self.store.pending():
            self.message_queues.setdefault(subscriber_id, []).append(Publication.model_validate_json(payload))

        self.current_activity = state.get("current_activity", {})
        self.jam_hosts = state.get("jam_hosts", {})
        self.jam_members = {
            jam_id: set(members) for jam_id, members in state.get("jam_members", {}).items()
        }
        self.jam_current_track = state.get("jam_current_track", {})
        self.state_version = state.get("state_version", 0)
        self.logical_clock = max(self.logical_clock, state.get("logical_clock", 0))
        self.dropped_messages = state.get("dropped_messages", 0)

    def save_state(self):
        self.store.save_state({
            "current_activity": self.current_activity,
            "jam_hosts": self.jam_hosts,
            "jam_members": {jam_id: sorted(members) for jam_id, members in self.jam_members.items()},
            "jam_current_track": self.jam_current_track,
            "state_version": self.state_version,
            "logical_clock": self.logical_clock,
            "dropped_messages": self.dropped_messages,
        })

    def persist_state(self):
        with self.state_transaction():
            self.save_state()

    @contextmanager
    def state_transaction(self):
        with self.state_lock:
            try:
                with self.store.connection:
                    yield
            except Exception:
                self.load_state()
                raise

    def accept_publication(self, publication, replay=False):
        if publication.origin_broker not in self.config or not (
            publication.sequence is not None and 0 < publication.sequence < 2**63
        ):
            return False

        if not self.store.append(publication):
            return False

        self.process_application_event(publication)
        self.deliver_local(publication)
        if replay:
            self.replayed_publications += 1
        return True

    # Prunes expired duplicate-cache entries even on idle brokers.
    def start_persistence_system(self):
        thread = threading.Thread(
            target = self.persistence_loop,
            daemon = True
        )
        thread.start()

    def persistence_loop(self):
        while True:
            time.sleep(self.state_persist_interval)
            with self.state_lock:
                self.prune_seen_messages()

    # Exports only application state that should converge across brokers
    def export_replicated_state(self):
        with self.state_lock:
            return {
                "state_version": self.state_version,
                "current_activity": deepcopy(self.current_activity),
                "jam_hosts": self.jam_hosts.copy(),
                "jam_members": {
                    jam_id: sorted(list(members))
                    for jam_id, members in self.jam_members.items()
                },
                "jam_current_track": deepcopy(self.jam_current_track)
            }

    # Applies newer replicated application state received after recovery
    def apply_replicated_state(self, state):
        remote_version = int(
            state.get("state_version", 0)
        )

        with self.state_transaction():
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
            self.save_state()

        return True

    # Requests replicated state after startup so recovered brokers can catch up
    def start_state_sync_system(self):
        thread = threading.Thread(
            target = self.delayed_state_sync,
            daemon = True
        )
        thread.start()
        threading.Thread(target=self.replay_loop, daemon=True).start()

    def replay_loop(self):
        while True:
            with self.state_lock:
                positions = self.store.positions()
            request = {
                "type": "REPLAY_REQUEST",
                "sender": self.broker_id,
                "positions": positions,
            }
            for peer_id, status in self.peer_status.items():
                if status["alive"]:
                    self.send_peer_message(peer_id, request)
            time.sleep(self.replay_interval)

    def send_replay_batch(self, peer_id, positions):
        if peer_id not in self.peer_status or not isinstance(positions, dict):
            return
        with self.state_lock:
            batch = []
            for origin in self.config:
                after = positions.get(origin, 0)
                if type(after) is int and 0 <= after < 2**63:
                    batch.extend(self.store.missing_batch(origin, after, self.replay_batch_size))
        if batch:
            self.send_peer_message(peer_id, {
                "type": "REPLAY_BATCH",
                "sender": self.broker_id,
                "publications": batch,
            })

    def receive_replay_batch(self, sender, batch):
        if sender not in self.peer_status or not isinstance(batch, list):
            return
        if len(batch) > self.replay_batch_size * len(self.config):
            return
        publications = [Publication.model_validate(entry) for entry in batch]
        with self.state_transaction():
            accepted = 0
            for publication in publications:
                if self.accept_publication(publication, replay=True):
                    self.update_clock(publication.lamport_timestamp)
                    accepted += 1
            if accepted:
                self.save_state()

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

    def prune_seen_messages(self):
        now = time.time()
        expired = [
            message_id for message_id, expires_at in self.seen_messages.items()
            if expires_at <= now
        ]
        for message_id in expired:
            del self.seen_messages[message_id]

    # Records an unexpired publication once, within the configured cache capacity.
    def mark_seen(self, message_id, expires_at):
        with self.state_lock:
            now = time.time()
            if expires_at <= now or self.seen_messages.get(message_id, 0) > now:
                return False

            self.seen_messages.pop(message_id, None)
            if len(self.seen_messages) >= self.max_seen_messages:
                _, evicted_expiration = self.seen_messages.popitem(last=False)
                if evicted_expiration > now:
                    self.seen_cache_evictions += 1
            self.seen_messages[message_id] = expires_at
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
            self.prune_seen_messages()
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
                "peer_send_retries": self.peer_send_retries,
                "publication_ttl_seconds": self.publication_ttl,
                "seen_cache_size": len(self.seen_messages),
                "max_seen_messages": self.max_seen_messages,
                "seen_cache_evictions": self.seen_cache_evictions,
                "replay_positions": self.store.positions(),
                "replayed_publications": self.replayed_publications,
                "peer_bytes_sent": dict(self.peer_bytes_sent),
                "peer_bytes_received": dict(self.peer_bytes_received)
            }

    # Hanldes subscriptions and publishes Jam membership when a user joins a session
    def subscribe(self, subscription: Subscription):
        topic = subscription.topic
        subscriber_id  = subscription.subscriber_id

        with self.state_transaction():
            if topic not in self.subscriptions:
                self.subscriptions[topic] = set()

            first_subscriber = not self.subscriptions[topic]
            already_subscribed = (
                subscriber_id in self.subscriptions[topic]
            )

            self.subscriptions[topic].add(subscriber_id)
            self.store.subscribe(topic, subscriber_id)

            if subscriber_id not in self.message_queues:
                self.message_queues[subscriber_id] = []

        if first_subscriber:
            self.advertise_interests()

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

        with self.state_transaction():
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
            self.store.unsubscribe(topic, subscriber_id)
            last_subscriber = not self.subscriptions[topic]

        if last_subscriber:
            self.advertise_interests()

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

        first_subscriber = False
        expires_at = time.time() + self.publication_ttl

        with self.state_transaction():
            if request.message.event_type == "jam_invite":
                message = request.message
                session_topic = f"jam_session/{message.jam_id}"
                subscribers = self.subscriptions.setdefault(session_topic, set())
                first_subscriber = not subscribers
                subscribers.add(message.host)
                self.store.subscribe(session_topic, message.host)

            publication = Publication(
                message_id=str(uuid.uuid4()),
                topic=request.topic,
                message=request.message,
                origin=request.origin,
                lamport_timestamp=self.increment_clock(),
                origin_broker=self.broker_id,
                sequence=self.store.next_sequence(self.broker_id)
            )
            self.accept_publication(publication)
            self.save_state()

        self.mark_seen(publication.message_id, expires_at)
        if first_subscriber:
            self.advertise_interests()

        if publication.message.event_type == "new_release":
            self.forward_to_interested_peers(publication, expires_at)
        else:
            # Activity and Jam events also maintain application state on every broker.
            self.gossip_publication(publication, expires_at)


        return publication

    # Gets queued publications and clear them after retrieval
    def get_messages(self, subscriber_id: str):
        with self.state_transaction():
            if subscriber_id not in self.message_queues:
                return []

            messages = self.message_queues[subscriber_id]

            # Clear subscriber's queued publications after retrieving them
            self.message_queues[subscriber_id] = []
            self.store.drain(subscriber_id)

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
                    self.store.drop_oldest(subscriber_id)
                    self.dropped_messages += 1

                queue.append(publication)
                self.store.enqueue(subscriber_id, publication)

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

                    subscribers = self.subscriptions.get(session_topic, set())
                    if host in subscribers:
                        subscribers.remove(host)
                        self.store.unsubscribe(session_topic, host)
        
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

    def interest_snapshot(self):
        with self.state_lock:
            self.interest_sequence = max(time.time_ns(), self.interest_sequence + 1)
            return {
                "sequence": self.interest_sequence,
                "topics": sorted(topic for topic, subscribers in self.subscriptions.items() if subscribers)
            }

    def advertise_interests(self):
        snapshot = self.interest_snapshot()
        for peer_id in self.peer_status:
            self.send_peer_message(peer_id, {
                "type": "INTEREST",
                "sender": self.broker_id,
                "interests": snapshot
            })

    def record_peer_interests(self, sender, snapshot):
        if sender not in self.peer_status or not isinstance(snapshot, dict):
            return False

        sequence = snapshot.get("sequence")
        topics = snapshot.get("topics")
        if type(sequence) is not int or not isinstance(topics, list):
            return False
        if any(not isinstance(topic, str) for topic in topics):
            return False

        with self.state_lock:
            previous = self.peer_interests.get(sender)
            if previous is None or sequence > previous[0]:
                self.peer_interests[sender] = (sequence, set(topics), time.monotonic())
        return True

    def forward_to_interested_peers(self, publication, expires_at):
        freshness_limit = time.monotonic() - self.heartbeat_timeout
        with self.state_lock:
            targets = []
            for peer_id, status in self.peer_status.items():
                if not status["alive"]:
                    continue
                interests = self.peer_interests.get(peer_id)
                if interests is None or interests[2] <= freshness_limit or publication.topic in interests[1]:
                    targets.append(peer_id)

        # In the full mesh, send once to each interested peer and each peer whose
        # interests are unknown. A direct recipient does not forward the publication.
        for peer_id in targets:
            self.send_publication(peer_id, publication, expires_at, forward=False)

    def send_publication(self, peer_id, publication, expires_at, forward):
        if expires_at <= time.time():
            return False

        message = {
            "type": "PUBLICATION",
            "sender": self.broker_id,
            "lamport_timestamp": self.increment_clock(),
            "data": publication.model_dump(),
            "expires_at": expires_at,
            "forward": forward
        }
        sent = self.send_peer_message(peer_id, message)
        if sent:
            self.pretty_log(
                "GOSSIP SENT" if forward else "PUBLICATION ROUTED",
                {
                    "Message ID": publication.message_id,
                    "To": f"Broker {peer_id}",
                    "Topic": publication.topic,
                    "Lamport": message["lamport_timestamp"]
                }
            )
        return sent

    # Gossip forwards a publication to one reachable peer while avoiding the immediate sender
    def gossip_publication(self, publication, expires_at, exclude_peer=None):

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

            if self.send_publication(peer_id, publication, expires_at, forward=True):
                successful_sends += 1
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
                if message.get("expires_at", math.inf) <= time.time():
                    return False
                with socket.create_connection(
                    (
                        peer["host"],
                        peer["peer_port"]
                    ),
                    timeout = 2
                ) as transport, self.peer_tls.connect(transport, peer_id) as sock:
                    data = (json.dumps(outbound) + "\n").encode()
                    sock.sendall(data)
                    self.record_peer_bytes(self.peer_bytes_sent, message["type"], len(data))
                    if message["type"] == "INTEREST":
                        ack = sock.recv(1)
                        self.record_peer_bytes(self.peer_bytes_received, "INTEREST_ACK", len(ack))
                        return ack == b"1"

                return True

            except Exception:
                if attempt + 1 < attempts:
                    time.sleep(0.05 * (attempt + 1))

        return False

    def record_peer_bytes(self, counters, message_type, count):
        with self.state_lock:
            counters[message_type] = counters.get(message_type, 0) + count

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
            conn.settimeout(5)
            conn, peer_names = self.peer_tls.accept(conn)
            buffer = b""

            while True:

                data = conn.recv(4096)

                if not data:
                    break

                buffer += data

                while b"\n" in buffer:

                    line, buffer = buffer.split(b"\n", 1)

                    if not line:
                        continue

                    message = json.loads(line)
                    if not isinstance(message, dict):
                        return
                    if not self.peer_tls.allows_sender(peer_names, message.get("sender")):
                        return
                    message_type = message.get("type", "UNKNOWN")
                    if not isinstance(message_type, str):
                        return
                    self.record_peer_bytes(self.peer_bytes_received, message_type, len(line) + 1)

                    if self.handle_peer_message(message):
                        conn.sendall(b"1")
                        self.record_peer_bytes(self.peer_bytes_sent, "INTEREST_ACK", 1)

        except (OSError, ValueError):
            # Failed handshakes and invalid or incomplete peer requests are discarded.
            return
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

            expires_at = message.get("expires_at")
            if type(expires_at) not in (int, float) or not math.isfinite(expires_at):
                return
            if expires_at <= time.time():
                return

            publication = Publication(
                **message["data"]
            )

            with self.state_transaction():
                receive_timestamp = self.update_clock(message["lamport_timestamp"])
                already_seen = self.seen_messages.get(publication.message_id, 0) > time.time()
                if already_seen or not self.accept_publication(publication):
                    self.pretty_log("DUPLICATE OR INVALID PUBLICATION IGNORED", {
                        "Message ID": publication.message_id,
                        "From": message.get("sender")
                    })
                    return
                self.save_state()

            self.mark_seen(publication.message_id, expires_at)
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

            if message.get("forward"):
                self.gossip_publication(
                    publication,
                    expires_at,
                    exclude_peer=message["sender"]
                )

        elif message_type == "INTEREST":
            return self.record_peer_interests(message.get("sender"), message.get("interests"))

        elif message_type == "REPLAY_REQUEST":
            self.send_replay_batch(message.get("sender"), message.get("positions"))

        elif message_type == "REPLAY_BATCH":
            self.receive_replay_batch(message.get("sender"), message.get("publications"))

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

            self.record_peer_interests(sender, message.get("interests"))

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

            interests = self.interest_snapshot()
            for peer_id in self.peer_status:

                message = {
                    "type": "HEARTBEAT",
                    "sender": self.broker_id,
                    "lamport_timestamp": self.increment_clock(),
                    "interests": interests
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
