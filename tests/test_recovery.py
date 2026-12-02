import os
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

from broker import Broker
from models import Publication, PublishRequest, Subscription


CONFIG = {
    "A": {"host": "127.0.0.1", "peer_port": 9101, "priority": 1},
    "B": {"host": "127.0.0.1", "peer_port": 9102, "priority": 2},
    "C": {"host": "127.0.0.1", "peer_port": 9103, "priority": 3},
}
REQUEST = PublishRequest(
    topic="artist/example", origin="artist",
    message={"event_type": "new_release", "track_name": "Example", "artist": "Example"},
)


class PublicationRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.directory = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, {"BROKER_DATA_DIR": self.directory, "PRETTY_LOGS": "0"}))
        self.publisher = self.broker("A")
        self.subscriber = self.broker("C")
        self.subscriber.subscribe(Subscription(topic=REQUEST.topic, subscriber_id="will"))

    def broker(self, name):
        broker = Broker(name, CONFIG)
        self.addCleanup(broker.storage.db.close)
        broker.gossip_publication = lambda *args, **kwargs: None
        return broker

    def test_recovery_fills_gap_and_preserves_inbox_across_restart(self):
        first = self.publisher.publish(REQUEST)
        second = self.publisher.publish(REQUEST)
        self.subscriber.accept_remote(second, second.lamport_timestamp)

        restarted = self.broker("C")
        self.assertEqual(restarted.storage.cursor("A"), 0)
        request = {"sender": "C", "after": 0, "topics": [REQUEST.topic]}
        self.publisher.send_peer_message = lambda _, message: restarted.receive_sync(message)
        self.publisher.reply_to_sync(request)
        self.assertEqual(restarted.storage.cursor("A"), 2)
        self.assertCountEqual(restarted.get_messages("will"), [first, second])
        self.assertCountEqual(restarted.get_messages("will"), [first, second])
        self.assertEqual(restarted.acknowledge_messages("will", [first.message_id]), 1)
        self.assertEqual(restarted.acknowledge_messages("will", [first.message_id]), 0)
        self.publisher.reply_to_sync(request)
        self.assertEqual(self.broker("C").get_messages("will"), [second])
        self.assertEqual(self.broker("A").publish(REQUEST).origin_sequence, 3)

    def test_gossip_delivers_only_once(self):
        publication = self.publisher.publish(REQUEST)
        message = {
            "type": "PUBLICATION",
            "sender": "A",
            "lamport_timestamp": publication.lamport_timestamp,
            "data": publication.model_dump(),
        }
        self.subscriber.handle_peer_message(message)
        self.subscriber.handle_peer_message(message)
        self.assertEqual(self.subscriber.get_messages("will"), [publication])

    def test_conflicting_sequence_rolls_back(self):
        publication = self.publisher.publish(REQUEST)
        self.subscriber.accept_remote(publication, publication.lamport_timestamp)
        conflicting = Publication.model_validate({**publication.model_dump(), "message_id": "conflict"})
        with self.assertRaises(sqlite3.IntegrityError) as error:
            self.subscriber.accept_remote(conflicting, conflicting.lamport_timestamp)
        self.assertIn("UNIQUE constraint", str(error.exception))
        self.assertEqual(self.subscriber.get_messages("will"), [publication])

    def test_ack_is_scoped_to_one_subscriber(self):
        self.subscriber.subscribe(Subscription(topic=REQUEST.topic, subscriber_id="alex"))
        publication = self.publisher.publish(REQUEST)
        self.subscriber.accept_remote(publication, publication.lamport_timestamp)
        with self.subscriber.storage.transaction():
            self.subscriber.storage.enqueue(publication)
        self.assertEqual(self.subscriber.get_messages("will"), [publication])
        self.assertEqual(self.subscriber.acknowledge_messages("will", [publication.message_id] * 2), 1)
        self.assertEqual(self.subscriber.get_messages("will"), [])
        self.assertEqual(self.subscriber.get_messages("alex"), [publication])

    def test_migrates_existing_pending_deliveries(self):
        publication = self.publisher.publish(REQUEST)
        with sqlite3.connect(os.path.join(self.directory, "broker-B.sqlite3")) as old_db:
            old_db.execute("""
                CREATE TABLE delivery_queue (id INTEGER PRIMARY KEY, subscriber TEXT, payload TEXT)
            """)
            old_db.executemany(
                "INSERT INTO delivery_queue (subscriber, payload) VALUES (?, ?)",
                [("will", publication.model_dump_json())] * 2,
            )
        upgraded = self.broker("B")
        self.assertEqual(upgraded.get_messages("will"), [publication])
        self.assertEqual(upgraded.acknowledge_messages("will", [publication.message_id]), 1)
        self.assertEqual(self.broker("B").get_messages("will"), [])

    def test_sync_filters_topics_and_retries_after_inbox_fills(self):
        self.subscriber.storage.inbox_limit = 1
        other = self.publisher.publish(REQUEST.model_copy(update={"topic": "artist/other"}))
        first = self.publisher.publish(REQUEST)
        second = self.publisher.publish(REQUEST)
        batches = []

        def receive(_, message):
            batches.append(message)
            self.subscriber.receive_sync(message)

        self.publisher.send_peer_message = receive
        request = {"sender": "C", "after": 0, "topics": [REQUEST.topic]}
        self.publisher.reply_to_sync(request)
        self.assertEqual([entry["message_id"] for entry in batches[0]["publications"]],
                         [first.message_id, second.message_id])
        self.assertEqual(self.subscriber.storage.cursor("A"), first.origin_sequence)
        self.assertEqual(self.subscriber.get_messages("will"), [first])
        self.assertEqual(self.subscriber.acknowledge_messages("will", [first.message_id]), 1)
        self.publisher.reply_to_sync({**request, "after": first.origin_sequence})
        self.assertEqual(self.subscriber.get_messages("will"), [second])
        self.assertNotIn(other, list(self.subscriber.storage.history()))
        self.assertEqual(self.subscriber.storage.cursor("A"), second.origin_sequence)

    def test_backpressure_rolls_back_publish_and_sequence(self):
        from storage import CapacityExceeded

        self.publisher.storage.inbox_limit = 1
        self.publisher.subscribe(Subscription(topic=REQUEST.topic, subscriber_id="will"))
        first = self.publisher.publish(REQUEST)
        with self.assertRaises(CapacityExceeded):
            self.publisher.publish(REQUEST)
        self.assertEqual(self.publisher.get_messages("will"), [first])
        self.publisher.acknowledge_messages("will", [first.message_id])
        self.assertEqual(self.publisher.publish(REQUEST).origin_sequence, first.origin_sequence + 1)

    def test_retention_prunes_log_without_removing_pending_deliveries(self):
        self.publisher.subscribe(Subscription(topic=REQUEST.topic, subscriber_id="will"))
        now = time.time()
        with patch("time.time", return_value=now):
            first = self.publisher.publish(REQUEST)
        self.publisher.storage.retention = 10
        with patch("time.time", return_value=now + 11), self.publisher.storage.transaction():
            self.publisher.storage.prune("A")
            through, batch = self.publisher.storage.scan("A", 0, limit=64)
            self.assertEqual((through, batch), (first.origin_sequence, []))
            self.assertFalse(self.publisher.storage.accept(first))
        self.assertEqual(self.publisher.get_messages("will"), [first])
        with patch("time.time", return_value=now + 12):
            self.assertEqual(self.publisher.publish(REQUEST).origin_sequence, first.origin_sequence + 1)

    def test_fast_path_skips_broker_without_topic_interest(self):
        self.publisher.topology.receive("B", {"B": {"version": 1, "topics": []}})
        self.publisher.topology.receive("C", {"C": {"version": 1, "topics": [REQUEST.topic]}})
        publication = self.publisher.publish(REQUEST)
        sent = []
        self.publisher.send_peer_message = lambda peer, message: sent.append((peer, message)) or True
        with patch("broker.random.shuffle"):
            Broker.gossip_publication(self.publisher, publication)
        self.assertEqual([peer for peer, _ in sent], ["C"])

    def test_full_log_rejects_new_publications_until_expiry(self):
        from storage import CapacityExceeded

        self.publisher.storage.log_limit = 1
        self.publisher.storage.retention = 10
        first = self.publisher.publish(REQUEST)
        with self.assertRaises(CapacityExceeded):
            self.publisher.publish(REQUEST)
        with patch("time.time", return_value=first.created_at + 11):
            replacement = self.publisher.publish(REQUEST)
        self.assertEqual(replacement.origin_sequence, first.origin_sequence + 1)
        self.assertEqual(list(self.publisher.storage.history()), [replacement])

    def test_stale_interest_summary_does_not_skip_a_new_subscription(self):
        topic = "artist/new"
        publication = self.publisher.publish(REQUEST.model_copy(update={"topic": topic}))
        batches = []
        self.publisher.send_peer_message = lambda _, message: batches.append(message)
        self.publisher.reply_to_sync({"sender": "C", "after": 0, "topics": [REQUEST.topic]})
        self.subscriber.subscribe(Subscription(topic=topic, subscriber_id="will"))
        self.subscriber.receive_sync(batches[0])
        self.assertEqual(self.subscriber.storage.cursor("A"), 0)
        self.publisher.reply_to_sync({"sender": "C", "after": 0, "topics": [REQUEST.topic, topic]})
        self.subscriber.receive_sync(batches[1])
        self.assertEqual(self.subscriber.get_messages("will"), [publication])
