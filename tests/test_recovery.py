import os
import sqlite3
import tempfile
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
        with restarted.storage.lock:
            watermarks = restarted.storage.watermarks()
        self.assertEqual(watermarks.get("A", 0), 0)
        self.publisher.send_peer_message = lambda _, message: restarted.receive_sync(message)
        self.publisher.reply_to_sync({"sender": "C", "watermarks": watermarks})
        self.assertEqual(restarted.storage.watermarks(), {"A": 2})
        self.assertCountEqual(restarted.get_messages("will"), [first, second])
        self.assertCountEqual(restarted.get_messages("will"), [first, second])
        self.assertEqual(restarted.acknowledge_messages("will", [first.message_id]), 1)
        self.assertEqual(restarted.acknowledge_messages("will", [first.message_id]), 0)
        self.publisher.reply_to_sync({"sender": "C", "watermarks": watermarks})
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
