import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from broker import Broker
from models import NewReleaseEvent, Publication, Subscription


CONFIG = {
    broker: {"host": "127.0.0.1", "peer_port": 9000 + priority, "priority": priority}
    for priority, broker in enumerate("ABC", start=1)
}


def publication(sequence):
    return Publication(
        origin_broker="A",
        sequence=sequence,
        message_id=f"message-{sequence}",
        topic="artist/example",
        origin="example",
        lamport_timestamp=sequence,
        message=NewReleaseEvent(event_type="new_release", track_name="Example", artist="Example"),
    )


class BrokerRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        env = patch.dict(os.environ, PUBSUB_DATA_DIR=self.directory.name, PRETTY_LOGS="0")
        env.start()
        self.addCleanup(env.stop)
        self.subscription = Subscription(subscriber_id="subscriber", topic="artist/example")

    def broker(self):
        broker = Broker("C", CONFIG)
        self.addCleanup(broker.store.connection.close)
        return broker

    def test_gap_and_pending_deliveries_survive_restart(self):
        broker = self.broker()
        with patch.object(broker, "advertise_interests"):
            broker.subscribe(self.subscription)

        broker.receive_replay_batch("A", [publication(2).model_dump()])
        self.assertEqual(broker.store.positions().get("A", 0), 0)

        recovered = self.broker()
        recovered.receive_replay_batch("B", [publication(1).model_dump(), publication(2).model_dump()])
        self.assertEqual(recovered.store.positions(), {"A": 2})
        self.assertEqual(
            [item.message_id for item in recovered.get_messages("subscriber")],
            ["message-2", "message-1"],
        )
        self.assertEqual(self.broker().get_messages("subscriber"), [])

    def test_legacy_state_imports_once(self):
        path = Path(self.directory.name) / "broker_C.json"
        path.write_text(json.dumps({
            "subscriptions": {"artist/example": ["subscriber"]},
            "message_queues": {
                "subscriber": [publication(1).model_dump(exclude={"origin_broker", "sequence"})]
            },
        }))
        broker = self.broker()
        self.assertEqual(broker.subscriptions, {"artist/example": {"subscriber"}})
        self.assertEqual(len(broker.get_messages("subscriber")), 1)
        self.assertEqual(self.broker().get_messages("subscriber"), [])
