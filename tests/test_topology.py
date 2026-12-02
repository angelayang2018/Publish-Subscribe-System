import unittest
from unittest.mock import patch

from topology import PeerTopology


class PeerTopologyTest(unittest.TestCase):
    def test_heartbeats_relay_interest_beyond_four_bounded_neighbors(self):
        members = "ABCDEFGHI"
        nodes = {broker: PeerTopology(broker, members, radius=2, interval=2) for broker in members}
        self.assertTrue(all(len(node.neighbors) == 4 for node in nodes.values()))
        self.assertNotIn("E", nodes["A"].neighbors)
        records = nodes["A"].heartbeat(["artist/example"])
        self.assertIn("A", nodes["C"].neighbors)
        nodes["C"].receive("A", records)
        nodes["E"].receive("C", nodes["C"].heartbeat([]))
        self.assertTrue(nodes["E"].interested("A", "artist/example"))
        self.assertFalse(nodes["E"].interested("A", "artist/other"))

        last_seen = nodes["E"].status["A"]["last_heartbeat"]
        with patch("topology.monotonic", return_value=last_seen + nodes["E"].timeout + 1):
            nodes["E"].receive("C", nodes["C"].heartbeat([]))
            self.assertIn("A", dict(nodes["E"].expire()))
