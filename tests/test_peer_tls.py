import json
import os
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from broker import Broker
from tls import PeerTLS


CONFIG = {
    broker: {"host": "127.0.0.1", "tls_name": f"broker-{broker.lower()}",
             "peer_port": 9000 + index, "priority": index}
    for index, broker in enumerate("ABC", start=1)
}


@unittest.skipUnless(shutil.which("openssl"), "OpenSSL is required to generate test certificates")
class PeerTLSTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(directory.cleanup)
        cls.root = Path(directory.name)
        generator = Path(__file__).resolve().parents[1] / "scripts" / "generate_tls.py"
        for name in ("cluster", "untrusted"):
            subprocess.run([sys.executable, str(generator), str(cls.root / name)],
                           check=True, capture_output=True)

    def tls_environment(self, broker):
        identity = self.root / "cluster" / f"broker-{broker.lower()}"
        return {
            "PUBSUB_PEER_CA_FILE": str(identity.parent / "ca.crt"),
            "PUBSUB_PEER_CERT_FILE": str(identity / "tls.crt"),
            "PUBSUB_PEER_KEY_FILE": str(identity / "tls.key"),
            "PUBSUB_DATA_DIR": str(self.root / "db"),
            "PUBSUB_PEER_SECRET": "test-shared-secret",
            "PRETTY_LOGS": "0",
        }

    def setUp(self):
        with patch.dict(os.environ, self.tls_environment("B")):
            self.broker = Broker("B", CONFIG)
        self.addCleanup(self.broker.store.connection.close)
        with patch.dict(os.environ, self.tls_environment("A")):
            self.peer = PeerTLS(CONFIG)

    def connect(self):
        client, server = socket.socketpair()
        client.settimeout(2)
        thread = threading.Thread(target=self.broker.handle_peer_connection, args=(server,))
        thread.start()
        self.addCleanup(thread.join, 6)
        self.addCleanup(client.close)
        return client

    def advertise(self, connection, sender):
        message = {
            "type": "INTEREST", "sender": sender,
            "interests": {"sequence": 1, "topics": ["artist/test"]},
        }
        message["signature"] = self.broker.sign_peer_message(message)
        connection.sendall((json.dumps(message) + "\n").encode())
        return connection.recv(1)

    def test_trusted_peer_and_sender_identity(self):
        with self.peer.connect(self.connect(), "B") as connection:
            self.assertEqual(self.advertise(connection, "A"), b"1")
        self.assertIn("A", self.broker.peer_interests)
        with self.peer.connect(self.connect(), "B") as connection:
            self.assertEqual(self.advertise(connection, "C"), b"")
        self.assertNotIn("C", self.broker.peer_interests)

    def test_outbound_rejects_wrong_server_hostname(self):
        with self.assertRaises(ssl.SSLCertVerificationError):
            self.peer.connect(self.connect(), "C")

    def test_rejects_missing_and_untrusted_client_certificates(self):
        for identity in (None, self.root / "untrusted" / "broker-a"):
            with self.subTest(identity=identity):
                context = ssl.create_default_context(cafile=str(self.root / "cluster" / "ca.crt"))
                if identity is not None:
                    context.load_cert_chain(identity / "tls.crt", identity / "tls.key")
                try:
                    with context.wrap_socket(self.connect(), server_hostname="broker-b") as connection:
                        self.assertEqual(self.advertise(connection, "A"), b"")
                except (ssl.SSLError, ConnectionError):
                    pass
                self.assertNotIn("A", self.broker.peer_interests)

    def test_rejects_plaintext_peers(self):
        with self.connect() as connection:
            try:
                self.assertEqual(self.advertise(connection, "A"), b"")
            except ConnectionError:
                pass
        self.assertNotIn("A", self.broker.peer_interests)
