import os
import ssl


def https_context():
    return ssl.create_default_context(cafile=os.environ.get("PUBSUB_CA_FILE"))


def http_scheme():
    scheme = os.environ.get("PUBSUB_HTTP_SCHEME", "https")
    if scheme not in {"http", "https"}:
        raise ValueError("PUBSUB_HTTP_SCHEME must be https or http")
    return scheme


class PeerTLS:
    def __init__(self, config):
        ca, certificate, key = (
            os.environ.get(variable) for variable in (
                "PUBSUB_PEER_CA_FILE", "PUBSUB_PEER_CERT_FILE", "PUBSUB_PEER_KEY_FILE"
            )
        )
        self.client = self.server = None
        if not any((ca, certificate, key)):
            return
        if not all((ca, certificate, key)):
            raise ValueError("Peer TLS requires a CA file, certificate file, and key file")

        self.names = {
            broker: settings.get("tls_name", settings["host"]).lower()
            for broker, settings in config.items()
        }
        if len(set(self.names.values())) != len(self.names):
            raise ValueError("Each broker requires a distinct TLS name")

        self.client = ssl.create_default_context(ssl.Purpose.SERVER_AUTH, cafile=ca)
        self.client.hostname_checks_common_name = False
        self.server = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH, cafile=ca)
        self.server.verify_mode = ssl.CERT_REQUIRED
        for context in (self.client, self.server):
            context.minimum_version = ssl.TLSVersion.TLSv1_2
            context.load_cert_chain(certificate, key)

    def connect(self, sock, peer_id):
        if self.client is None:
            return sock
        return self.client.wrap_socket(sock, server_hostname=self.names[peer_id])

    def accept(self, sock):
        if self.server is None:
            return sock, None
        connection = self.server.wrap_socket(sock, server_side=True)
        names = frozenset(
            value.lower() for kind, value in connection.getpeercert().get("subjectAltName", ())
            if kind == "DNS"
        )
        return connection, names

    def allows_sender(self, names, sender):
        if names is None:
            return True
        return isinstance(sender, str) and self.names.get(sender) in names
