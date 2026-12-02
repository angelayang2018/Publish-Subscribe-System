import hashlib
import json
import os
from dataclasses import dataclass
from pathlib import Path
import ssl

from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer


def security_dir():
    return Path(os.environ.get("PUBSUB_SECURITY_DIR", Path.home() / ".pubsub/security")).expanduser()


def peer_name(broker_id):
    return f"broker-{broker_id.lower()}"


def certificate_dir(broker_id):
    return Path(os.environ.get("BROKER_CERT_DIR", security_dir() / peer_name(broker_id)))


def peer_contexts(broker_id):
    ca = os.environ.get("PEER_CA_FILE", security_dir() / "peer-ca.crt")
    directory = certificate_dir(broker_id)
    outgoing = ssl.create_default_context(ssl.Purpose.SERVER_AUTH, cafile=ca)
    outgoing.hostname_checks_common_name = False
    incoming = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH, cafile=ca)
    incoming.verify_mode = ssl.CERT_REQUIRED
    for context in (incoming, outgoing):
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(directory / "peer.crt", directory / "peer.key")
    return incoming, outgoing


def require_access(condition):
    if not condition:
        raise HTTPException(status_code=403, detail="Access denied")


def topic_allowed(topic, patterns):
    return any(
        topic.startswith(pattern[:-1]) if pattern.endswith("/*") else topic == pattern
        for pattern in patterns
    )


@dataclass(frozen=True)
class Client:
    identity: str
    publish: tuple[str, ...]
    subscribe: tuple[str, ...]


class ClientAccess:
    def __init__(self):
        file = Path(os.environ.get("CLIENT_ACL_FILE", security_dir() / "clients.json"))
        with file.open() as source:
            self.clients = {
                digest: Client(entry["identity"], tuple(entry["publish"]), tuple(entry["subscribe"]))
                for digest, entry in json.load(source).items()
            }

    def authenticate(
        self, request: Request,
        credentials: HTTPAuthorizationCredentials | None = Depends(HTTPBearer(auto_error=False)),
    ) -> Client:
        if request.url.scheme != "https":
            raise HTTPException(status_code=400, detail="HTTPS is required")
        if credentials:
            digest = hashlib.sha256(credentials.credentials.encode()).hexdigest()
            client = self.clients.get(digest)
            if client:
                return client
        raise HTTPException(status_code=401, detail="Invalid or missing API token",
                            headers={"WWW-Authenticate": "Bearer"})
