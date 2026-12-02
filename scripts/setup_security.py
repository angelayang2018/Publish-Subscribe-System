"""Create local TLS certificates and issue one bearer token per configured identity."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import subprocess

ROOT = Path(__file__).resolve().parents[1]
DEST = Path(os.environ.get("PUBSUB_SECURITY_DIR", Path.home() / ".pubsub/security")).expanduser()


def openssl(*args):
    subprocess.run(
        ["openssl", *map(str, args)], check=True, stdout=subprocess.DEVNULL,
    )


def generate_key(path):
    openssl("ecparam", "-name", "prime256v1", "-param_enc", "named_curve",
            "-genkey", "-noout", "-out", path)


def make_ca(name, renew):
    cert, key = (DEST / f"{name}-ca.{extension}" for extension in ("crt", "key"))
    if not cert.exists() or renew:
        config = DEST / f"{name}-ca.cnf"
        config.write_text(
            f"[req]\nprompt=no\ndistinguished_name=name\nx509_extensions=ca\n"
            f"[name]\nCN=PubSub {name} CA\n"
            "[ca]\nbasicConstraints=critical,CA:TRUE,pathlen:0\n"
            "keyUsage=critical,keyCertSign,cRLSign\nsubjectKeyIdentifier=hash\n"
        )
        generate_key(key)
        openssl("req", "-new", "-x509", "-key", key, "-config", config, "-sha256",
                "-days", "3650", "-out", cert)
        config.unlink()
    return cert, key


def issue(directory, purpose, name, alt_names, usages, ca, renew):
    cert, key = (directory / f"{purpose}.{extension}" for extension in ("crt", "key"))
    if cert.exists() and not renew:
        return
    request = directory / f"{purpose}.csr"
    extensions = directory / f"{purpose}.ext"
    extensions.write_text(
        "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n"
        f"extendedKeyUsage={usages}\nsubjectAltName={alt_names}\n"
        "subjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid:always\n"
    )
    generate_key(key)
    openssl("req", "-new", "-key", key, "-subj", f"/CN={name}", "-out", request)
    openssl("x509", "-req", "-in", request, "-CA", ca[0], "-CAkey", ca[1], "-CAcreateserial",
            "-days", "365", "-sha256", "-extfile", extensions, "-out", cert)
    request.unlink()
    extensions.unlink()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--renew-certificates", action="store_true")
    renew = parser.parse_args().renew_certificates
    os.umask(0o077)
    DEST.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (ROOT / "client-policy.json").open() as file:
        policies = json.load(file)
    if not all(re.fullmatch(r"[a-zA-Z0-9_-]+", identity) for identity in policies):
        raise ValueError("Client identities may contain letters, digits, hyphens, and underscores")

    with (ROOT / "servers.json").open() as file:
        brokers = list(json.load(file))
    if (not all(re.fullmatch(r"[a-zA-Z0-9_-]+", broker) for broker in brokers)
            or len({broker.lower() for broker in brokers}) != len(brokers)):
        raise ValueError("Broker IDs must be unique ignoring case and safe for hostnames")

    client_ca = make_ca("http", renew)
    peer_ca = make_ca("peer", renew)
    for broker in brokers:
        directory = DEST / f"broker-{broker.lower()}"
        directory.mkdir(exist_ok=True)
        peer_name = directory.name
        issue(directory, "peer", peer_name, f"DNS:{peer_name}", "serverAuth,clientAuth", peer_ca, renew)
        issue(directory, "http", peer_name, "DNS:localhost,IP:127.0.0.1", "serverAuth", client_ca, renew)

    tokens = DEST / "tokens"
    tokens.mkdir(exist_ok=True)
    clients = {}
    for identity, policy in policies.items():
        token_path = tokens / identity
        if not token_path.exists():
            token_path.write_text(secrets.token_urlsafe(32) + "\n")
        digest = hashlib.sha256(token_path.read_text().strip().encode()).hexdigest()
        clients[digest] = {"identity": identity, **policy}

    temporary = DEST / "clients.json.tmp"
    temporary.write_text(json.dumps(clients, indent=2) + "\n")
    temporary.replace(DEST / "clients.json")
    print(f"TLS certificates and client tokens are ready in {DEST}")


if __name__ == "__main__":
    main()
