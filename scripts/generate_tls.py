"""Create development certificates for brokers A, B, and C using OpenSSL."""

import argparse
import os
import subprocess
import tempfile
from pathlib import Path


def openssl(root, *args):
    subprocess.run(
        ["openssl", *args], cwd=root, check=True, stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE, text=True
    )


def generate(root):
    (root / "ca.cnf").write_text(
        "[req]\n"
        "distinguished_name = dn\n"
        "x509_extensions = ca\n"
        "prompt = no\n"
        "[dn]\n"
        "CN = PubSub Development CA\n"
        "[ca]\n"
        "basicConstraints = critical,CA:TRUE,pathlen:0\n"
        "keyUsage = critical,keyCertSign,cRLSign\n"
        "subjectKeyIdentifier = hash\n"
    )
    openssl(root, "req", "-x509", "-newkey", "rsa:3072", "-nodes", "-sha256",
            "-days", "365", "-keyout", "ca.key", "-out", "ca.crt", "-config", "ca.cnf")
    for serial, broker in enumerate("abc", 1):
        hostname = f"broker-{broker}"
        (root / hostname).mkdir()
        (root / "leaf.cnf").write_text(
            "basicConstraints = critical,CA:FALSE\n"
            "keyUsage = critical,digitalSignature,keyEncipherment\n"
            "extendedKeyUsage = serverAuth,clientAuth\n"
            f"subjectAltName = DNS:{hostname},DNS:localhost,IP:127.0.0.1\n"
            "subjectKeyIdentifier = hash\n"
            "authorityKeyIdentifier = keyid,issuer\n"
        )
        openssl(root, "req", "-new", "-newkey", "rsa:2048", "-nodes", "-sha256",
                "-subj", f"/CN={hostname}", "-keyout", f"{hostname}/tls.key", "-out", "leaf.csr")
        openssl(root, "x509", "-req", "-in", "leaf.csr", "-CA", "ca.crt", "-CAkey", "ca.key",
                "-set_serial", str(serial), "-days", "365", "-sha256", "-extfile", "leaf.cnf",
                "-out", f"{hostname}/tls.crt")

    for name in ("leaf.cnf", "leaf.csr", "ca.cnf"):
        (root / name).unlink()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", nargs="?", type=Path, default=Path("certs"))
    args = parser.parse_args()
    destination = args.directory.resolve()
    if destination.exists():
        parser.error(f"{destination} already exists")
    destination.parent.mkdir(parents=True, exist_ok=True)
    os.umask(0o077)
    try:
        with tempfile.TemporaryDirectory(dir=destination.parent) as temporary:
            root = Path(temporary) / "certs"
            root.mkdir()
            generate(root)
            root.rename(destination)
    except subprocess.CalledProcessError as error:
        parser.exit(1, error.stderr)
    print(f"Created development certificates in {destination}")


if __name__ == "__main__":
    main()
