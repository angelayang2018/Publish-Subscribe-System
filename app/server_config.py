import json
import os
from pathlib import Path


def load_servers(profile="native"):
    if profile not in {"native", "compose"}:
        raise ValueError(f"Unknown broker configuration profile: {profile}")

    path = Path(os.environ.get(
        "PUBSUB_CONFIG", Path(__file__).resolve().parent.parent / "servers.json"
    ))
    with path.open(encoding="utf-8") as file:
        servers = json.load(file)

    # Existing custom configurations may already contain a single address set.
    return {
        broker_id: (
            settings if "host" in settings else {
                "priority": settings["priority"],
                "tls_name": settings["tls_name"],
                **settings[profile],
            }
        )
        for broker_id, settings in servers.items()
    }


def host_urls(scheme):
    urls = {}
    for broker_id, settings in load_servers().items():
        port = os.environ.get(f"PUBSUB_{broker_id}_PORT", settings["http_port"])
        urls[broker_id] = f"{scheme}://{settings['host']}:{port}"
    return urls
