import json
import os
from pathlib import Path
from typing import Annotated

from fastapi import Depends, FastAPI, Response
from fastapi.responses import JSONResponse

from broker import Broker
from models import Acknowledgment, PublishRequest, Subscription
from security import Client, ClientAccess, require_access, topic_allowed
from storage import CapacityExceeded, PayloadTooLarge

# FastAPI provides the client-facing HTTP interface for one broker process
access = ClientAccess()
Authenticated = Annotated[Client, Depends(access.authenticate)]
app = FastAPI(dependencies=[Depends(access.authenticate)])

config_path = (
    Path(__file__).resolve().parent.parent
    / "servers.json"
)

with open(config_path, "r") as file:
    config = json.load(file)

for peer_id, peer in config.items():
    peer["host"] = os.environ.get(f"PEER_HOST_{peer_id}", peer["host"])

broker_id = os.environ.get(
    "BROKER_ID",
    "A"
)

broker = Broker(
    broker_id, 
    config
)

@app.exception_handler(CapacityExceeded)
async def capacity_exceeded(_request, error):
    return JSONResponse(status_code=503, content={"detail": str(error)}, headers={"Retry-After": "2"})


@app.exception_handler(PayloadTooLarge)
async def payload_too_large(_request, error):
    return JSONResponse(status_code=413, content={"detail": str(error)})


# Starts peer TCP communication, heartbeat monitoring, and leader election.
@app.on_event("startup")
def startup_event():

    broker.start_peer_server()
    broker.start_heartbeat_monitoring()
    broker.start_publication_sync()
    broker.start_election_system()

#  Reports broker, leader, Lamport clock, and peer availability state
@app.get("/health")
def health():

    peers = {}

    for peer_id, status in broker.peer_status.items():

        peers[peer_id] = {
            "alive": status["alive"]
        }

    return {
        "status": "ok",
        "broker": broker.broker_id,
        "priority": broker.priority,
        "peer_port": broker.peer_port,
        "logical_clock": broker.logical_clock,
        "leader": broker.leader_id,
        "peers": peers,
        "heartbeat_neighbors": list(broker.topology.neighbors),
    }

@app.get("/metrics/peer")
def peer_metrics():
    return broker.get_peer_metrics()


# Client-facing Pub/Sub and activity endpoints
@app.post("/subscribe")
def subscribe(subscription: Subscription, client: Authenticated):
    authorize_subscription(subscription, client)
    return broker.subscribe(subscription)


@app.post("/unsubscribe")
def unsubscribe(subscription: Subscription, client: Authenticated):
    authorize_subscription(subscription, client)
    return broker.unsubscribe(subscription)


def authorize_subscription(subscription, client):
    require_access(subscription.subscriber_id == client.identity)
    require_access(topic_allowed(subscription.topic, client.subscribe))


@app.post("/publish")
def publish(request: PublishRequest, client: Authenticated):
    require_access(request.origin == client.identity)
    require_access(topic_allowed(request.topic, client.publish))
    event = request.message
    if event.event_type == "jam_invite":
        require_access(
            event.host == client.identity and request.topic.startswith("jam/")
            and topic_allowed(f"jam_session/{event.jam_id}", client.subscribe)
        )
    elif event.event_type == "jam_track_added":
        require_access(
            event.added_by == client.identity and request.topic == f"jam_session/{event.jam_id}"
        )
    else:
        require_access(event.event_type in {"track_started", "new_release"})
    return broker.publish(request)


@app.get("/messages/{subscriber_id}")
def get_messages(subscriber_id: str, response: Response, client: Authenticated):
    require_access(subscriber_id == client.identity)
    response.headers["Cache-Control"] = "no-store"
    return [
        message for message in broker.get_messages(subscriber_id)
        if topic_allowed(message.topic, client.subscribe)
    ]


@app.post("/messages/{subscriber_id}/ack")
def acknowledge_messages(subscriber_id: str, acknowledgment: Acknowledgment, client: Authenticated):
    require_access(subscriber_id == client.identity)
    return {"acknowledged": broker.acknowledge_messages(subscriber_id, acknowledgment.message_ids)}


@app.get("/subscriptions")
def get_subscriptions(client: Authenticated):
    subscriptions = [
        {"topic": entry["topic"], "subscribers": [client.identity], "subscriber_count": 1}
        for entry in broker.get_subscriptions()["subscriptions"]
        if client.identity in entry["subscribers"] and topic_allowed(entry["topic"], client.subscribe)
    ]
    return {"broker": broker_id, "topic_count": len(subscriptions), "subscriptions": subscriptions}


@app.get("/activity")
def get_activity(client: Authenticated):
    activity = [
        entry for entry in broker.get_activity()["activity"]
        if entry["user_id"] == client.identity
        or topic_allowed(f"activity/{entry['user_id']}", client.subscribe)
    ]
    for entry in activity:
        if "jam_id" in entry and not topic_allowed(f"jam_session/{entry['jam_id']}", client.subscribe):
            del entry["jam_id"]
    return {"broker": broker_id, "activity": activity}
