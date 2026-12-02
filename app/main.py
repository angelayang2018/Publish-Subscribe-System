import json
import os
from pathlib import Path

from fastapi import FastAPI, Response

from broker import Broker
from models import Acknowledgment, PublishRequest, Subscription

# FastAPI provides the client-facing HTTP interface for one broker process
app = FastAPI()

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
        "peers": peers
    }

@app.get("/metrics/peer")
def peer_metrics():
    return broker.get_peer_metrics()


# Client-facing Pub/Sub and activity endpoints
@app.post("/subscribe")
def subscribe(subscription: Subscription):
    return broker.subscribe(subscription)

@app.post("/unsubscribe")
def unsubscribe(subscription: Subscription):
    return broker.unsubscribe(subscription)

@app.post("/publish")
def publish(request: PublishRequest):
    return broker.publish(request)

@app.get("/messages/{subscriber_id}")
def get_messages(subscriber_id: str, response: Response):
    response.headers["Cache-Control"] = "no-store"
    return broker.get_messages(subscriber_id)

@app.post("/messages/{subscriber_id}/ack")
def acknowledge_messages(subscriber_id: str, acknowledgment: Acknowledgment):
    return {"acknowledged": broker.acknowledge_messages(subscriber_id, acknowledgment.message_ids)}

@app.get("/subscriptions")
def get_subscriptions():
    return broker.get_subscriptions()

@app.get("/activity")
def get_activity():
    return broker.get_activity()