import json
import os
from pathlib import Path

from fastapi import FastAPI, Header

from broker import Broker
from models import PublishRequest, Subscription
from accounts import router as account_router, configure_service, require_api_key
from commands import Application, router as command_router

# FastAPI provides the client-facing HTTP interface for one broker process
app = FastAPI()

config_path = Path(os.environ.get(
    "PUBSUB_CONFIG", Path(__file__).resolve().parent.parent / "servers.json"
))

with open(config_path, "r") as file:
    config = json.load(file)

broker_id = os.environ.get(
    "BROKER_ID",
    "A"
)

broker = Broker(
    broker_id, 
    config
)

# Adds persistent accounts, authentication, and user command endpoints
application = Application(broker)
configure_service(application)
app.include_router(account_router)
app.include_router(command_router)

# Starts peer TCP communication, heartbeat monitoring, leader election, persistence, and state recovery.
@app.on_event("startup")
def startup_event():

    broker.start_peer_server()
    broker.start_heartbeat_monitoring()
    broker.start_election_system()
    broker.start_persistence_system()
    broker.start_state_sync_system()

@app.on_event("shutdown")
def shutdown_event():
    broker.persist_state()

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

# Client-facing Pub/Sub and activity endpoints
@app.post("/subscribe")
def subscribe(
    subscription: Subscription,
    x_api_key: str | None = Header(default = None)
):
    require_api_key(x_api_key)
    return broker.subscribe(subscription)

@app.post("/unsubscribe")
def unsubscribe(
    subscription: Subscription,
    x_api_key: str | None = Header(default = None)
):
    require_api_key(x_api_key)
    return broker.unsubscribe(subscription)

@app.post("/publish")
def publish(
    request: PublishRequest,
    x_api_key: str | None = Header(default = None)
):
    require_api_key(x_api_key)
    return broker.publish(request)

@app.get("/messages/{subscriber_id}")
def get_messages(
    subscriber_id: str,
    x_api_key: str | None = Header(default = None)
):
    require_api_key(x_api_key)
    return broker.get_messages(subscriber_id)

@app.get("/subscriptions")
def get_subscriptions(
    x_api_key: str | None = Header(default = None)
):
    require_api_key(x_api_key)
    return broker.get_subscriptions()

@app.get("/activity")
def get_activity(
    x_api_key: str | None = Header(default = None)
):
    require_api_key(x_api_key)
    return broker.get_activity()

@app.get("/metrics")
def get_metrics(
    x_api_key: str | None = Header(default = None)
):
    require_api_key(x_api_key)
    return broker.get_metrics()
