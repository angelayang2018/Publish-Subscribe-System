from fastapi import FastAPI

from broker import Broker
from models import PublishRequest, Subscription

app = FastAPI()

broker = Broker("A")

@app.get("/health")

def health():
    return{
        "status": "ok",
        "broker": broker.broker_id
    }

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
def get_messages(subscriber_id: str):
    return broker.get_messages(subscriber_id)

@app.get("/subscriptions")
def get_subscriptions():
    return broker.get_subscriptions()