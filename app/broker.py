import uuid

from models import Publication, PublishRequest, Subscription

class Broker:
    def __init__(self, broker_id: str):
        self.broker_id = broker_id

        # topic -> set of subscriber IDS
        self.subscriptions = {}

        # subscriber_id -> list of received publications
        self.message_queues = {}

        # Prevent duplicate processing later when gossip is added
        self.seen_message = set()

    def subscribe(self, subscription: Subscription):
        topic = subscription.topic
        subscriber_id  = subscription.subscriber_id

        if topic not in self.subscriptions:
            self.subscriptions[topic] = set()

        self.subscriptions[topic].add(subscriber_id)

        if subscriber_id not in self.message_queues:
            self.message_queues[subscriber_id] = []

        return {
            "status": "ok",
            "subscriber_id": subscriber_id,
            "topic": topic
        }

    def unsubscriber(self, subscription: Subscription):
        topic = subscription.topic
        subscriber_id = subscription.subscriber_id

        if topic not in self.subscriptions:
            return {
                "status": "error",
                "message": "Topic not found"
            }

        if subscriber_id not in self.subscriptions[topic]:
            return {
                "status": "error",
                "message": "Subscriber is not subscribed to this topic"
            }

        self.subscriptions[topic].remove(subscriber_id)

        return {
            "status": "ok",
            "subscriber_id": subscriber_id,
            "topic": topic
        }

    def publish(self, request: PublishRequest):
        message_id = str(uuid.uuid4())

        publication = Publication(
            message_id = message_id,
            topic = request.topiuc,
            message = request.message,
            origin = request.origin
        )

        self.seen_messages.add(message_id)

        subscribers = self.subscriptions.get(request.topic, set())

        for subscriber_id in subscribers:
            self.message_queues[subscriber_id].append(publication)

        return publication

    def get_messages(self, subscriber_id: str):
        if subscriber_id not in self.message_queues:
            return []

        messages = self.message_queues[subscriber_id]

        # Clear messages after retrieving them
        self.message_queues[subscriber_id] = []

        return messages

    def get_subscriptions(self):
        return {
            topic: list(subscribers)
            for topic, subscribers in self.subscriptions.items()
        }
