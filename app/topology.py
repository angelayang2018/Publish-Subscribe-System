from math import ceil
from threading import Lock
from time import monotonic, time_ns


class PeerTopology:
    def __init__(self, broker, members, radius, interval):
        self.broker = broker
        self.members = sorted(members)
        self.interval = interval
        size = len(self.members)
        position = self.members.index(broker)
        offsets = range(1, min(radius, size - 1) + 1)
        self.neighbors = tuple(dict.fromkeys(
            self.members[(position + direction * offset) % size]
            for direction in (1, -1) for offset in offsets
        ))
        self.timeout = max(6, (ceil((size // 2) / radius) + 2) * interval)
        self.lock = Lock()
        self.records = {}
        self.status = {
            peer: {"alive": True, "last_heartbeat": monotonic()}
            for peer in self.members if peer != broker
        }

    def heartbeat(self, topics):
        with self.lock:
            self.records[self.broker] = {"version": time_ns(), "topics": topics}
            return {
                peer: record for peer, record in self.records.items()
                if peer == self.broker or self.status[peer]["alive"]
            }

    def receive(self, sender, records):
        if sender not in self.status or not isinstance(records, dict):
            return []
        recovered = []
        now = monotonic()
        with self.lock:
            for peer, record in records.items():
                if peer not in self.status or not isinstance(record, dict):
                    continue
                version = record.get("version")
                topics = record.get("topics")
                if type(version) is not int or not isinstance(topics, list) or not all(isinstance(topic, str) for topic in topics):
                    continue
                previous = self.records.get(peer)
                if previous and version <= previous["version"]:
                    continue
                self.records[peer] = {"version": version, "topics": topics}
                if not self.status[peer]["alive"]:
                    recovered.append(peer)
                self.status[peer].update(alive=True, last_heartbeat=now)
        return recovered

    def interested(self, peer, topic):
        with self.lock:
            record = self.records.get(peer)
            return record is not None and topic in record["topics"]

    def expire(self):
        now = monotonic()
        with self.lock:
            failed = []
            for peer, status in self.status.items():
                elapsed = now - status["last_heartbeat"]
                if elapsed > self.timeout and status["alive"]:
                    status["alive"] = False
                    failed.append((peer, elapsed))
        return failed
