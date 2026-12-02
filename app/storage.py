import sqlite3
from contextlib import contextmanager
from pathlib import Path
from threading import RLock
import time

from models import Publication


class CapacityExceeded(Exception):
    pass


class PayloadTooLarge(Exception):
    pass


class BrokerStorage:
    def __init__(self, path, *, inbox_limit=1000, queue_limit=20000, log_limit=50000, retention=86400, payload_limit=16384):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.lock = RLock()
        self.inbox_limit = inbox_limit
        self.queue_limit = queue_limit
        self.log_limit = log_limit
        self.retention = retention
        self.payload_limit = payload_limit
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.execute("PRAGMA journal_mode = WAL")
        self.db.execute("PRAGMA synchronous = FULL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS topics (
                topic TEXT PRIMARY KEY
            );
            CREATE TABLE IF NOT EXISTS subscriptions (
                topic TEXT NOT NULL,
                subscriber TEXT NOT NULL,
                PRIMARY KEY (topic, subscriber)
            );
            CREATE TABLE IF NOT EXISTS publications (
                id INTEGER PRIMARY KEY,
                message_id TEXT NOT NULL UNIQUE,
                origin_broker TEXT NOT NULL,
                sequence INTEGER NOT NULL CHECK (sequence > 0),
                payload TEXT NOT NULL,
                UNIQUE (origin_broker, sequence)
            );
            CREATE TABLE IF NOT EXISTS delivery_queue (
                id INTEGER PRIMARY KEY,
                subscriber TEXT NOT NULL,
                payload TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS inbox ON delivery_queue (subscriber, id);
            CREATE TABLE IF NOT EXISTS sync_cursors (
                origin_broker TEXT PRIMARY KEY,
                sequence INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS broker_state (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
        """)
        self.migrate_delivery_queue()
        with self.transaction():
            self.db.execute("BEGIN IMMEDIATE")
            columns = {row[1] for row in self.db.execute("PRAGMA table_info(publications)")}
            if "created_at" not in columns:
                self.db.execute("ALTER TABLE publications ADD COLUMN created_at REAL NOT NULL DEFAULT 0")
                self.db.execute("""
                    UPDATE publications SET created_at = ?, payload = json_set(payload, '$.created_at', ?)
                """, (now := time.time(), now))
            self.db.execute("CREATE INDEX IF NOT EXISTS log_created_at ON publications (created_at)")


    def migrate_delivery_queue(self):
        with self.transaction():
            self.db.execute("BEGIN IMMEDIATE")
            columns = {row[1] for row in self.db.execute("PRAGMA table_xinfo(delivery_queue)")}
            if "message_id" not in columns:
                self.db.execute("""
                    ALTER TABLE delivery_queue ADD COLUMN message_id TEXT GENERATED ALWAYS AS
                    (json_extract(payload, '$.message_id')) VIRTUAL NOT NULL
                """)
                self.db.execute("""
                    DELETE FROM delivery_queue WHERE id NOT IN (
                        SELECT MIN(id) FROM delivery_queue GROUP BY subscriber, message_id
                    )
                """)
            self.db.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS delivery_message
                ON delivery_queue (subscriber, message_id)
            """)

    @contextmanager
    def transaction(self):
        with self.lock, self.db:
            yield

    def subscribe(self, topic, subscriber):
        self.db.execute("INSERT OR IGNORE INTO topics VALUES (?)", (topic,))
        return self.db.execute(
            "INSERT OR IGNORE INTO subscriptions VALUES (?, ?)", (topic, subscriber)
        ).rowcount == 1

    def has_topic(self, topic):
        return self.db.execute("SELECT 1 FROM topics WHERE topic = ?", (topic,)).fetchone() is not None

    def unsubscribe(self, topic, subscriber):
        return self.db.execute(
            "DELETE FROM subscriptions WHERE topic = ? AND subscriber = ?", (topic, subscriber)
        ).rowcount == 1

    def subscriptions(self):
        topics = {}
        for topic, subscriber in self.db.execute("""
            SELECT topic, subscriber FROM topics LEFT JOIN subscriptions USING (topic)
            ORDER BY topics.rowid, subscriber
        """):
            topics.setdefault(topic, [])
            if subscriber is not None:
                topics[topic].append(subscriber)
        return topics

    def interested_topics(self):
        return [topic for (topic,) in self.db.execute("SELECT DISTINCT topic FROM subscriptions ORDER BY topic")]

    def enqueue(self, publication):
        targets = self.db.execute("""
            SELECT subscriber FROM subscriptions WHERE topic = ?
            AND NOT EXISTS (
                SELECT 1 FROM delivery_queue
                WHERE delivery_queue.subscriber = subscriptions.subscriber AND message_id = ?
            )
        """, (publication.topic, publication.message_id)).fetchall()
        if not targets:
            return
        size = self.db.execute("SELECT COUNT(*) FROM delivery_queue").fetchone()[0]
        if size + len(targets) > self.queue_limit:
            raise CapacityExceeded("Broker delivery queue is full")
        for (subscriber,) in targets:
            count = self.db.execute(
                "SELECT COUNT(*) FROM delivery_queue WHERE subscriber = ?", (subscriber,)
            ).fetchone()[0]
            if count >= self.inbox_limit:
                raise CapacityExceeded("A subscriber inbox is full")
        payload = publication.model_dump_json()
        self.db.executemany(
            "INSERT INTO delivery_queue (subscriber, payload) VALUES (?, ?)",
            ((subscriber, payload) for (subscriber,) in targets),
        )

    def pending(self, subscriber):
        rows = self.db.execute(
            "SELECT payload FROM delivery_queue WHERE subscriber = ? ORDER BY id", (subscriber,)
        )
        return [Publication.model_validate_json(payload) for (payload,) in rows]

    def acknowledge(self, subscriber, message_ids):
        return self.db.executemany(
            "DELETE FROM delivery_queue WHERE subscriber = ? AND message_id = ?",
            ((subscriber, message_id) for message_id in message_ids),
        ).rowcount

    def state(self, key):
        row = self.db.execute("SELECT value FROM broker_state WHERE key = ?", (key,)).fetchone()
        return row[0] if row else None

    def save_state(self, key, value):
        self.db.execute("""
            INSERT INTO broker_state VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value
        """, (key, value))

    def next_sequence(self, broker_id):
        return self.latest_sequence(broker_id) + 1

    def latest_sequence(self, broker_id):
        current = self.state("sequence:" + broker_id)
        if current is not None:
            return int(current)
        return self.db.execute("""
            SELECT COALESCE(MAX(sequence), 0) FROM publications WHERE origin_broker = ?
        """, (broker_id,)).fetchone()[0]

    def prune(self, broker_id):
        # Keep the origin's sequence allocation independent of deletion from the log.
        key = "sequence:" + broker_id
        if self.state(key) is None:
            self.save_state(key, str(self.latest_sequence(broker_id)))
        cutoff = self.retention_cutoff()
        self.save_state("expired_before", str(cutoff))
        self.db.execute("DELETE FROM publications WHERE created_at <= ?", (cutoff,))

    def retention_cutoff(self):
        recorded = self.state("expired_before")
        return max(float(recorded or 0), time.time() - self.retention)

    def accept(self, publication, *, local=False):
        if publication.created_at <= self.retention_cutoff():
            return False
        payload = publication.model_dump_json()
        if len(payload.encode()) > self.payload_limit:
            raise PayloadTooLarge("Publication exceeds the 16 KiB broker payload limit")
        existing = self.db.execute(
            "SELECT 1 FROM publications WHERE message_id = ?", (publication.message_id,)
        ).fetchone()
        if existing:
            return False
        count = self.db.execute("SELECT COUNT(*) FROM publications").fetchone()[0]
        if count >= self.log_limit:
            raise CapacityExceeded("Broker publication log is full")
        self.db.execute("""
            INSERT INTO publications (message_id, origin_broker, sequence, payload, created_at)
            VALUES (?, ?, ?, ?, ?)
        """, (publication.message_id, publication.origin_broker, publication.origin_sequence,
              payload, publication.created_at))
        if local:
            self.save_state("sequence:" + publication.origin_broker, str(publication.origin_sequence))
        return True

    def cursor(self, origin):
        row = self.db.execute("SELECT sequence FROM sync_cursors WHERE origin_broker = ?", (origin,)).fetchone()
        return row[0] if row else 0

    def advance_cursor(self, origin, sequence):
        self.db.execute("""
            INSERT INTO sync_cursors VALUES (?, ?) ON CONFLICT(origin_broker)
            DO UPDATE SET sequence = MAX(sequence, excluded.sequence)
        """, (origin, sequence))

    def scan(self, origin, after, limit):
        rows = self.db.execute("""
            SELECT sequence, payload FROM publications
            WHERE origin_broker = ? AND sequence > ? AND created_at > ?
            ORDER BY sequence LIMIT ?
        """, (origin, after, self.retention_cutoff(), limit)).fetchall()
        through = rows[-1][0] if len(rows) == limit else self.latest_sequence(origin)
        return max(after, through), [Publication.model_validate_json(payload) for _, payload in rows]

    def history(self):
        for (payload,) in self.db.execute("SELECT payload FROM publications ORDER BY id"):
            yield Publication.model_validate_json(payload)
