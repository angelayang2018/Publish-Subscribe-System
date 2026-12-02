import sqlite3
from contextlib import contextmanager
from pathlib import Path
from threading import RLock

from models import Publication


class BrokerStorage:
    def __init__(self, path):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.lock = RLock()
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
            CREATE TABLE IF NOT EXISTS watermarks (
                origin_broker TEXT PRIMARY KEY,
                sequence INTEGER NOT NULL
            );
        """)
        self.migrate_delivery_queue()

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

    def enqueue(self, publication):
        self.db.execute("""
            INSERT INTO delivery_queue (subscriber, payload)
            SELECT subscriber, ? FROM subscriptions WHERE topic = ?
            ON CONFLICT(subscriber, message_id) DO NOTHING
        """, (publication.model_dump_json(exclude_none=False), publication.topic))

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

    def next_sequence(self, broker_id):
        return self.db.execute(
            "SELECT COALESCE(MAX(sequence), 0) + 1 FROM publications WHERE origin_broker = ?",
            (broker_id,),
        ).fetchone()[0]

    def accept(self, publication):
        broker = publication.origin_broker
        sequence = publication.origin_sequence
        inserted = self.db.execute("""
            INSERT INTO publications (message_id, origin_broker, sequence, payload)
            VALUES (?, ?, ?, ?) ON CONFLICT(message_id) DO NOTHING
        """, (publication.message_id, broker, sequence, publication.model_dump_json())).rowcount
        if not inserted:
            return False

        row = self.db.execute(
            "SELECT sequence FROM watermarks WHERE origin_broker = ?", (broker,)
        ).fetchone()
        watermark = row[0] if row else 0
        if sequence == watermark + 1:
            for (number,) in self.db.execute("""
                SELECT sequence FROM publications WHERE origin_broker = ? AND sequence >= ?
                ORDER BY sequence
            """, (broker, sequence)):
                if number != watermark + 1:
                    break
                watermark = number
            self.db.execute("""
                INSERT INTO watermarks VALUES (?, ?) ON CONFLICT(origin_broker)
                DO UPDATE SET sequence = excluded.sequence
            """, (broker, watermark))
        return True

    def watermarks(self):
        return dict(self.db.execute("SELECT origin_broker, sequence FROM watermarks"))

    def missing_for(self, remote, limit):
        for broker, last in self.watermarks().items():
            yield from self.db.execute("""
                SELECT payload FROM publications
                WHERE origin_broker = ? AND sequence > ? AND sequence <= ?
                ORDER BY sequence LIMIT ?
            """, (broker, remote.get(broker, 0), last, limit))

    def history(self):
        for (payload,) in self.db.execute("SELECT payload FROM publications ORDER BY id"):
            yield Publication.model_validate_json(payload)
