import json
import sqlite3


class BrokerStore:
    """SQLite journal and broker-local state, serialized by the broker's state lock."""

    def __init__(self, path):
        self.connection = sqlite3.connect(path, check_same_thread=False)
        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA synchronous=FULL")
        self.connection.executescript("""
            CREATE TABLE IF NOT EXISTS broker_state (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                payload TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS publications (
                origin_broker TEXT NOT NULL,
                sequence INTEGER NOT NULL,
                message_id TEXT NOT NULL UNIQUE,
                payload TEXT NOT NULL,
                PRIMARY KEY (origin_broker, sequence)
            );
            CREATE TABLE IF NOT EXISTS replay_positions (
                origin_broker TEXT PRIMARY KEY,
                sequence INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS subscriptions (
                topic TEXT NOT NULL,
                subscriber_id TEXT NOT NULL,
                PRIMARY KEY (topic, subscriber_id)
            );
            CREATE TABLE IF NOT EXISTS pending_deliveries (
                delivery_id INTEGER PRIMARY KEY,
                subscriber_id TEXT NOT NULL,
                payload TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS deliveries_by_subscriber
                ON pending_deliveries (subscriber_id, delivery_id);
        """)

    def load_state(self):
        row = self.connection.execute("SELECT payload FROM broker_state WHERE id = 1").fetchone()
        return json.loads(row[0]) if row else None

    def save_state(self, state):
        self.connection.execute(
            "INSERT OR REPLACE INTO broker_state (id, payload) VALUES (1, ?)",
            (json.dumps(state),)
        )

    def subscribe(self, topic, subscriber_id):
        self.connection.execute("INSERT OR IGNORE INTO subscriptions VALUES (?, ?)", (topic, subscriber_id))

    def unsubscribe(self, topic, subscriber_id):
        self.connection.execute("DELETE FROM subscriptions WHERE topic = ? AND subscriber_id = ?", (topic, subscriber_id))

    def subscriptions(self):
        return self.connection.execute("SELECT topic, subscriber_id FROM subscriptions")

    def enqueue(self, subscriber_id, publication):
        self.connection.execute(
            "INSERT INTO pending_deliveries (subscriber_id, payload) VALUES (?, ?)",
            (subscriber_id, publication.model_dump_json())
        )

    def drop_oldest(self, subscriber_id):
        self.connection.execute("""
            DELETE FROM pending_deliveries WHERE delivery_id = (
                SELECT MIN(delivery_id) FROM pending_deliveries WHERE subscriber_id = ?
            )
        """, (subscriber_id,))

    def drain(self, subscriber_id):
        self.connection.execute("DELETE FROM pending_deliveries WHERE subscriber_id = ?", (subscriber_id,))

    def pending(self):
        return self.connection.execute("SELECT subscriber_id, payload FROM pending_deliveries ORDER BY delivery_id")

    def next_sequence(self, origin):
        return self.connection.execute(
            "SELECT COALESCE(MAX(sequence), 0) + 1 FROM publications WHERE origin_broker = ?",
            (origin,)
        ).fetchone()[0]

    def positions(self):
        return dict(self.connection.execute("SELECT origin_broker, sequence FROM replay_positions"))

    def append(self, publication):
        origin = publication.origin_broker
        sequence = publication.sequence
        result = self.connection.execute(
            "INSERT OR IGNORE INTO publications VALUES (?, ?, ?, ?)",
            (origin, sequence, publication.message_id, publication.model_dump_json())
        )
        if not result.rowcount:
            return False

        row = self.connection.execute(
            "SELECT sequence FROM replay_positions WHERE origin_broker = ?", (origin,)
        ).fetchone()
        position = row[0] if row else 0
        if sequence == position + 1:
            for (stored,) in self.connection.execute(
                "SELECT sequence FROM publications WHERE origin_broker = ? AND sequence > ? ORDER BY sequence",
                (origin, position)
            ):
                if stored != position + 1:
                    break
                position = stored
            self.connection.execute(
                "INSERT OR REPLACE INTO replay_positions VALUES (?, ?)", (origin, position)
            )
        return True

    def missing_batch(self, origin, after, limit):
        return [
            json.loads(payload)
            for (payload,) in self.connection.execute(
                "SELECT payload FROM publications WHERE origin_broker = ? AND sequence > ? ORDER BY sequence LIMIT ?",
                (origin, after, limit)
            )
        ]
