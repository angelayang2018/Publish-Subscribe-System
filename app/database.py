import os
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path


class Database:
    def __init__(self):
        self.data_dir = (
            Path(__file__).resolve().parent.parent
            / "data"
        )
        self.data_dir = Path(os.environ.get("PUBSUB_DATA_DIR", self.data_dir))
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.database_path = self.data_dir / "accounts.db"

        # Creates persistent application tables and enables SQLite write-ahead logging
        self.initialize_database()

    def connect(self):
        connection = sqlite3.connect(
            self.database_path,
            timeout = 5
        )
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA busy_timeout = 5000")
        return connection

    # Retries initialization when multiple broker processes open the shared database together
    def initialize_database(self):
        last_error = None

        for attempt in range(10):
            try:
                with self.connect() as connection:
                    connection.execute("PRAGMA journal_mode = WAL")

                    connection.executescript(
                        """
                CREATE TABLE IF NOT EXISTS accounts (
                    username TEXT PRIMARY KEY COLLATE NOCASE,
                    contact TEXT NOT NULL UNIQUE COLLATE NOCASE,
                    contact_type TEXT NOT NULL,
                    password_hash TEXT NOT NULL,
                    password_salt TEXT NOT NULL,
                    signup_date TEXT NOT NULL,
                    login_state TEXT NOT NULL DEFAULT 'OFFLINE',
                    account_type TEXT NOT NULL DEFAULT 'user',
                    bio TEXT NOT NULL DEFAULT ''
                );

                CREATE TABLE IF NOT EXISTS signup_requests (
                    request_id TEXT PRIMARY KEY,
                    contact TEXT NOT NULL COLLATE NOCASE,
                    contact_type TEXT NOT NULL,
                    username TEXT NOT NULL COLLATE NOCASE,
                    password_hash TEXT NOT NULL,
                    password_salt TEXT NOT NULL,
                    account_type TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    expires_at REAL NOT NULL
                );

                CREATE TABLE IF NOT EXISTS login_challenges (
                    challenge_id TEXT PRIMARY KEY,
                    username TEXT NOT NULL COLLATE NOCASE,
                    location TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    accept_expires_at REAL NOT NULL,
                    code_hash TEXT,
                    code_salt TEXT,
                    code_expires_at REAL,
                    FOREIGN KEY(username) REFERENCES accounts(username)
                );

                CREATE TABLE IF NOT EXISTS sessions (
                    token_hash TEXT PRIMARY KEY,
                    username TEXT NOT NULL COLLATE NOCASE,
                    created_at REAL NOT NULL,
                    expires_at REAL NOT NULL,
                    FOREIGN KEY(username) REFERENCES accounts(username)
                );

                CREATE TABLE IF NOT EXISTS notifications (
                    notification_id TEXT PRIMARY KEY,
                    username TEXT NOT NULL COLLATE NOCASE,
                    contact TEXT NOT NULL COLLATE NOCASE,
                    message TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    delivered INTEGER NOT NULL DEFAULT 0,
                    wait_for_challenge INTEGER NOT NULL DEFAULT 0,
                    FOREIGN KEY(username) REFERENCES accounts(username)
                );

                CREATE TABLE IF NOT EXISTS tracks (
                    track_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    title TEXT NOT NULL COLLATE NOCASE,
                    artist_username TEXT NOT NULL COLLATE NOCASE,
                    published_at TEXT NOT NULL,
                    UNIQUE(title, artist_username),
                    FOREIGN KEY(artist_username) REFERENCES accounts(username)
                );

                CREATE TABLE IF NOT EXISTS albums (
                    album_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    title TEXT NOT NULL COLLATE NOCASE,
                    artist_username TEXT NOT NULL COLLATE NOCASE,
                    published_at TEXT NOT NULL,
                    UNIQUE(title, artist_username),
                    FOREIGN KEY(artist_username) REFERENCES accounts(username)
                );

                CREATE TABLE IF NOT EXISTS album_tracks (
                    album_id INTEGER NOT NULL,
                    track_id INTEGER NOT NULL,
                    track_number INTEGER NOT NULL,
                    PRIMARY KEY(album_id, track_id),
                    UNIQUE(album_id, track_number),
                    FOREIGN KEY(album_id) REFERENCES albums(album_id) ON DELETE CASCADE,
                    FOREIGN KEY(track_id) REFERENCES tracks(track_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS playlists (
                    playlist_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL COLLATE NOCASE,
                    owner_username TEXT NOT NULL COLLATE NOCASE,
                    created_at TEXT NOT NULL,
                    UNIQUE(name, owner_username),
                    FOREIGN KEY(owner_username) REFERENCES accounts(username)
                );

                CREATE TABLE IF NOT EXISTS playlist_tracks (
                    playlist_id INTEGER NOT NULL,
                    track_id INTEGER NOT NULL,
                    position INTEGER NOT NULL,
                    UNIQUE(playlist_id, position),
                    FOREIGN KEY(playlist_id) REFERENCES playlists(playlist_id) ON DELETE CASCADE,
                    FOREIGN KEY(track_id) REFERENCES tracks(track_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS saved_playlists (
                    username TEXT NOT NULL COLLATE NOCASE,
                    playlist_id INTEGER NOT NULL,
                    PRIMARY KEY(username, playlist_id),
                    FOREIGN KEY(username) REFERENCES accounts(username) ON DELETE CASCADE,
                    FOREIGN KEY(playlist_id) REFERENCES playlists(playlist_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS saved_albums (
                    username TEXT NOT NULL COLLATE NOCASE,
                    album_id INTEGER NOT NULL,
                    PRIMARY KEY(username, album_id),
                    FOREIGN KEY(username) REFERENCES accounts(username) ON DELETE CASCADE,
                    FOREIGN KEY(album_id) REFERENCES albums(album_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS follows (
                    follower TEXT NOT NULL COLLATE NOCASE,
                    followed TEXT NOT NULL COLLATE NOCASE,
                    PRIMARY KEY(follower, followed),
                    FOREIGN KEY(follower) REFERENCES accounts(username) ON DELETE CASCADE,
                    FOREIGN KEY(followed) REFERENCES accounts(username) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS jam_sessions (
                    jam_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL COLLATE NOCASE,
                    host_username TEXT NOT NULL COLLATE NOCASE,
                    active INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL,
                    FOREIGN KEY(host_username) REFERENCES accounts(username)
                );

                CREATE TABLE IF NOT EXISTS jam_members (
                    jam_id TEXT NOT NULL,
                    username TEXT NOT NULL COLLATE NOCASE,
                    status TEXT NOT NULL,
                    joined_at TEXT,
                    left_at TEXT,
                    PRIMARY KEY(jam_id, username),
                    FOREIGN KEY(jam_id) REFERENCES jam_sessions(jam_id) ON DELETE CASCADE,
                    FOREIGN KEY(username) REFERENCES accounts(username) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS jam_invites (
                    jam_id TEXT NOT NULL,
                    username TEXT NOT NULL COLLATE NOCASE,
                    status TEXT NOT NULL,
                    invited_at TEXT NOT NULL,
                    PRIMARY KEY(jam_id, username),
                    FOREIGN KEY(jam_id) REFERENCES jam_sessions(jam_id) ON DELETE CASCADE,
                    FOREIGN KEY(username) REFERENCES accounts(username) ON DELETE CASCADE
                );
                        """
                    )

                return

            except sqlite3.OperationalError as error:
                last_error = error

                if "locked" not in str(error).lower():
                    raise

                time.sleep(0.2 * (attempt + 1))

        raise last_error

    def utc_now(self):
        return datetime.now(timezone.utc).isoformat()

    def fetch_one(self, query, params = ()):
        with self.connect() as connection:
            return connection.execute(query, params).fetchone()

    def fetch_all(self, query, params = ()):
        with self.connect() as connection:
            return connection.execute(query, params).fetchall()

    def ok(self, output):
        if not isinstance(output, list):
            output = [output]

        return {
            "status": "ok",
            "output": output
        }
