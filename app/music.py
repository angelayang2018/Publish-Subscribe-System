import random

from fastapi import HTTPException

from models import (
    JamTrackAddedEvent, NewReleaseEvent, PublishRequest, Subscription,
    TrackStartedEvent
)


class Music:
    def artist_exists(self, username):
        return self.fetch_one(
            """
            SELECT 1
            FROM accounts
            WHERE username = ? AND account_type = 'artist'
            """,
            (username,)
        ) is not None

    def get_track(self, title, artist = None):
        return self.get_artist_item("tracks", "track", title, artist)

    def get_artist_item(self, table, item_type, title, artist = None):
        query = f"SELECT * FROM {table} WHERE title = ?"
        params = [title]

        if artist:
            query += " AND artist_username = ?"
            params.append(artist)

        rows = self.fetch_all(query, tuple(params))

        if not rows:
            return None

        if len(rows) > 1:
            artists = ", ".join(
                sorted(row["artist_username"] for row in rows)
            )
            raise HTTPException(
                status_code = 409,
                detail = f"Multiple {item_type}s named {title} exist: {artists}"
            )

        return rows[0]

    def get_album(self, title, artist = None):
        return self.get_artist_item("albums", "album", title, artist)

    def get_playlist(self, username, name, owned_only = False):
        with self.connect() as connection:
            owned = connection.execute(
                """
                SELECT * FROM playlists
                WHERE owner_username = ? AND name = ?
                """,
                (username, name)
            ).fetchone()

            if owned:
                return owned

            if owned_only:
                return None

            saved = connection.execute(
                """
                SELECT p.*
                FROM playlists p
                JOIN saved_playlists s ON s.playlist_id = p.playlist_id
                WHERE s.username = ? AND p.name = ?
                """,
                (username, name)
            ).fetchall()

            if len(saved) == 1:
                return saved[0]

            rows = connection.execute(
                "SELECT * FROM playlists WHERE name = ?",
                (name,)
            ).fetchall()

        if not rows:
            return None

        if len(rows) > 1:
            owners = ", ".join(
                sorted(row["owner_username"] for row in rows)
            )
            raise HTTPException(
                status_code = 409,
                detail = f"Multiple playlists named {name} exist: {owners}"
            )

        return rows[0]

    def compact_playlist(self, connection, playlist_id):
        self.compact_positions(
            connection,
            "playlist_tracks",
            "playlist_id",
            playlist_id,
            "position",
            "rowid"
        )

    def compact_positions(
        self,
        connection,
        table,
        parent_column,
        parent_id,
        position_column,
        row_column
    ):
        rows = connection.execute(
            f"""
            SELECT {row_column}
            FROM {table}
            WHERE {parent_column} = ?
            ORDER BY {position_column}, {row_column}
            """,
            (parent_id,)
        ).fetchall()

        for position, row in enumerate(rows, start = 1):
            connection.execute(
                f"""
                UPDATE {table}
                SET {position_column} = ?
                WHERE {parent_column} = ? AND {row_column} = ?
                """,
                (position, parent_id, row[row_column])
            )

    def compact_album(self, connection, album_id):
        self.compact_positions(
            connection,
            "album_tracks",
            "album_id",
            album_id,
            "track_number",
            "track_id"
        )

    # Publishes personal activity or a Jam track update through the existing distributed broker path
    def play_track(self, username, track):

        jam = self.current_jam(username)

        if jam:
            event = JamTrackAddedEvent(
                event_type = "jam_track_added",
                jam_id = jam["jam_id"],
                track_name = track["title"],
                artist = track["artist_username"],
                added_by = username
            )

            self.broker.publish(
                PublishRequest(
                    topic = f"jam_session/{jam['jam_id']}",
                    message = event,
                    origin = username
                )
            )

            return self.ok(f"Playing {track['title']} by {track['artist_username']} in Jam: {jam['name']}")

        event = TrackStartedEvent(
            event_type = "track_started",
            track_name = track["title"],
            artist = track["artist_username"]
        )

        self.broker.publish(
            PublishRequest(
                topic = f"activity/{username}",
                message = event,
                origin = username
            )
        )

        return self.ok(f"Playing {track['title']} by {track['artist_username']}")

    def command_play(self, username, name, shuffle = False):
        if shuffle:
            playlist = self.get_playlist(
                username,
                name
            )

            if playlist is None:
                raise HTTPException(
                    status_code = 404,
                    detail = "Playlist does not exist"
                )

            with self.connect() as connection:
                tracks = connection.execute(
                    """
                    SELECT t.*
                    FROM playlist_tracks pt
                    JOIN tracks t ON t.track_id = pt.track_id
                    WHERE pt.playlist_id = ?
                    ORDER BY pt.position
                    """,
                    (playlist["playlist_id"],)
                ).fetchall()

            if not tracks:
                raise HTTPException(
                    status_code = 409,
                    detail = "Playlist is empty"
                )

            return self.play_track(
                username,
                random.choice(tracks)
            )

        track = self.get_track(name)
        playlist = self.get_playlist(username, name)

        if track and playlist:
            raise HTTPException(
                status_code = 409,
                detail = "Name matches both a track and playlist"
            )

        if track:
            return self.play_track(username, track)

        if playlist:
            with self.connect() as connection:
                track = connection.execute(
                    """
                    SELECT t.*
                    FROM playlist_tracks pt
                    JOIN tracks t ON t.track_id = pt.track_id
                    WHERE pt.playlist_id = ?
                    ORDER BY pt.position
                    LIMIT 1
                    """,
                    (playlist["playlist_id"],)
                ).fetchone()

            if track is None:
                raise HTTPException(
                    status_code = 409,
                    detail = "Playlist is empty"
                )

            return self.play_track(username, track)

        raise HTTPException(
            status_code = 404,
            detail = "Track or playlist does not exist"
        )

    def add_to_playlist(self, username, item_name, playlist_name):
        track = self.get_track(item_name)
        album = self.get_album(item_name)

        if track and album:
            raise HTTPException(
                status_code = 409,
                detail = "Name matches both a track and album"
            )

        if track is None and album is None:
            raise HTTPException(
                status_code = 404,
                detail = "Track or album does not exist"
            )

        with self.connect() as connection:
            playlist = connection.execute(
                """
                SELECT *
                FROM playlists
                WHERE owner_username = ? AND name = ?
                """,
                (username, playlist_name)
            ).fetchone()

            created = False

            if playlist is None:
                cursor = connection.execute(
                    """
                    INSERT INTO playlists (
                        name, owner_username, created_at
                    ) VALUES (?, ?, ?)
                    """,
                    (
                        playlist_name,
                        username,
                        self.utc_now()
                    )
                )
                playlist_id = cursor.lastrowid
                created = True
            else:
                playlist_id = playlist["playlist_id"]

            last_position = connection.execute(
                """
                SELECT COALESCE(MAX(position), 0) AS max_position
                FROM playlist_tracks
                WHERE playlist_id = ?
                """,
                (playlist_id,)
            ).fetchone()["max_position"]

            track_ids = []

            if track:
                track_ids = [track["track_id"]]
            else:
                album_tracks = connection.execute(
                    """
                    SELECT track_id
                    FROM album_tracks
                    WHERE album_id = ?
                    ORDER BY track_number
                    """,
                    (album["album_id"],)
                ).fetchall()
                track_ids = [row["track_id"] for row in album_tracks]

            for offset, track_id in enumerate(track_ids, start = 1):
                connection.execute(
                    """
                    INSERT INTO playlist_tracks (
                        playlist_id, track_id, position
                    ) VALUES (?, ?, ?)
                    """,
                    (
                        playlist_id,
                        track_id,
                        last_position + offset
                    )
                )

        output = [
            f"Added {item_name} to {playlist_name}"
        ]

        if created:
            output.append(
                f"Created By: {username}"
            )

        return self.ok(output)

    def remove_track_from_playlist(self, username, track_name, playlist_name):
        playlist = self.get_playlist(
            username,
            playlist_name,
            owned_only = True
        )

        if playlist is None:
            raise HTTPException(
                status_code = 404,
                detail = "Owned playlist does not exist"
            )

        with self.connect() as connection:
            rows = connection.execute(
                """
                SELECT pt.rowid, t.artist_username
                FROM playlist_tracks pt
                JOIN tracks t ON t.track_id = pt.track_id
                WHERE pt.playlist_id = ? AND t.title = ?
                ORDER BY pt.position
                """,
                (playlist["playlist_id"], track_name)
            ).fetchall()

            if not rows:
                raise HTTPException(
                    status_code = 404,
                    detail = "Track is not in this playlist"
                )

            connection.execute(
                "DELETE FROM playlist_tracks WHERE rowid = ?",
                (rows[0]["rowid"],)
            )
            self.compact_playlist(
                connection,
                playlist["playlist_id"]
            )

        return self.ok(f'Removed {track_name} from {playlist_name}')

    def save_item(self, username, name):
        playlist = self.get_playlist(username, name)
        album = self.get_album(name)

        if playlist and album:
            raise HTTPException(
                status_code = 409,
                detail = "Name matches both a playlist and album"
            )

        with self.connect() as connection:
            if playlist:
                connection.execute(
                    """
                    INSERT OR IGNORE INTO saved_playlists (
                        username, playlist_id
                    ) VALUES (?, ?)
                    """,
                    (username, playlist["playlist_id"])
                )
                return self.ok(f'Saved playlist {name}')

            if album:
                connection.execute(
                    """
                    INSERT OR IGNORE INTO saved_albums (
                        username, album_id
                    ) VALUES (?, ?)
                    """,
                    (username, album["album_id"])
                )
                return self.ok(f'Saved album {name}')

        raise HTTPException(
            status_code = 404,
            detail = "Playlist or album does not exist"
        )

    def list_saved_playlists(self, username):
        rows = self.fetch_all(
            """
            SELECT p.name, p.owner_username
            FROM saved_playlists s
            JOIN playlists p ON p.playlist_id = s.playlist_id
            WHERE s.username = ?
            ORDER BY p.name
            """,
            (username,)
        )

        return self.ok(
            [f"{row['name']} - Created By: {row['owner_username']}" for row in rows] or ['No saved playlists']
        )

    def list_owned_playlists(self, username):
        if not self.account_exists(username):
            raise HTTPException(
                status_code = 404,
                detail = "User does not exist"
            )

        rows = self.fetch_all(
            """
            SELECT name
            FROM playlists
            WHERE owner_username = ?
            ORDER BY name
            """,
            (username,)
        )

        return self.ok([row['name'] for row in rows] or ['No owned playlists'])

    def display_playlist(self, username, name):
        playlist = self.get_playlist(username, name)

        if playlist is None:
            raise HTTPException(
                status_code = 404,
                detail = "Playlist does not exist"
            )

        with self.connect() as connection:
            rows = connection.execute(
                """
                SELECT pt.position, t.title, t.artist_username
                FROM playlist_tracks pt
                JOIN tracks t ON t.track_id = pt.track_id
                WHERE pt.playlist_id = ?
                ORDER BY pt.position
                """,
                (playlist["playlist_id"],)
            ).fetchall()

        output = [
            f"Playlist: {playlist['name']}",
            f"Created By: {playlist['owner_username']}"
        ]
        output.extend(
            f"{row['position']}. {row['title']} - {row['artist_username']}"
            for row in rows
        )

        if not rows:
            output.append("Playlist is empty")

        return self.ok(output)

    def delete_playlist(self, username, name):
        playlist = self.get_playlist(
            username,
            name,
            owned_only = True
        )

        if playlist is None:
            raise HTTPException(
                status_code = 404,
                detail = "Owned playlist does not exist"
            )

        with self.connect() as connection:
            connection.execute(
                "DELETE FROM playlists WHERE playlist_id = ?",
                (playlist["playlist_id"],)
            )

        return self.ok(f'Deleted playlist {name}')

    def remove_saved_playlist(self, username, name):
        playlist = self.get_playlist(username, name)

        if playlist is None:
            raise HTTPException(
                status_code = 404,
                detail = "Playlist does not exist"
            )

        with self.connect() as connection:
            cursor = connection.execute(
                """
                DELETE FROM saved_playlists
                WHERE username = ? AND playlist_id = ?
                """,
                (username, playlist["playlist_id"])
            )

        if cursor.rowcount == 0:
            raise HTTPException(
                status_code = 404,
                detail = "Playlist is not saved"
            )

        return self.ok(f'Removed saved playlist {name}')

    def list_saved_albums(self, username):
        rows = self.fetch_all(
            """
            SELECT a.title, a.artist_username
            FROM saved_albums s
            JOIN albums a ON a.album_id = s.album_id
            WHERE s.username = ?
            ORDER BY a.title
            """,
            (username,)
        )

        return self.ok([f"{row['title']} - {row['artist_username']}" for row in rows] or ['No saved albums'])

    def display_album_or_track_album(self, name):
        album = self.get_album(name)

        if album:
            with self.connect() as connection:
                rows = connection.execute(
                    """
                    SELECT at.track_number, t.title
                    FROM album_tracks at
                    JOIN tracks t ON t.track_id = at.track_id
                    WHERE at.album_id = ?
                    ORDER BY at.track_number
                    """,
                    (album["album_id"],)
                ).fetchall()

            output = [
                f"Album: {album['title']}",
                f"Artist: {album['artist_username']}"
            ]
            output.extend(
                f"{row['track_number']}. {row['title']}"
                for row in rows
            )
            return self.ok(output)

        track = self.get_track(name)

        if track:
            with self.connect() as connection:
                rows = connection.execute(
                    """
                    SELECT a.title, a.artist_username, at.track_number
                    FROM album_tracks at
                    JOIN albums a ON a.album_id = at.album_id
                    WHERE at.track_id = ?
                    ORDER BY a.title
                    """,
                    (track["track_id"],)
                ).fetchall()

            if not rows:
                return self.ok(f"{track['title']} is not currently in an album")

            return self.ok(
                [f"{row['title']} - {row['artist_username']} (Track {row['track_number']})" for row in rows]
            )

        raise HTTPException(
            status_code = 404,
            detail = "Album or track does not exist"
        )

    def follow_user(self, username, target):
        if username.lower() == target.lower():
            raise HTTPException(
                status_code = 400,
                detail = "You cannot follow yourself"
            )

        if not self.account_exists(target):
            raise HTTPException(
                status_code = 404,
                detail = "User does not exist"
            )

        with self.connect() as connection:
            connection.execute(
                """
                INSERT OR IGNORE INTO follows (follower, followed)
                VALUES (?, ?)
                """,
                (username, target)
            )

            account = connection.execute(
                "SELECT account_type FROM accounts WHERE username = ?",
                (target,)
            ).fetchone()

        self.broker.subscribe(
            Subscription(
                subscriber_id = username,
                topic = f"activity/{target}"
            )
        )

        if account["account_type"] == "artist":
            self.broker.subscribe(
                Subscription(
                    subscriber_id = username,
                    topic = f"artist/{target}"
                )
            )

        return self.ok(f'Following {target}')

    def unfollow_user(self, username, target):
        with self.connect() as connection:
            cursor = connection.execute(
                """
                DELETE FROM follows
                WHERE follower = ? AND followed = ?
                """,
                (username, target)
            )

            account = connection.execute(
                "SELECT account_type FROM accounts WHERE username = ?",
                (target,)
            ).fetchone()

        if cursor.rowcount == 0:
            raise HTTPException(
                status_code = 404,
                detail = "User is not currently followed"
            )

        self.broker.unsubscribe(
            Subscription(
                subscriber_id = username,
                topic = f"activity/{target}"
            )
        )

        if account and account["account_type"] == "artist":
            self.broker.unsubscribe(
                Subscription(
                    subscriber_id = username,
                    topic = f"artist/{target}"
                )
            )

        return self.ok(f'Unfollowed {target}')

    def list_followers(self, username):
        return self.list_relationship(
            "follower",
            "followed",
            username,
            "No followers"
        )

    def list_relationship(self, output_column, filter_column, username, empty_message):
        rows = self.fetch_all(
            f"""
            SELECT {output_column}
            FROM follows
            WHERE {filter_column} = ?
            ORDER BY {output_column}
            """,
            (username,)
        )
        return self.ok([row[output_column] for row in rows] or [empty_message])

    def list_following(self, username):
        return self.list_relationship(
            "followed",
            "follower",
            username,
            "Not following anyone"
        )

    def display_feed(self, username):
        rows = self.fetch_all(
            "SELECT followed FROM follows WHERE follower = ?",
            (username,)
        )

        following = {
            row["followed"].lower()
            for row in rows
        }

        activity = self.broker.get_activity()["activity"]
        output = []

        for entry in activity:
            if entry["user_id"].lower() not in following:
                continue

            line = (
                f"{entry['user_id']}: {entry['track_name']} "
                f"- {entry['artist']}"
            )

            if entry.get("jam_id"):
                line += f" [Jam {entry['jam_id']}]"

            output.append(line)

        return self.ok(output or ['No followed-user activity is available'])

    def artist_bio(self, artist):
        row = self.fetch_one(
            """
            SELECT bio
            FROM accounts
            WHERE username = ? AND account_type = 'artist'
            """,
            (artist,)
        )

        if row is None:
            raise HTTPException(
                status_code = 404,
                detail = "Artist does not exist"
            )

        return self.ok(row['bio'] or 'Biography is empty')

    def artist_tracks(self, artist):
        return self.list_artist_items(
            "tracks",
            artist,
            "No published tracks"
        )

    def list_artist_items(self, table, artist, empty_message):
        if not self.artist_exists(artist):
            raise HTTPException(
                status_code = 404,
                detail = "Artist does not exist"
            )

        rows = self.fetch_all(
            f"""
            SELECT title
            FROM {table}
            WHERE artist_username = ?
            ORDER BY title
            """,
            (artist,)
        )
        return self.ok([row["title"] for row in rows] or [empty_message])

    def artist_albums(self, artist):
        return self.list_artist_items(
            "albums",
            artist,
            "No published albums"
        )

    def require_artist(self, username):
        if self.get_account_type(username) != "artist":
            raise HTTPException(
                status_code = 403,
                detail = "Artist account required"
            )

    def update_bio(self, username, bio):
        self.require_artist(username)

        with self.connect() as connection:
            connection.execute(
                "UPDATE accounts SET bio = ? WHERE username = ?",
                (bio, username)
            )

        return self.ok("Biography updated")

    def get_or_create_track(self, connection, username, track_name):
        track = connection.execute(
            """
            SELECT * FROM tracks
            WHERE title = ? AND artist_username = ?
            """,
            (track_name, username)
        ).fetchone()

        if track:
            return track

        cursor = connection.execute(
            """
            INSERT INTO tracks (title, artist_username, published_at)
            VALUES (?, ?, ?)
            """,
            (track_name, username, self.utc_now())
        )
        return connection.execute(
            "SELECT * FROM tracks WHERE track_id = ?",
            (cursor.lastrowid,)
        ).fetchone()

    def publish_release_event(self, username, track_name, album_name = None):
        event = NewReleaseEvent(
            event_type = "new_release",
            track_name = track_name,
            artist = username,
            album = album_name
        )
        self.broker.publish(
            PublishRequest(
                topic = f"artist/{username}",
                message = event,
                origin = username
            )
        )

    def publish_artist_track(self, username, track_name, album_name = None):
        self.require_artist(username)

        with self.connect() as connection:
            track = self.get_or_create_track(
                connection,
                username,
                track_name
            )

        self.publish_release_event(
            username,
            track_name,
            album_name
        )
        return track

    def publish_artist_release(self, username, name, data):
        self.require_artist(username)
        publish_type = (data or {}).get("publish_type", "").lower()

        if publish_type == "track":
            if self.get_track(name, username):
                raise HTTPException(
                    status_code = 409,
                    detail = "Track is already published"
                )

            self.publish_artist_track(username, name)
            return self.ok(f"Published track {name}")

        if publish_type == "album":
            track_titles = (data or {}).get("track_titles", [])

            if not track_titles or len(track_titles) > 30:
                raise HTTPException(
                    status_code = 400,
                    detail = "Album must contain 1-30 tracks"
                )

            if self.get_album(name, username):
                raise HTTPException(
                    status_code = 409,
                    detail = "Album is already published"
                )

            with self.connect() as connection:
                cursor = connection.execute(
                    """
                    INSERT INTO albums (title, artist_username, published_at)
                    VALUES (?, ?, ?)
                    """,
                    (name, username, self.utc_now())
                )
                album_id = cursor.lastrowid
                track_rows = []

                for track_number, track_title in enumerate(track_titles, start = 1):
                    track = self.get_or_create_track(
                        connection,
                        username,
                        track_title
                    )
                    connection.execute(
                        """
                        INSERT INTO album_tracks (album_id, track_id, track_number)
                        VALUES (?, ?, ?)
                        """,
                        (album_id, track["track_id"], track_number)
                    )
                    track_rows.append(track)

            for track in track_rows:
                self.publish_release_event(
                    username,
                    track["title"],
                    name
                )

            return self.ok(
                f"Published album {name} with {len(track_titles)} tracks"
            )

        raise HTTPException(
            status_code = 400,
            detail = "PUBLISH requires publish_type track or album"
        )

    def add_track_to_album(self, username, track_name, album_name, track_number = None):
        self.require_artist(username)

        track = self.get_track(
            track_name,
            username
        )
        album = self.get_album(
            album_name,
            username
        )

        if track is None:
            raise HTTPException(
                status_code = 404,
                detail = "Published track does not exist"
            )

        if album is None:
            raise HTTPException(
                status_code = 404,
                detail = "Published album does not exist"
            )

        with self.connect() as connection:
            count = connection.execute(
                """
                SELECT COUNT(*) AS count
                FROM album_tracks
                WHERE album_id = ?
                """,
                (album["album_id"],)
            ).fetchone()["count"]

            if count >= 30:
                raise HTTPException(
                    status_code = 409,
                    detail = f"{album_name} is full. {track_name} can't be added."
                )

            exists = connection.execute(
                """
                SELECT 1
                FROM album_tracks
                WHERE album_id = ? AND track_id = ?
                """,
                (album["album_id"], track["track_id"])
            ).fetchone()

            if exists:
                raise HTTPException(
                    status_code = 409,
                    detail = "Track is already in this album"
                )

            if track_number is None:
                track_number = count + 1
            else:
                track_number = int(track_number)
                if track_number < 1 or track_number > count + 1:
                    raise HTTPException(
                        status_code = 400,
                        detail = "Track number is outside the album range"
                    )

                rows = connection.execute(
                    """
                    SELECT track_id, track_number
                    FROM album_tracks
                    WHERE album_id = ? AND track_number >= ?
                    ORDER BY track_number DESC
                    """,
                    (album["album_id"], track_number)
                ).fetchall()

                for row in rows:
                    connection.execute(
                        """
                        UPDATE album_tracks
                        SET track_number = ?
                        WHERE album_id = ? AND track_id = ?
                        """,
                        (
                            row["track_number"] + 1,
                            album["album_id"],
                            row["track_id"]
                        )
                    )

            connection.execute(
                """
                INSERT INTO album_tracks (
                    album_id, track_id, track_number
                ) VALUES (?, ?, ?)
                """,
                (
                    album["album_id"],
                    track["track_id"],
                    track_number
                )
            )

        return self.ok(f'Added {track_name} to {album_name} at track {track_number}')

    def delete_artist_track(self, username, track_name, album_name = None):
        track = self.get_track(
            track_name,
            username
        )

        if track is None:
            raise HTTPException(
                status_code = 404,
                detail = "Published track does not exist"
            )

        with self.connect() as connection:
            if album_name:
                album = self.get_album(
                    album_name,
                    username
                )

                if album is None:
                    raise HTTPException(
                        status_code = 404,
                        detail = "Published album does not exist"
                    )

                cursor = connection.execute(
                    """
                    DELETE FROM album_tracks
                    WHERE album_id = ? AND track_id = ?
                    """,
                    (album["album_id"], track["track_id"])
                )

                if cursor.rowcount == 0:
                    raise HTTPException(
                        status_code = 404,
                        detail = "Track is not in this album"
                    )

                self.compact_album(
                    connection,
                    album["album_id"]
                )

                return self.ok(f'Deleted {track_name} from {album_name}')

            album_ids = connection.execute(
                """
                SELECT album_id
                FROM album_tracks
                WHERE track_id = ?
                """,
                (track["track_id"],)
            ).fetchall()

            playlist_ids = connection.execute(
                """
                SELECT DISTINCT playlist_id
                FROM playlist_tracks
                WHERE track_id = ?
                """,
                (track["track_id"],)
            ).fetchall()

            connection.execute(
                "DELETE FROM tracks WHERE track_id = ?",
                (track["track_id"],)
            )

            for row in album_ids:
                self.compact_album(
                    connection,
                    row["album_id"]
                )

            for row in playlist_ids:
                self.compact_playlist(
                    connection,
                    row["playlist_id"]
                )

        return self.ok(f'Deleted track {track_name}')

    def delete_artist_album(self, username, album_name):
        album = self.get_album(
            album_name,
            username
        )

        if album is None:
            raise HTTPException(
                status_code = 404,
                detail = "Published album does not exist"
            )

        with self.connect() as connection:
            connection.execute(
                "DELETE FROM albums WHERE album_id = ?",
                (album["album_id"],)
            )

        return self.ok(f'Deleted album {album_name}')
