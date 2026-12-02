import shlex
import uuid

from fastapi import APIRouter, Header, HTTPException
from pydantic import BaseModel

from accounts import Accounts, bearer_token, get_service, require_api_key
from models import JamInviteEvent, JamMemberLeftEvent, PublishRequest, Subscription
from music import Music


router = APIRouter(prefix="/account")


class CommandRequest(BaseModel):
    command: str
    data: dict | None = None


class Application(Accounts, Music):
    def current_jam(self, username):
        return self.fetch_one(
            """
            SELECT js.*
            FROM jam_sessions js
            JOIN jam_members jm ON jm.jam_id = js.jam_id
            WHERE jm.username = ?
            AND jm.status = 'active'
            AND js.active = 1
            ORDER BY js.created_at DESC
            LIMIT 1
            """,
            (username,)
        )

    def require_current_jam(self, username):
        jam = self.current_jam(username)

        if jam is None:
            raise HTTPException(
                status_code = 404,
                detail = "You are not currently in a Jam"
            )

        return jam

    def publish_jam_leave(self, jam_id, member, origin):
        event = JamMemberLeftEvent(
            event_type = "jam_member_left",
            jam_id = jam_id,
            member = member
        )
        self.broker.publish(
            PublishRequest(
                topic = f"jam_membership/{jam_id}",
                message = event,
                origin = origin
            )
        )

    def invite_to_jam(self, username, target, jam_name = None):
        if not self.account_exists(target):
            raise HTTPException(
                status_code = 404,
                detail = "User does not exist"
            )

        jam = self.current_jam(username)

        with self.connect() as connection:
            if jam is None:
                if not jam_name:
                    raise HTTPException(
                        status_code = 409,
                        detail = "You are not currently in a Jam"
                    )

                existing_name = connection.execute(
                    """
                    SELECT 1 FROM jam_sessions
                    WHERE name = ? AND active = 1
                    """,
                    (jam_name,)
                ).fetchone()

                if existing_name:
                    raise HTTPException(
                        status_code = 409,
                        detail = "An active Jam already uses this name"
                    )

                jam_id = str(uuid.uuid4())
                connection.execute(
                    """
                    INSERT INTO jam_sessions (
                        jam_id, name, host_username, active, created_at
                    ) VALUES (?, ?, ?, 1, ?)
                    """,
                    (
                        jam_id,
                        jam_name,
                        username,
                        self.utc_now()
                    )
                )

                connection.execute(
                    """
                    INSERT INTO jam_members (
                        jam_id, username, status, joined_at
                    ) VALUES (?, ?, 'active', ?)
                    """,
                    (jam_id, username, self.utc_now())
                )

                jam = connection.execute(
                    "SELECT * FROM jam_sessions WHERE jam_id = ?",
                    (jam_id,)
                ).fetchone()

            elif jam_name and jam["name"].lower() != jam_name.lower():
                raise HTTPException(
                    status_code = 409,
                    detail = f"You are already in Jam: {jam['name']}"
                )

            member = connection.execute(
                """
                SELECT status
                FROM jam_members
                WHERE jam_id = ? AND username = ?
                """,
                (jam["jam_id"], target)
            ).fetchone()

            if member and member["status"] == "active":
                raise HTTPException(
                    status_code = 409,
                    detail = "User is already in this jam session"
                )

            connection.execute(
                """
                INSERT INTO jam_invites (
                    jam_id, username, status, invited_at
                ) VALUES (?, ?, 'invited', ?)
                ON CONFLICT(jam_id, username)
                DO UPDATE SET status = 'invited', invited_at = excluded.invited_at
                """,
                (
                    jam["jam_id"],
                    target,
                    self.utc_now()
                )
            )

        event = JamInviteEvent(
            event_type = "jam_invite",
            jam_id = jam["jam_id"],
            host = jam["host_username"]
        )

        self.broker.publish(
            PublishRequest(
                topic = f"jam/{target}",
                message = event,
                origin = username
            )
        )

        return self.ok(f"Invited {target} to Jam: {jam['name']}")

    def list_jams(self, username):
        with self.connect() as connection:
            active = connection.execute(
                """
                SELECT js.name, js.host_username
                FROM jam_sessions js
                JOIN jam_members jm ON jm.jam_id = js.jam_id
                WHERE jm.username = ?
                AND jm.status = 'active'
                AND js.active = 1
                ORDER BY js.created_at DESC
                """,
                (username,)
            ).fetchall()

            invited = connection.execute(
                """
                SELECT js.name, js.host_username
                FROM jam_sessions js
                JOIN jam_invites ji ON ji.jam_id = js.jam_id
                WHERE ji.username = ?
                AND ji.status = 'invited'
                AND js.active = 1
                ORDER BY ji.invited_at DESC
                """,
                (username,)
            ).fetchall()

        output = []
        output.extend(
            f"ACTIVE: {row['name']} - Host: {row['host_username']}"
            for row in active
        )
        output.extend(
            f"INVITED: {row['name']} - Host: {row['host_username']}"
            for row in invited
        )

        return self.ok(output or ['No active or invited Jam sessions'])

    def join_jam(self, username, jam_name):
        if self.current_jam(username):
            raise HTTPException(
                status_code = 409,
                detail = "Leave your current Jam before joining another"
            )

        with self.connect() as connection:
            invite = connection.execute(
                """
                SELECT js.*
                FROM jam_sessions js
                JOIN jam_invites ji ON ji.jam_id = js.jam_id
                WHERE ji.username = ?
                AND ji.status = 'invited'
                AND js.active = 1
                AND js.name = ?
                """,
                (username, jam_name)
            ).fetchone()

            if invite is None:
                raise HTTPException(
                    status_code = 404,
                    detail = "No active invitation exists for this Jam"
                )

            connection.execute(
                """
                UPDATE jam_invites
                SET status = 'accepted'
                WHERE jam_id = ? AND username = ?
                """,
                (invite["jam_id"], username)
            )

            connection.execute(
                """
                INSERT INTO jam_members (
                    jam_id, username, status, joined_at, left_at
                ) VALUES (?, ?, 'active', ?, NULL)
                ON CONFLICT(jam_id, username)
                DO UPDATE SET status = 'active', joined_at = excluded.joined_at, left_at = NULL
                """,
                (
                    invite["jam_id"],
                    username,
                    self.utc_now()
                )
            )

        self.broker.subscribe(
            Subscription(
                subscriber_id = username,
                topic = f"jam_session/{invite['jam_id']}"
            )
        )

        return self.ok(f"Joined Jam: {invite['name']}")

    def leave_jam(self, username):
        jam = self.require_current_jam(username)

        if jam["host_username"].lower() == username.lower():
            raise HTTPException(
                status_code = 409,
                detail = "Jam host must use END"
            )

        with self.connect() as connection:
            connection.execute(
                """
                UPDATE jam_members
                SET status = 'left', left_at = ?
                WHERE jam_id = ? AND username = ?
                """,
                (self.utc_now(), jam["jam_id"], username)
            )

        result = self.broker.unsubscribe(
            Subscription(
                subscriber_id = username,
                topic = f"jam_session/{jam['jam_id']}"
            )
        )

        if result.get("status") != "ok":
            self.publish_jam_leave(
                jam["jam_id"],
                username,
                username
            )

        return self.ok(f"Left Jam: {jam['name']}")

    def end_jam(self, username):
        jam = self.require_current_jam(username)

        if jam["host_username"].lower() != username.lower():
            raise HTTPException(
                status_code = 403,
                detail = "Only the Jam host can end the session"
            )

        with self.connect() as connection:
            members = connection.execute(
                """
                SELECT username
                FROM jam_members
                WHERE jam_id = ? AND status = 'active'
                """,
                (jam["jam_id"],)
            ).fetchall()

            connection.execute(
                "UPDATE jam_sessions SET active = 0 WHERE jam_id = ?",
                (jam["jam_id"],)
            )
            connection.execute(
                """
                UPDATE jam_members
                SET status = 'left', left_at = ?
                WHERE jam_id = ? AND status = 'active'
                """,
                (self.utc_now(), jam["jam_id"])
            )
            connection.execute(
                """
                UPDATE jam_invites
                SET status = 'declined'
                WHERE jam_id = ? AND status = 'invited'
                """,
                (jam["jam_id"],)
            )

        for member in members:
            self.publish_jam_leave(
                jam["jam_id"],
                member["username"],
                username
            )

        return self.ok(f"Ended Jam: {jam['name']}")

    def kick_from_jam(self, username, target):
        jam = self.require_current_jam(username)

        if jam["host_username"].lower() != username.lower():
            raise HTTPException(
                status_code = 403,
                detail = "Only the Jam host can kick members"
            )

        with self.connect() as connection:
            member = connection.execute(
                """
                SELECT status
                FROM jam_members
                WHERE jam_id = ? AND username = ?
                """,
                (jam["jam_id"], target)
            ).fetchone()

            if member is None or member["status"] != "active":
                raise HTTPException(
                    status_code = 404,
                    detail = "User is not in this jam session."
                )

            connection.execute(
                """
                UPDATE jam_members
                SET status = 'kicked', left_at = ?
                WHERE jam_id = ? AND username = ?
                """,
                (self.utc_now(), jam["jam_id"], target)
            )

        self.publish_jam_leave(
            jam["jam_id"],
            target,
            username
        )
        return self.ok(f"Kicked {target} from Jam: {jam['name']}")

    def command_feed(self, username):
        self.ensure_follow_subscriptions(username)
        return self.display_feed(username)

    # Parses user-facing commands and maps them to persistent or distributed operations
    def execute_command(self, username, command, data = None):
        try:
            parts = shlex.split(command)
        except ValueError as error:
            raise HTTPException(
                status_code = 400,
                detail = str(error)
            )

        if not parts:
            raise HTTPException(
                status_code = 400,
                detail = "Command is empty"
            )

        verb = parts[0].upper()
        account_type = self.get_account_type(username)

        if verb == "PLAY":
            if len(parts) == 2:
                return self.command_play(username, parts[1])
            if len(parts) == 3 and parts[2].upper() == "SHUFFLE":
                return self.command_play(username, parts[1], shuffle = True)

        if verb == "ADD" and len(parts) in (3, 4):
            owned_album = (
                self.get_album(parts[2], username)
                if account_type == "artist"
                else None
            )

            if owned_album:
                track_number = parts[3] if len(parts) == 4 else None
                return self.add_track_to_album(
                    username,
                    parts[1],
                    parts[2],
                    track_number
                )

            if len(parts) == 3:
                return self.add_to_playlist(username, parts[1], parts[2])

        if verb == "REMOVE":
            if len(parts) == 3:
                return self.remove_track_from_playlist(
                    username,
                    parts[1],
                    parts[2]
                )
            if len(parts) == 2:
                return self.remove_saved_playlist(username, parts[1])

        if verb == "DELETE":
            if len(parts) == 3 and account_type == "artist":
                return self.delete_artist_track(username, parts[1], parts[2])

            if len(parts) == 2:
                playlist = self.get_playlist(username, parts[1], owned_only = True)
                artist_track = self.get_track(parts[1], username) if account_type == "artist" else None
                artist_album = self.get_album(parts[1], username) if account_type == "artist" else None
                matches = sum(item is not None for item in (playlist, artist_track, artist_album))

                if matches > 1:
                    raise HTTPException(
                        status_code = 409,
                        detail = "DELETE name matches more than one owned object"
                    )
                if playlist:
                    return self.delete_playlist(username, parts[1])
                if artist_track:
                    return self.delete_artist_track(username, parts[1])
                if artist_album:
                    return self.delete_artist_album(username, parts[1])

                raise HTTPException(
                    status_code = 404,
                    detail = "Owned playlist, track, or album does not exist"
                )

        if verb == "UPDATE" and len(parts) == 2 and parts[1].upper() == "BIO":
            return self.update_bio(username, (data or {}).get("bio", ""))

        if verb == "PUBLISH" and len(parts) == 2:
            return self.publish_artist_release(username, parts[1], data or {})

        if verb == "INVITE" and len(parts) in (2, 3):
            jam_name = parts[2] if len(parts) == 3 else None
            return self.invite_to_jam(username, parts[1], jam_name)

        if verb == "MY" and len(parts) == 2 and parts[1].upper() == "PLAYLISTS":
            return self.list_owned_playlists(username)

        if verb == "CURRENT" and len(parts) == 2 and parts[1].upper() == "JAMS":
            return self.list_jams(username)

        if verb == "BIO" and len(parts) == 1 and account_type == "artist":
            return self.artist_bio(username)

        no_argument = {
            "FOLLOWERS": self.list_followers,
            "FOLLOWING": self.list_following,
            "FEED": self.command_feed,
            "LEAVE": self.leave_jam,
            "END": self.end_jam,
            "JAMS": self.list_jams
        }

        if len(parts) == 1 and verb in no_argument:
            return no_argument[verb](username)

        one_argument = {
            "SAVE": lambda value: self.save_item(username, value),
            "PLAYLIST": lambda value: self.display_playlist(username, value),
            "PLAYLISTS": self.list_owned_playlists,
            "ALBUM": self.display_album_or_track_album,
            "ALBUMS": self.artist_albums,
            "FOLLOW": lambda value: self.follow_user(username, value),
            "UNFOLLOW": lambda value: self.unfollow_user(username, value),
            "BIO": self.artist_bio,
            "TRACKS": self.artist_tracks,
            "JOIN": lambda value: self.join_jam(username, value),
            "KICK": lambda value: self.kick_from_jam(username, value)
        }

        if len(parts) == 2 and verb in one_argument:
            return one_argument[verb](parts[1])

        if verb == "PLAYLISTS" and len(parts) == 1:
            return self.list_saved_playlists(username)

        if verb == "ALBUMS" and len(parts) == 1:
            return self.list_saved_albums(username)

        raise HTTPException(
            status_code = 400,
            detail = "Invalid command or arguments"
        )

@router.post("/command")
def command(
    request: CommandRequest,
    authorization: str | None = Header(default = None),
    x_api_key: str | None = Header(default = None)
):
    require_api_key(x_api_key)
    token = bearer_token(authorization)
    username = get_service().session_user(token)
    return get_service().execute_command(
        username,
        request.command,
        request.data
    )
