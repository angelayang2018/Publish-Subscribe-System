import getpass
import json
import os
import urllib.error
import urllib.request

from server_config import host_urls
from tls import http_scheme, https_context


class BrokerClient:
    def __init__(self, preferred_broker = None):
        scheme = http_scheme()
        urls = host_urls(scheme)
        broker_ids = list(urls)

        if preferred_broker:
            preferred_broker = preferred_broker.upper()
            if preferred_broker in broker_ids:
                broker_ids.remove(preferred_broker)
                broker_ids.insert(0, preferred_broker)

        self.tls_context = https_context() if scheme == "https" else None
        self.brokers = [(broker_id, urls[broker_id]) for broker_id in broker_ids]

        self.active_broker = self.brokers[0][0]
        self.api_key = os.environ.get("PUBSUB_API_KEY", "")
        self.session_token = None
        self.username = None
        self.account_type = None

    # Sends requests through the first reachable broker and transparently fails over
    def request(self, method, path, data = None, session = False):
        last_error = None

        for broker_id, base_url in self.brokers:
            headers = {}

            if self.api_key:
                headers["X-API-Key"] = self.api_key

            if session and self.session_token:
                headers["Authorization"] = f"Bearer {self.session_token}"

            if data is not None:
                body = json.dumps(data).encode()
                headers["Content-Type"] = "application/json"
            else:
                body = None

            request = urllib.request.Request(
                base_url + path,
                data = body,
                headers = headers,
                method = method
            )

            try:
                with urllib.request.urlopen(
                    request,
                    timeout = 5,
                    context = self.tls_context
                ) as response:
                    self.active_broker = broker_id
                    raw = response.read().decode()
                    return json.loads(raw) if raw else None

            except urllib.error.HTTPError as error:
                raw = error.read().decode()

                try:
                    detail = json.loads(raw).get("detail", raw)
                except Exception:
                    detail = raw or str(error)

                raise RuntimeError(detail)

            except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
                last_error = error
                continue

        raise RuntimeError(
            f"No broker is reachable: {last_error}"
        )

    def signup(self):
        contact = input("Email or phone number: ").strip()
        username = input("Username: ").strip()
        password = getpass.getpass("Password: ")
        account_type = input(
            "Account type [user/artist] (user): "
        ).strip().lower() or "user"

        self.request(
            "POST",
            "/account/signup",
            {
                "contact": contact,
                "username": username,
                "password": password,
                "account_type": account_type
            }
        )
        print("Account created. Use LOGIN to sign in.")

    def login(self):
        username = input("Username: ").strip()
        password = getpass.getpass("Password: ")

        response = self.request(
            "POST",
            "/account/login",
            {"username": username, "password": password}
        )
        self.session_token = response["session_token"]
        self.username = response["username"]
        self.account_type = response["account_type"]
        print(f"Logged in as {self.username} through Broker {self.active_broker}.")

    def logout(self):
        if not self.session_token:
            print("No user is logged in.")
            return

        response = self.request(
            "POST",
            "/account/logout",
            session = True
        )

        print(
            f"{response['username']} logged out."
        )
        self.session_token = None
        self.username = None
        self.account_type = None

    # Handles commands that require additional interactive application data
    def command_payload(self, command):
        upper = command.strip().upper()

        if upper == "UPDATE BIO":
            current = self.send_command("BIO")
            self.print_output(current)
            bio = input("New biography: ")
            return {
                "command": command,
                "data": {"bio": bio}
            }

        if upper.startswith("PUBLISH "):
            release_type = input(
                "Publish as TRACK or ALBUM: "
            ).strip().lower()

            data = {
                "publish_type": release_type
            }

            if release_type == "album":
                while True:
                    try:
                        count = int(
                            input("Number of tracks [1-30]: ")
                        )
                    except ValueError:
                        continue

                    if 1 <= count <= 30:
                        break

                tracks = []

                for index in range(1, count + 1):
                    tracks.append(
                        input(f"Track {index}: ").strip()
                    )

                data["track_titles"] = tracks

            return {
                "command": command,
                "data": data
            }

        return {
            "command": command,
            "data": None
        }

    def send_command(self, command, data = None):
        return self.request(
            "POST",
            "/account/command",
            {
                "command": command,
                "data": data
            },
            session = True
        )

    def print_output(self, response):
        if response is None:
            return

        for line in response.get("output", []):
            print(line)

    def print_help(self):
        print(
            """
General commands:
  SIGN UP
  LOGIN
  LOGOUT
  PLAY <track|playlist>
  PLAY <playlist> SHUFFLE
  ADD <track|album> <playlist>
  REMOVE <track> <playlist>
  SAVE <playlist|album>
  PLAYLISTS
  MY PLAYLISTS
  PLAYLISTS <username>
  PLAYLIST <playlist>
  DELETE <playlist>
  REMOVE <playlist>
  ALBUMS
  ALBUM <album|track>
  FOLLOW <username>
  UNFOLLOW <username>
  FOLLOWERS
  FOLLOWING
  FEED
  BIO <artist>
  TRACKS <artist>
  ALBUMS <artist>

Jam commands:
  INVITE <username> <jam>
  INVITE <username>
  CURRENT JAMS
  JOIN <jam>
  LEAVE
  END
  KICK <username>

Artist commands:
  BIO
  UPDATE BIO
  PUBLISH <track|album name>
  ADD <track> <album> [track number]
  DELETE <track>
  DELETE <track> <album>
  DELETE <album>

Use quotes around names containing spaces, for example:
  PLAY "Sad Machine"
  ADD "Look at the Sky" "Road Trip"
""".strip()
        )

    def interactive(self):
        print("Distributed Music Client")
        print("Type HELP for commands or EXIT to close.")

        while True:
            prompt_user = self.username or "guest"

            try:
                command = input(
                    f"{prompt_user}@{self.active_broker}> "
                ).strip()
            except (EOFError, KeyboardInterrupt):
                print()
                return

            if not command:
                continue

            upper = command.upper()

            try:
                if upper == "EXIT":
                    return

                if upper == "HELP":
                    self.print_help()
                    continue

                if upper == "SIGN UP":
                    self.signup()
                    continue

                if upper == "LOGIN":
                    self.login()
                    continue

                if upper == "LOGOUT":
                    self.logout()
                    continue

                if not self.session_token:
                    print("LOGIN is required for this command.")
                    continue

                payload = self.command_payload(command)
                response = self.send_command(
                    payload["command"],
                    payload["data"]
                )
                self.print_output(response)

            except RuntimeError as error:
                print(f"Error: {error}")


# Simulates the user's email or phone number as a separate long-running terminal
def main():
    preferred_broker = os.environ.get("CLIENT_BROKER")
    BrokerClient(preferred_broker).interactive()


if __name__ == "__main__":
    main()
