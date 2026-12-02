import hashlib
import hmac
import os
import re
import secrets
import string
import time
import uuid

from fastapi import APIRouter, Header, HTTPException
from pydantic import BaseModel

from database import Database
from models import Subscription


router = APIRouter(prefix="/account")
_service = None


class SignupStartRequest(BaseModel):
    contact: str
    username: str
    password: str
    account_type: str = "user"


class LoginStartRequest(BaseModel):
    username: str
    password: str
    location: str


class LoginVerifyRequest(BaseModel):
    challenge_id: str
    code: str


class TerminalResponseRequest(BaseModel):
    kind: str
    request_id: str
    action: str


class Accounts(Database):
    def __init__(self, broker):
        self.broker = broker

        self.signup_timeout = 60
        self.login_accept_timeout = 60
        self.login_code_timeout = 30
        self.session_timeout = 12 * 60 * 60
        self.password_iterations = 200000

        super().__init__()

    def hash_secret(self, secret, salt = None):
        if salt is None:
            salt_bytes = secrets.token_bytes(16)
            salt = salt_bytes.hex()
        else:
            salt_bytes = bytes.fromhex(salt)

        digest = hashlib.pbkdf2_hmac(
            "sha256",
            secret.encode(),
            salt_bytes,
            self.password_iterations
        )

        return salt, digest.hex()

    def verify_secret(self, secret, salt, expected_hash):
        _, candidate_hash = self.hash_secret(
            secret,
            salt
        )
        return hmac.compare_digest(
            candidate_hash,
            expected_hash
        )

    def token_hash(self, token):
        return hashlib.sha256(token.encode()).hexdigest()

    def cleanup_expired(self):
        now = time.time()

        with self.connect() as connection:
            connection.execute(
                """
                UPDATE signup_requests
                SET status = 'expired'
                WHERE status = 'awaiting_accept'
                AND expires_at < ?
                """,
                (now,)
            )

            connection.execute(
                """
                UPDATE login_challenges
                SET status = 'expired'
                WHERE status = 'awaiting_accept'
                AND accept_expires_at < ?
                """,
                (now,)
            )

            connection.execute(
                """
                UPDATE login_challenges
                SET status = 'expired'
                WHERE status = 'awaiting_code'
                AND code_expires_at < ?
                """,
                (now,)
            )

            connection.execute(
                "DELETE FROM sessions WHERE expires_at < ?",
                (now,)
            )

            connection.execute(
                """
                UPDATE accounts
                SET login_state = 'OFFLINE'
                WHERE username NOT IN (
                    SELECT username
                    FROM sessions
                    WHERE expires_at >= ?
                )
                """,
                (now,)
            )

    # Creates a pending signup that must be accepted by the simulated contact terminal
    def start_signup(self, request: SignupStartRequest):
        self.cleanup_expired()

        contact = request.contact.strip()
        username = request.username.strip()
        account_type = request.account_type.lower().strip()

        if account_type not in ("user", "artist"):
            raise HTTPException(
                status_code = 400,
                detail = "Account type must be user or artist"
            )

        if not re.fullmatch(r"[A-Za-z0-9_.-]{3,32}", username):
            raise HTTPException(
                status_code = 400,
                detail = "Username must contain 3-32 letters, numbers, _, ., or -"
            )

        if len(request.password) < 8:
            raise HTTPException(
                status_code = 400,
                detail = "Password must contain at least 8 characters"
            )

        contact_type = "email" if "@" in contact else "phone"

        if contact_type == "phone":
            digits = re.sub(r"\D", "", contact)
            if len(digits) < 7:
                raise HTTPException(
                    status_code = 400,
                    detail = "Phone number is not valid"
                )

        with self.connect() as connection:
            existing_username = connection.execute(
                "SELECT 1 FROM accounts WHERE username = ?",
                (username,)
            ).fetchone()

            if existing_username:
                raise HTTPException(
                    status_code = 409,
                    detail = "User already exists"
                )

            existing_contact = connection.execute(
                "SELECT 1 FROM accounts WHERE contact = ?",
                (contact,)
            ).fetchone()

            if existing_contact:
                message = (
                    "Email is already in use"
                    if contact_type == "email"
                    else "Phone number is already in use"
                )
                raise HTTPException(
                    status_code = 409,
                    detail = message
                )

            pending = connection.execute(
                """
                SELECT 1
                FROM signup_requests
                WHERE status = 'awaiting_accept'
                AND (username = ? OR contact = ?)
                """,
                (username, contact)
            ).fetchone()

            if pending:
                raise HTTPException(
                    status_code = 409,
                    detail = "Signup verification is already pending"
                )

            salt, password_hash = self.hash_secret(
                request.password
            )
            request_id = str(uuid.uuid4())
            now = time.time()

            connection.execute(
                """
                INSERT INTO signup_requests (
                    request_id, contact, contact_type, username,
                    password_hash, password_salt, account_type,
                    status, created_at, expires_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'awaiting_accept', ?, ?)
                """,
                (
                    request_id,
                    contact,
                    contact_type,
                    username,
                    password_hash,
                    salt,
                    account_type,
                    now,
                    now + self.signup_timeout
                )
            )

        return {
            "status": "awaiting_accept",
            "request_id": request_id,
            "contact_type": contact_type,
            "timeout_seconds": self.signup_timeout
        }

    def signup_status(self, request_id):
        self.cleanup_expired()

        row = self.fetch_one(
            """
            SELECT request_id, username, status, expires_at
            FROM signup_requests
            WHERE request_id = ?
            """,
            (request_id,)
        )

        if row is None:
            raise HTTPException(
                status_code = 404,
                detail = "Signup request not found"
            )

        return dict(row)

    # Starts password authentication and waits for terminal approval before generating 2FA
    def start_login(self, request: LoginStartRequest):
        self.cleanup_expired()

        with self.connect() as connection:
            account = connection.execute(
                """
                SELECT username, contact, password_hash, password_salt, account_type
                FROM accounts
                WHERE username = ?
                """,
                (request.username.strip(),)
            ).fetchone()

            if account is None:
                raise HTTPException(
                    status_code = 401,
                    detail = "Invalid username or password"
                )

            active = connection.execute(
                """
                SELECT 1
                FROM login_challenges
                WHERE username = ?
                AND status IN ('awaiting_accept', 'awaiting_code')
                """,
                (account["username"],)
            ).fetchone()

            password_valid = self.verify_secret(
                request.password,
                account["password_salt"],
                account["password_hash"]
            )

            if not password_valid:
                notification_id = str(uuid.uuid4())
                message = (
                    f"Failed Login Attempt from {request.location}. "
                    "If this was you, you can ignore this message. "
                    "If it wasn't, updating your password would be ideal."
                )

                connection.execute(
                    """
                    INSERT INTO notifications (
                        notification_id, username, contact, message,
                        created_at, delivered, wait_for_challenge
                    ) VALUES (?, ?, ?, ?, ?, 0, ?)
                    """,
                    (
                        notification_id,
                        account["username"],
                        account["contact"],
                        message,
                        time.time(),
                        1 if active else 0
                    )
                )
                connection.commit()

                raise HTTPException(
                    status_code = 401,
                    detail = "Invalid username or password"
                )

            if active:
                raise HTTPException(
                    status_code = 409,
                    detail = "Login already in progress for this user"
                )

            challenge_id = str(uuid.uuid4())
            now = time.time()

            connection.execute(
                """
                INSERT INTO login_challenges (
                    challenge_id, username, location, status,
                    created_at, accept_expires_at
                ) VALUES (?, ?, ?, 'awaiting_accept', ?, ?)
                """,
                (
                    challenge_id,
                    account["username"],
                    request.location,
                    now,
                    now + self.login_accept_timeout
                )
            )

        return {
            "status": "awaiting_accept",
            "challenge_id": challenge_id,
            "timeout_seconds": self.login_accept_timeout
        }

    def login_status(self, challenge_id):
        self.cleanup_expired()

        row = self.fetch_one(
            """
            SELECT challenge_id, username, status,
                   accept_expires_at, code_expires_at
            FROM login_challenges
            WHERE challenge_id = ?
            """,
            (challenge_id,)
        )

        if row is None:
            raise HTTPException(
                status_code = 404,
                detail = "Login challenge not found"
            )

        return dict(row)

    # Verifies the 2FA code and creates a persistent authenticated session
    def verify_login_code(self, request: LoginVerifyRequest):
        self.cleanup_expired()

        with self.connect() as connection:
            challenge = connection.execute(
                """
                SELECT *
                FROM login_challenges
                WHERE challenge_id = ?
                """,
                (request.challenge_id,)
            ).fetchone()

            if challenge is None:
                raise HTTPException(
                    status_code = 404,
                    detail = "Login challenge not found"
                )

            if challenge["status"] != "awaiting_code":
                raise HTTPException(
                    status_code = 409,
                    detail = f"Login is {challenge['status']}"
                )

            if challenge["code_expires_at"] < time.time():
                connection.execute(
                    """
                    UPDATE login_challenges
                    SET status = 'expired'
                    WHERE challenge_id = ?
                    """,
                    (request.challenge_id,)
                )
                connection.commit()
                raise HTTPException(
                    status_code = 408,
                    detail = "2FA code expired"
                )

            valid = self.verify_secret(
                request.code.strip().upper(),
                challenge["code_salt"],
                challenge["code_hash"]
            )

            if not valid:
                raise HTTPException(
                    status_code = 401,
                    detail = "Invalid 2FA code"
                )

            token = secrets.token_urlsafe(32)
            token_hash = hashlib.sha256(
                token.encode()
            ).hexdigest()
            now = time.time()

            connection.execute(
                """
                UPDATE login_challenges
                SET status = 'completed'
                WHERE challenge_id = ?
                """,
                (request.challenge_id,)
            )

            connection.execute(
                """
                INSERT INTO sessions (
                    token_hash, username, created_at, expires_at
                ) VALUES (?, ?, ?, ?)
                """,
                (
                    token_hash,
                    challenge["username"],
                    now,
                    now + self.session_timeout
                )
            )

            connection.execute(
                """
                UPDATE accounts
                SET login_state = 'ONLINE'
                WHERE username = ?
                """,
                (challenge["username"],)
            )

            account = connection.execute(
                """
                SELECT username, account_type
                FROM accounts
                WHERE username = ?
                """,
                (challenge["username"],)
            ).fetchone()

        self.ensure_follow_subscriptions(
            challenge["username"]
        )

        return {
            "status": "ok",
            "session_token": token,
            "username": account["username"],
            "account_type": account["account_type"],
            "session_seconds": self.session_timeout
        }

    def logout(self, token):
        username = self.session_user(token)
        token_hash = self.token_hash(token)

        with self.connect() as connection:
            connection.execute(
                "DELETE FROM sessions WHERE token_hash = ?",
                (token_hash,)
            )

            active = connection.execute(
                """
                SELECT 1
                FROM sessions
                WHERE username = ?
                AND expires_at >= ?
                """,
                (username, time.time())
            ).fetchone()

            if active is None:
                connection.execute(
                    """
                    UPDATE accounts
                    SET login_state = 'OFFLINE'
                    WHERE username = ?
                    """,
                    (username,)
                )

        return {
            "status": "ok",
            "username": username,
            "login_state": "OFFLINE" if active is None else "ONLINE"
        }

    def session_user(self, token):
        self.cleanup_expired()

        if not token:
            raise HTTPException(
                status_code = 401,
                detail = "Login required"
            )

        token_hash = self.token_hash(token)

        session = self.fetch_one(
            """
            SELECT username
            FROM sessions
            WHERE token_hash = ? AND expires_at >= ?
            """,
            (token_hash, time.time())
        )

        if session is None:
            raise HTTPException(
                status_code = 401,
                detail = "Session is invalid or expired"
            )

        return session["username"]

    def get_account_type(self, username):
        row = self.fetch_one(
            "SELECT account_type FROM accounts WHERE username = ?",
            (username,)
        )
        return row["account_type"] if row else None

    # Returns pending signup/login requests and delayed security notifications for one contact
    def terminal_events(self, contact):
        self.cleanup_expired()
        events = []

        with self.connect() as connection:
            signup_rows = connection.execute(
                """
                SELECT request_id, username, contact_type, expires_at
                FROM signup_requests
                WHERE contact = ?
                AND status = 'awaiting_accept'
                ORDER BY created_at
                """,
                (contact,)
            ).fetchall()

            for row in signup_rows:
                events.append({
                    "kind": "signup",
                    "request_id": row["request_id"],
                    "message": (
                        f"Verify signup for {row['username']}. "
                        "Press ACCEPT or DECLINE."
                    ),
                    "expires_at": row["expires_at"]
                })

            login_rows = connection.execute(
                """
                SELECT lc.challenge_id, lc.username, lc.location,
                       lc.accept_expires_at
                FROM login_challenges lc
                JOIN accounts a ON a.username = lc.username
                WHERE a.contact = ?
                AND lc.status = 'awaiting_accept'
                ORDER BY lc.created_at
                """,
                (contact,)
            ).fetchall()

            for row in login_rows:
                events.append({
                    "kind": "login",
                    "request_id": row["challenge_id"],
                    "message": (
                        f"{row['username']} requested login from "
                        f"{row['location']}. Press ACCEPT or DECLINE."
                    ),
                    "expires_at": row["accept_expires_at"]
                })

            notification_rows = connection.execute(
                """
                SELECT n.notification_id, n.username, n.message
                FROM notifications n
                WHERE n.contact = ?
                AND n.delivered = 0
                AND (
                    n.wait_for_challenge = 0
                    OR NOT EXISTS (
                        SELECT 1
                        FROM login_challenges lc
                        WHERE lc.username = n.username
                        AND lc.status IN ('awaiting_accept', 'awaiting_code')
                    )
                )
                ORDER BY n.created_at
                """,
                (contact,)
            ).fetchall()

            for row in notification_rows:
                events.append({
                    "kind": "notification",
                    "request_id": row["notification_id"],
                    "message": row["message"]
                })

        return {
            "contact": contact,
            "events": events
        }

    # Handles ACCEPT or DECLINE from the simulated email/phone terminal
    def terminal_response(self, request: TerminalResponseRequest):
        self.cleanup_expired()

        action = request.action.upper().strip()

        # Security notifications remain pending until the auth terminal confirms display
        if request.kind == "notification":
            if action != "ACK":
                raise HTTPException(
                    status_code = 400,
                    detail = "Notification action must be ACK"
                )

            with self.connect() as connection:
                notification = connection.execute(
                    """
                    SELECT notification_id
                    FROM notifications
                    WHERE notification_id = ?
                    AND delivered = 0
                    """,
                    (request.request_id,)
                ).fetchone()

                if notification is None:
                    raise HTTPException(
                        status_code = 404,
                        detail = "Notification not found"
                    )

                connection.execute(
                    """
                    UPDATE notifications
                    SET delivered = 1
                    WHERE notification_id = ?
                    """,
                    (request.request_id,)
                )

            return {"status": "acknowledged"}

        if action not in ("ACCEPT", "DECLINE"):
            raise HTTPException(
                status_code = 400,
                detail = "Action must be ACCEPT or DECLINE"
            )

        if request.kind == "signup":
            with self.connect() as connection:
                signup = connection.execute(
                    """
                    SELECT *
                    FROM signup_requests
                    WHERE request_id = ?
                    """,
                    (request.request_id,)
                ).fetchone()

                if signup is None:
                    raise HTTPException(
                        status_code = 404,
                        detail = "Signup request not found"
                    )

                if signup["status"] != "awaiting_accept":
                    return {
                        "status": signup["status"]
                    }

                if action == "DECLINE":
                    connection.execute(
                        """
                        UPDATE signup_requests
                        SET status = 'declined'
                        WHERE request_id = ?
                        """,
                        (request.request_id,)
                    )
                    return {"status": "declined"}

                username_taken = connection.execute(
                    "SELECT 1 FROM accounts WHERE username = ?",
                    (signup["username"],)
                ).fetchone()
                contact_taken = connection.execute(
                    "SELECT 1 FROM accounts WHERE contact = ?",
                    (signup["contact"],)
                ).fetchone()

                if username_taken or contact_taken:
                    connection.execute(
                        """
                        UPDATE signup_requests
                        SET status = 'conflict'
                        WHERE request_id = ?
                        """,
                        (request.request_id,)
                    )
                    return {"status": "conflict"}

                connection.execute(
                    """
                    INSERT INTO accounts (
                        username, contact, contact_type,
                        password_hash, password_salt,
                        signup_date, login_state, account_type
                    ) VALUES (?, ?, ?, ?, ?, ?, 'OFFLINE', ?)
                    """,
                    (
                        signup["username"],
                        signup["contact"],
                        signup["contact_type"],
                        signup["password_hash"],
                        signup["password_salt"],
                        self.utc_now(),
                        signup["account_type"]
                    )
                )

                connection.execute(
                    """
                    UPDATE signup_requests
                    SET status = 'accepted'
                    WHERE request_id = ?
                    """,
                    (request.request_id,)
                )

            return {
                "status": "accepted",
                "username": signup["username"]
            }

        if request.kind == "login":
            with self.connect() as connection:
                challenge = connection.execute(
                    """
                    SELECT *
                    FROM login_challenges
                    WHERE challenge_id = ?
                    """,
                    (request.request_id,)
                ).fetchone()

                if challenge is None:
                    raise HTTPException(
                        status_code = 404,
                        detail = "Login challenge not found"
                    )

                if challenge["status"] != "awaiting_accept":
                    return {
                        "status": challenge["status"]
                    }

                if action == "DECLINE":
                    connection.execute(
                        """
                        UPDATE login_challenges
                        SET status = 'declined'
                        WHERE challenge_id = ?
                        """,
                        (request.request_id,)
                    )
                    return {"status": "declined"}

                alphabet = string.ascii_uppercase + string.digits
                code = "".join(
                    secrets.choice(alphabet)
                    for _ in range(6)
                )
                salt, code_hash = self.hash_secret(code)
                expires_at = time.time() + self.login_code_timeout

                connection.execute(
                    """
                    UPDATE login_challenges
                    SET status = 'awaiting_code',
                        code_hash = ?,
                        code_salt = ?,
                        code_expires_at = ?
                    WHERE challenge_id = ?
                    """,
                    (
                        code_hash,
                        salt,
                        expires_at,
                        request.request_id
                    )
                )

            return {
                "status": "awaiting_code",
                "code": code,
                "timeout_seconds": self.login_code_timeout
            }

        raise HTTPException(
            status_code = 400,
            detail = "Unsupported terminal request type"
        )

    def ensure_follow_subscriptions(self, username):
        with self.connect() as connection:
            rows = connection.execute(
                """
                SELECT f.followed, a.account_type
                FROM follows f
                JOIN accounts a ON a.username = f.followed
                WHERE f.follower = ?
                """,
                (username,)
            ).fetchall()

        for row in rows:
            self.broker.subscribe(
                Subscription(
                    subscriber_id = username,
                    topic = f"activity/{row['followed']}"
                )
            )

            if row["account_type"] == "artist":
                self.broker.subscribe(
                    Subscription(
                        subscriber_id = username,
                        topic = f"artist/{row['followed']}"
                    )
                )

    def account_exists(self, username):
        return self.fetch_one(
            "SELECT 1 FROM accounts WHERE username = ?",
            (username,)
        ) is not None
# Stores the shared application service used by account and command routes
def configure_service(service):
    global _service
    _service = service


def get_service():
    if _service is None:
        raise HTTPException(
            status_code = 503,
            detail = "Account service is not initialized"
        )
    return _service


def require_api_key(x_api_key):
    api_key = os.environ.get("PUBSUB_API_KEY", "")

    if not api_key:
        return

    if not hmac.compare_digest(
        x_api_key or "",
        api_key
    ):
        raise HTTPException(
            status_code = 401,
            detail = "Invalid API key"
        )


def bearer_token(authorization):
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(
            status_code = 401,
            detail = "Login required"
        )
    return authorization[7:].strip()


@router.post("/signup/start")
def signup_start(
    request: SignupStartRequest,
    x_api_key: str | None = Header(default = None)
):
    require_api_key(x_api_key)
    return get_service().start_signup(request)


@router.get("/signup/status/{request_id}")
def signup_status(
    request_id: str,
    x_api_key: str | None = Header(default = None)
):
    require_api_key(x_api_key)
    return get_service().signup_status(request_id)


@router.post("/login/start")
def login_start(
    request: LoginStartRequest,
    x_api_key: str | None = Header(default = None)
):
    require_api_key(x_api_key)
    return get_service().start_login(request)


@router.get("/login/status/{challenge_id}")
def login_status(
    challenge_id: str,
    x_api_key: str | None = Header(default = None)
):
    require_api_key(x_api_key)
    return get_service().login_status(challenge_id)


@router.post("/login/verify")
def login_verify(
    request: LoginVerifyRequest,
    x_api_key: str | None = Header(default = None)
):
    require_api_key(x_api_key)
    return get_service().verify_login_code(request)


@router.post("/logout")
def logout(
    authorization: str | None = Header(default = None),
    x_api_key: str | None = Header(default = None)
):
    require_api_key(x_api_key)
    token = bearer_token(authorization)
    return get_service().logout(token)


@router.get("/auth-terminal/pending")
def auth_terminal_pending(
    contact: str,
    x_api_key: str | None = Header(default = None)
):
    require_api_key(x_api_key)
    return get_service().terminal_events(contact)


@router.post("/auth-terminal/respond")
def auth_terminal_respond(
    request: TerminalResponseRequest,
    x_api_key: str | None = Header(default = None)
):
    require_api_key(x_api_key)
    return get_service().terminal_response(request)

