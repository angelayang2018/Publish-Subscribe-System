import hashlib
import hmac
import os
import re
import secrets
import sqlite3
import time

from fastapi import APIRouter, Header, HTTPException
from pydantic import BaseModel

from database import Database
from models import Subscription


router = APIRouter(prefix="/account")
_service = None


class SignupRequest(BaseModel):
    contact: str
    username: str
    password: str
    account_type: str = "user"


class LoginRequest(BaseModel):
    username: str
    password: str


class Accounts(Database):
    def __init__(self, broker):
        self.broker = broker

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

    def signup(self, request: SignupRequest):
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

        if not request.password:
            raise HTTPException(
                status_code = 400,
                detail = "Password is required"
            )

        contact_type = "email" if "@" in contact else "phone"

        if contact_type == "phone":
            digits = re.sub(r"\D", "", contact)
            if len(digits) < 7:
                raise HTTPException(
                    status_code = 400,
                    detail = "Phone number is not valid"
                )

        salt, password_hash = self.hash_secret(request.password)
        with self.connect() as connection:
            try:
                connection.execute(
                    """
                    INSERT INTO accounts (
                        username, contact, contact_type, password_hash, password_salt,
                        signup_date, account_type
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (username, contact, contact_type, password_hash, salt, self.utc_now(), account_type)
                )
            except sqlite3.IntegrityError as error:
                username_taken = connection.execute(
                    "SELECT 1 FROM accounts WHERE username = ?", (username,)
                ).fetchone()
                detail = "User already exists" if username_taken else (
                    "Email is already in use" if contact_type == "email" else "Phone number is already in use"
                )
                raise HTTPException(status_code=409, detail=detail) from error

        return {"status": "ok", "username": username}

    def login(self, request: LoginRequest):
        self.cleanup_expired()
        account = self.fetch_one(
            """
            SELECT username, account_type, password_salt, password_hash
            FROM accounts
            WHERE username = ?
            """,
            (request.username.strip(),)
        )
        if account is None or not self.verify_secret(
            request.password, account["password_salt"], account["password_hash"]
        ):
            raise HTTPException(status_code=401, detail="Invalid username or password")

        username = account["username"]
        self.ensure_follow_subscriptions(username)
        token = secrets.token_urlsafe(32)
        now = time.time()
        with self.connect() as connection:
            connection.execute(
                """
                INSERT INTO sessions (token_hash, username, created_at, expires_at)
                VALUES (?, ?, ?, ?)
                """,
                (self.token_hash(token), username, now, now + self.session_timeout)
            )
            connection.execute(
                "UPDATE accounts SET login_state = 'ONLINE' WHERE username = ?",
                (username,)
            )

        return {
            "status": "ok",
            "session_token": token,
            "username": username,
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


@router.post("/signup")
def signup(request: SignupRequest, x_api_key: str | None = Header(default=None)):
    require_api_key(x_api_key)
    return get_service().signup(request)


@router.post("/login")
def login(request: LoginRequest, x_api_key: str | None = Header(default=None)):
    require_api_key(x_api_key)
    return get_service().login(request)


@router.post("/logout")
def logout(
    authorization: str | None = Header(default = None),
    x_api_key: str | None = Header(default = None)
):
    require_api_key(x_api_key)
    token = bearer_token(authorization)
    return get_service().logout(token)
