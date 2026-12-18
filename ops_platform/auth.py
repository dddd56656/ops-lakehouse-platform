"""Pure-stdlib SSO authentication core sharing the unified OpsDatabase WAL store.

Features:
- Real HS256 JWT (rejects `alg=none`, non-HS256 algorithms, tampering, expiry, nbf, bad iss/typ)
- Salted PBKDF2-HMAC-SHA256 password hashing with constant-time verification
- Refresh-token rotation + replay-triggered session family revocation (committed BEFORE raising!)
- 7-role multi-tenant RBAC matrix (`platform_admin`, `tenant_admin`, `dept_operator`, `analyst`,
  `sync_worker`, `viewer`, `external_client`)
- Commit-safe `audit_logs` writes outside rollback transactions
"""

from __future__ import annotations

import base64
from dataclasses import dataclass
import hashlib
import hmac
import json
import secrets
import sqlite3
import time
from typing import Any, Callable

from .db import OpsDatabase

DEFAULT_PBKDF2_ITERATIONS = 120_000
DEFAULT_ACCESS_TTL_SECONDS = 900  # 15 minutes
DEFAULT_REFRESH_TTL_SECONDS = 7 * 24 * 3600  # 7 days
DEFAULT_ISSUER = "ops-lakehouse-platform"

# 7-role multi-tenant RBAC permission matrix.
# Cross-tenant access strictly requires `tenant:cross` regardless of other permissions.
DEFAULT_ROLE_PERMISSIONS: dict[str, set[str]] = {
    "platform_admin": {
        "telemetry:read",
        "telemetry:ingest",
        "alerts:read",
        "alerts:ack",
        "orders:read",
        "orders:write",
        "orders:transition",
        "orders:cancel",
        "gis:read",
        "gis:write",
        "saga:read",
        "saga:write",
        "outbox:read",
        "outbox:write",
        "outbox:dispatch",
        "outbox:replay",
        "scd2:read",
        "scd2:write",
        "scd2:audit",
        "recommender:read",
        "recommender:eval",
        "audit:read",
        "nasa:read",
        "auth:admin",
        "tenant:cross",
    },
    "tenant_admin": {
        "telemetry:read",
        "telemetry:ingest",
        "alerts:read",
        "alerts:ack",
        "orders:read",
        "orders:write",
        "orders:transition",
        "orders:cancel",
        "gis:read",
        "gis:write",
        "saga:read",
        "saga:write",
        "outbox:read",
        "outbox:write",
        "outbox:dispatch",
        "outbox:replay",
        "scd2:read",
        "scd2:write",
        "scd2:audit",
        "recommender:read",
        "recommender:eval",
        "audit:read",
        "nasa:read",
        "auth:admin",
    },
    "dept_operator": {
        "telemetry:read",
        "telemetry:ingest",
        "alerts:read",
        "alerts:ack",
        "gis:read",
        "gis:write",
        "orders:read",
        "orders:write",
        "orders:transition",
        "saga:read",
        "saga:write",
        "outbox:read",
        "outbox:write",
        "outbox:dispatch",
        "outbox:replay",
        "scd2:read",
        "scd2:write",
        "recommender:read",
        "nasa:read",
    },
    "analyst": {
        "telemetry:read",
        "alerts:read",
        "gis:read",
        "orders:read",
        "saga:read",
        "scd2:read",
        "scd2:audit",
        "recommender:read",
        "recommender:eval",
        "audit:read",
        "nasa:read",
    },
    "sync_worker": {
        "telemetry:ingest",
        "outbox:read",
        "outbox:write",
        "outbox:dispatch",
    },
    "viewer": {
        "telemetry:read",
        "alerts:read",
        "gis:read",
        "orders:read",
        "saga:read",
        "outbox:read",
        "scd2:read",
        "recommender:read",
        "nasa:read",
    },
    "external_client": {
        "nasa:read",
    },
}

# Local sandbox demo accounts (disable with `--no-seed-demo` outside local dev/testing).
DEMO_ACCOUNTS: tuple[tuple[str, str, str, str, list[str]], ...] = (
    ("platform_admin", "AdminDemo#2026!", "tenant-a", "platform", ["platform_admin"]),
    ("tenant_admin", "TenantAdmin#2026!", "tenant-a", "tenant-ops", ["tenant_admin"]),
    ("operator", "OperatorDemo#2026!", "tenant-a", "logistics-ops", ["dept_operator"]),
    ("analyst", "AnalystDemo#2026!", "tenant-a", "data-lab", ["analyst"]),
    ("sync_worker", "SyncWorker#2026!", "tenant-a", "sync-bus", ["sync_worker"]),
    ("viewer", "ViewerDemo#2026!", "tenant-a", "gis", ["viewer"]),
    ("external", "ExternalDemo#2026!", "tenant-a", "zhiyuan-app", ["external_client"]),
    ("tenant_b_operator", "TenantBOps#2026!", "tenant-b", "fleet-b", ["dept_operator"]),
    ("tenant_b_viewer", "TenantBDemo#2026!", "tenant-b", "billing", ["viewer"]),
)


class AuthError(Exception):
    """Base authentication/authorization error."""


class AuthenticationError(AuthError):
    """Invalid username/password or disabled account."""


class InvalidTokenError(AuthError):
    """Malformed, wrongly signed, wrong-type, or mismatched-issuer JWT."""


class TokenExpiredError(InvalidTokenError):
    """JWT `exp` claim is in the past."""


class TokenRevokedError(InvalidTokenError):
    """JWT `jti` is revoked or refresh-token replay was detected."""


class AuthorizationError(AuthError):
    """Authenticated principal lacks required RBAC permission or tenant scope."""


@dataclass(frozen=True)
class TokenPair:
    """Issued access + refresh token pair and safe user profile."""

    access_token: str
    refresh_token: str
    expires_in: int
    refresh_expires_in: int
    user: dict[str, Any]
    token_type: str = "Bearer"

    def to_dict(self) -> dict[str, Any]:
        return {
            "token_type": self.token_type,
            "access_token": self.access_token,
            "refresh_token": self.refresh_token,
            "expires_in": self.expires_in,
            "refresh_expires_in": self.refresh_expires_in,
            "user": self.user,
        }


def b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def b64url_decode(segment: str) -> bytes:
    if not isinstance(segment, str) or not segment:
        raise InvalidTokenError("Empty base64url segment")
    padding = "=" * (-len(segment) % 4)
    try:
        return base64.urlsafe_b64decode((segment + padding).encode("ascii"))
    except (ValueError, UnicodeEncodeError) as exc:
        raise InvalidTokenError("Invalid base64url encoding") from exc


def hash_password(password: str, *, iterations: int = DEFAULT_PBKDF2_ITERATIONS) -> str:
    if not isinstance(password, str) or not password:
        raise ValueError("Password must be a non-empty string")
    if iterations < 10_000:
        raise ValueError("PBKDF2 iterations must be >= 10000")
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iterations)
    return f"pbkdf2_sha256${iterations}${b64url_encode(salt)}${b64url_encode(digest)}"


def verify_password(password: str, encoded: str) -> bool:
    if not isinstance(password, str) or not isinstance(encoded, str):
        return False
    parts = encoded.split("$")
    if len(parts) != 4 or parts[0] != "pbkdf2_sha256":
        return False
    try:
        iterations = int(parts[1])
        if iterations < 1:
            return False
        salt = b64url_decode(parts[2])
        expected = b64url_decode(parts[3])
    except (ValueError, InvalidTokenError):
        return False
    derived = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iterations)
    return hmac.compare_digest(derived, expected)


def _sign_hs256(signing_input: bytes, secret: str) -> str:
    if not isinstance(secret, str) or len(secret) < 16:
        raise ValueError("JWT signing secret must be at least 16 characters")
    sig = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    return b64url_encode(sig)


def encode_jwt(payload: dict[str, Any], secret: str) -> str:
    if not isinstance(payload, dict):
        raise ValueError("JWT payload must be a dict")
    header = {"alg": "HS256", "typ": "JWT"}
    header_b64 = b64url_encode(
        json.dumps(header, separators=(",", ":"), sort_keys=True).encode("utf-8")
    )
    payload_b64 = b64url_encode(
        json.dumps(payload, separators=(",", ":"), sort_keys=True, ensure_ascii=False).encode(
            "utf-8"
        )
    )
    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    return f"{header_b64}.{payload_b64}.{_sign_hs256(signing_input, secret)}"


def decode_jwt(
    token: str,
    secret: str,
    *,
    now: float | None = None,
    expected_type: str | None = None,
    issuer: str | None = None,
    revoked_checker: Callable[[str], bool] | None = None,
) -> dict[str, Any]:
    if not isinstance(token, str):
        raise InvalidTokenError("Token must be a string")
    parts = token.split(".")
    if len(parts) != 3:
        raise InvalidTokenError("JWT must have exactly 3 segments")
    header_b64, payload_b64, sig_b64 = parts
    try:
        header = json.loads(b64url_decode(header_b64).decode("utf-8"))
        payload = json.loads(b64url_decode(payload_b64).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InvalidTokenError("Malformed JWT JSON") from exc

    if not isinstance(header, dict) or not isinstance(payload, dict):
        raise InvalidTokenError("JWT header and payload must be JSON objects")
    if header.get("alg") != "HS256" or header.get("typ") != "JWT":
        raise InvalidTokenError("Unsupported JWT algorithm or type")

    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    expected_sig = _sign_hs256(signing_input, secret)
    if not hmac.compare_digest(sig_b64, expected_sig):
        raise InvalidTokenError("Invalid JWT signature")

    current_time = time.time() if now is None else float(now)
    exp = payload.get("exp")
    if not isinstance(exp, (int, float)):
        raise InvalidTokenError("JWT missing numeric exp claim")
    if current_time >= float(exp):
        raise TokenExpiredError("JWT has expired")

    nbf = payload.get("nbf")
    if nbf is not None:
        if not isinstance(nbf, (int, float)):
            raise InvalidTokenError("JWT has non-numeric nbf claim")
        if current_time < float(nbf):
            raise InvalidTokenError("JWT is not yet valid")

    if issuer is not None and payload.get("iss") != issuer:
        raise InvalidTokenError("JWT issuer mismatch")
    if expected_type is not None and payload.get("typ") != expected_type:
        raise InvalidTokenError(f"Expected token type '{expected_type}'")

    jti = payload.get("jti")
    if revoked_checker is not None:
        if not isinstance(jti, str) or not jti:
            raise InvalidTokenError("JWT missing jti claim required for revocation check")
        if revoked_checker(jti):
            raise TokenRevokedError("JWT has been revoked")

    return payload


def _permission_matches(granted: str, required: str) -> bool:
    if granted == "*" or granted == required:
        return True
    if granted.endswith(":*"):
        return required.startswith(granted[:-1])
    return False


def expand_permissions(
    roles: list[str] | tuple[str, ...] | set[str],
    role_matrix: dict[str, set[str]] | None = None,
) -> set[str]:
    matrix = DEFAULT_ROLE_PERMISSIONS if role_matrix is None else role_matrix
    perms: set[str] = set()
    for role in roles:
        perms.update(matrix.get(role, ()))
    return perms


def has_permission(
    roles: list[str] | tuple[str, ...] | set[str],
    permission: str,
    *,
    role_matrix: dict[str, set[str]] | None = None,
    user_tenant: str | None = None,
    target_tenant: str | None = None,
    user_department: str | None = None,
    target_department: str | None = None,
    enforce_department: bool = False,
) -> bool:
    perms = expand_permissions(roles, role_matrix)

    if target_tenant is not None and user_tenant is not None and target_tenant != user_tenant:
        if not any(_permission_matches(p, "tenant:cross") for p in perms):
            return False

    if (
        enforce_department
        and target_department is not None
        and user_department is not None
        and target_department != user_department
    ):
        has_admin_override = any(
            _permission_matches(p, "auth:admin") or _permission_matches(p, "tenant:cross")
            for p in perms
        )
        if not has_admin_override:
            return False

    return any(_permission_matches(p, permission) for p in perms)


class OpsAuthService:
    """Unified SSO/RBAC service backed by the shared OpsDatabase WAL store."""

    def __init__(
        self,
        db: OpsDatabase,
        *,
        jwt_secret: str | None = None,
        issuer: str = DEFAULT_ISSUER,
        access_ttl_seconds: int = DEFAULT_ACCESS_TTL_SECONDS,
        refresh_ttl_seconds: int = DEFAULT_REFRESH_TTL_SECONDS,
        pbkdf2_iterations: int = DEFAULT_PBKDF2_ITERATIONS,
        role_matrix: dict[str, set[str]] | None = None,
    ) -> None:
        self.db = db
        self.jwt_secret = jwt_secret if jwt_secret is not None else secrets.token_urlsafe(32)
        if len(self.jwt_secret) < 16:
            raise ValueError("jwt_secret must be at least 16 characters")
        self.issuer = issuer
        self.access_ttl_seconds = int(access_ttl_seconds)
        self.refresh_ttl_seconds = int(refresh_ttl_seconds)
        self.pbkdf2_iterations = int(pbkdf2_iterations)
        self.role_matrix = (
            {k: set(v) for k, v in DEFAULT_ROLE_PERMISSIONS.items()}
            if role_matrix is None
            else {k: set(v) for k, v in role_matrix.items()}
        )

    @staticmethod
    def _safe_user(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "user_id": row["user_id"],
            "username": row["username"],
            "tenant_id": row["tenant_id"],
            "department": row["department"],
            "roles": json.loads(row["roles_json"]),
            "is_active": bool(row["is_active"]),
        }

    def register_user(
        self,
        username: str,
        password: str,
        *,
        tenant_id: str = "tenant-a",
        department: str = "engineering",
        roles: list[str] | tuple[str, ...] = ("viewer",),
        user_id: str | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        clean_username = username.strip()
        if not clean_username:
            raise ValueError("username cannot be empty")
        role_list = sorted(set(roles))
        if not role_list:
            raise ValueError("At least one role is required")
        for role in role_list:
            if role not in self.role_matrix:
                raise ValueError(f"Unknown role: {role}")

        uid = user_id or f"usr_{secrets.token_hex(8)}"
        ts = time.time() if now is None else float(now)
        pw_hash = hash_password(password, iterations=self.pbkdf2_iterations)

        with self.db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO users
                    (user_id, username, password_hash, tenant_id, department, roles_json, is_active, created_at)
                VALUES (?, ?, ?, ?, ?, ?, 1, ?)
                """,
                (uid, clean_username, pw_hash, tenant_id, department, json.dumps(role_list), ts),
            )
            self.db.write_audit_log(
                "user.registered",
                actor=clean_username,
                tenant_id=tenant_id,
                resource_type="user",
                resource_id=uid,
                detail={"roles": role_list, "department": department},
                now=ts,
                conn=conn,
            )
            row = conn.execute("SELECT * FROM users WHERE user_id = ?", (uid,)).fetchone()
        return self._safe_user(row)

    def seed_default_users(self) -> dict[str, str]:
        passwords: dict[str, str] = {}
        for username, password, tenant_id, dept, roles in DEMO_ACCOUNTS:
            with self.db.lock:
                exists = self.db.conn.execute(
                    "SELECT 1 FROM users WHERE username = ?", (username,)
                ).fetchone()
            if not exists:
                self.register_user(
                    username,
                    password,
                    tenant_id=tenant_id,
                    department=dept,
                    roles=roles,
                )
            passwords[username] = password
        return passwords

    def _issue_pair_locked(
        self,
        conn: sqlite3.Connection,
        row: sqlite3.Row,
        *,
        family_id: str,
        now: float,
    ) -> tuple[TokenPair, str]:
        roles = json.loads(row["roles_json"])
        access_jti = f"acc_{secrets.token_hex(12)}"
        refresh_jti = f"ref_{secrets.token_hex(12)}"
        iat = int(now)
        access_exp = iat + self.access_ttl_seconds
        refresh_exp = iat + self.refresh_ttl_seconds

        access_payload = {
            "iss": self.issuer,
            "sub": row["user_id"],
            "username": row["username"],
            "tenant_id": row["tenant_id"],
            "department": row["department"],
            "roles": roles,
            "typ": "access",
            "jti": access_jti,
            "iat": iat,
            "nbf": iat,
            "exp": access_exp,
        }
        refresh_payload = {
            "iss": self.issuer,
            "sub": row["user_id"],
            "tenant_id": row["tenant_id"],
            "typ": "refresh",
            "fid": family_id,
            "jti": refresh_jti,
            "iat": iat,
            "nbf": iat,
            "exp": refresh_exp,
        }
        access_token = encode_jwt(access_payload, self.jwt_secret)
        refresh_token = encode_jwt(refresh_payload, self.jwt_secret)

        conn.execute(
            """
            INSERT INTO refresh_tokens
                (jti, family_id, user_id, tenant_id, issued_at, expires_at, revoked)
            VALUES (?, ?, ?, ?, ?, ?, 0)
            """,
            (refresh_jti, family_id, row["user_id"], row["tenant_id"], iat, refresh_exp),
        )
        pair = TokenPair(
            access_token=access_token,
            refresh_token=refresh_token,
            expires_in=self.access_ttl_seconds,
            refresh_expires_in=self.refresh_ttl_seconds,
            user=self._safe_user(row),
        )
        return pair, refresh_jti

    def authenticate(
        self,
        username: str,
        password: str,
        *,
        now: float | None = None,
    ) -> TokenPair:
        ts = time.time() if now is None else float(now)
        clean_user = username.strip()
        with self.db.lock:
            row = self.db.conn.execute(
                "SELECT * FROM users WHERE username = ?", (clean_user,)
            ).fetchone()

        if row is None or not verify_password(password, row["password_hash"]):
            # Commit-safe audit log written completely outside any failing transaction.
            self.db.write_audit_log(
                "auth.login_failed",
                actor=clean_user,
                tenant_id=row["tenant_id"] if row is not None else None,
                resource_type="auth",
                outcome="denied",
                detail={"reason": "bad_credentials"},
                now=ts,
            )
            raise AuthenticationError("Invalid username or password")

        if not row["is_active"]:
            self.db.write_audit_log(
                "auth.login_failed",
                actor=clean_user,
                tenant_id=row["tenant_id"],
                resource_type="auth",
                outcome="denied",
                detail={"reason": "inactive_user"},
                now=ts,
            )
            raise AuthenticationError("User account is disabled")

        family_id = f"fam_{secrets.token_hex(8)}"
        with self.db.transaction() as conn:
            pair, _ = self._issue_pair_locked(conn, row, family_id=family_id, now=ts)
            self.db.write_audit_log(
                "auth.login_succeeded",
                actor=clean_user,
                tenant_id=row["tenant_id"],
                resource_type="session",
                resource_id=family_id,
                detail={"roles": json.loads(row["roles_json"])},
                now=ts,
                conn=conn,
            )
        return pair

    def is_jti_revoked(self, jti: str) -> bool:
        with self.db.lock:
            row = self.db.conn.execute(
                "SELECT 1 FROM revoked_jtis WHERE jti = ?", (jti,)
            ).fetchone()
            return row is not None

    def _revoke_jti_locked(
        self,
        conn: sqlite3.Connection,
        jti: str,
        token_type: str,
        user_id: str,
        expires_at: float,
        reason: str,
        now: float,
    ) -> None:
        conn.execute(
            """
            INSERT OR IGNORE INTO revoked_jtis
                (jti, token_type, user_id, expires_at, revoked_at, reason)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (jti, token_type, user_id, expires_at, now, reason),
        )

    def _revoke_family_locked(
        self,
        conn: sqlite3.Connection,
        family_id: str,
        reason: str,
        now: float,
    ) -> int:
        rows = conn.execute(
            "SELECT jti, user_id, expires_at FROM refresh_tokens WHERE family_id = ? AND revoked = 0",
            (family_id,),
        ).fetchall()
        conn.execute(
            "UPDATE refresh_tokens SET revoked = 1 WHERE family_id = ?",
            (family_id,),
        )
        for row in rows:
            self._revoke_jti_locked(
                conn, row["jti"], "refresh", row["user_id"], float(row["expires_at"]), reason, now
            )
        return len(rows)

    def verify_access_token(self, token: str, *, now: float | None = None) -> dict[str, Any]:
        claims = decode_jwt(
            token,
            self.jwt_secret,
            now=now,
            expected_type="access",
            issuer=self.issuer,
            revoked_checker=self.is_jti_revoked,
        )
        with self.db.lock:
            user = self.db.conn.execute(
                "SELECT is_active FROM users WHERE user_id = ?", (claims.get("sub"),)
            ).fetchone()
        if user is None or not user["is_active"]:
            raise AuthenticationError("User no longer active")
        return claims

    def refresh_tokens(self, refresh_token: str, *, now: float | None = None) -> TokenPair:
        ts = time.time() if now is None else float(now)
        claims = decode_jwt(
            refresh_token,
            self.jwt_secret,
            now=ts,
            expected_type="refresh",
            issuer=self.issuer,
            revoked_checker=None,
        )
        jti = claims.get("jti")
        family_id = claims.get("fid")
        user_id = claims.get("sub")
        if not isinstance(jti, str) or not isinstance(family_id, str) or not isinstance(user_id, str):
            raise InvalidTokenError("Refresh token missing required session claims")

        replay_detected = False
        inactive_detected = False
        revoked_count = 0
        tenant_id: str | None = None
        pair: TokenPair | None = None

        with self.db.transaction() as conn:
            session = conn.execute(
                "SELECT * FROM refresh_tokens WHERE jti = ?", (jti,)
            ).fetchone()
            if session is None:
                raise InvalidTokenError("Unknown refresh session")
            tenant_id = str(session["tenant_id"])

            if session["rotated_at"] is not None:
                # Commit family revocation & audit record cleanly BEFORE raising outside transaction!
                revoked_count = self._revoke_family_locked(conn, family_id, "refresh_reuse_detected", ts)
                replay_detected = True
            elif session["revoked"] or conn.execute(
                "SELECT 1 FROM revoked_jtis WHERE jti = ?", (jti,)
            ).fetchone():
                raise TokenRevokedError("Refresh token has been revoked")
            else:
                user = conn.execute(
                    "SELECT * FROM users WHERE user_id = ?", (user_id,)
                ).fetchone()
                if user is None or not user["is_active"]:
                    revoked_count = self._revoke_family_locked(conn, family_id, "user_inactive", ts)
                    inactive_detected = True
                else:
                    pair, new_refresh_jti = self._issue_pair_locked(conn, user, family_id=family_id, now=ts)
                    conn.execute(
                        """
                        UPDATE refresh_tokens
                        SET rotated_at = ?, replaced_by_jti = ?, revoked = 1
                        WHERE jti = ?
                        """,
                        (ts, new_refresh_jti, jti),
                    )
                    self._revoke_jti_locked(
                        conn, jti, "refresh", user_id, float(session["expires_at"]), "rotated", ts
                    )
                    self.db.write_audit_log(
                        "auth.token_rotated",
                        actor=user["username"],
                        tenant_id=user["tenant_id"],
                        resource_type="session",
                        resource_id=family_id,
                        detail={"old_jti": jti, "new_jti": new_refresh_jti},
                        now=ts,
                        conn=conn,
                    )

        if replay_detected:
            # Written outside transaction so replay audit can never be rolled back.
            self.db.write_audit_log(
                "auth.refresh_replay_detected",
                actor=user_id,
                tenant_id=tenant_id,
                resource_type="session",
                resource_id=family_id,
                outcome="blocked",
                detail={"replayed_jti": jti, "revoked_family_count": revoked_count},
                now=ts,
            )
            raise TokenRevokedError("Refresh token reuse detected; session family revoked")

        if inactive_detected:
            self.db.write_audit_log(
                "auth.refresh_inactive_user",
                actor=user_id,
                tenant_id=tenant_id,
                resource_type="session",
                resource_id=family_id,
                outcome="blocked",
                detail={"revoked_family_count": revoked_count},
                now=ts,
            )
            raise AuthenticationError("User no longer active")

        assert pair is not None
        return pair

    def logout(
        self,
        *,
        access_token: str | None = None,
        refresh_token: str | None = None,
        now: float | None = None,
    ) -> dict[str, int]:
        ts = time.time() if now is None else float(now)
        revoked_access = 0
        revoked_refresh = 0
        with self.db.transaction() as conn:
            if access_token:
                try:
                    claims = decode_jwt(
                        access_token,
                        self.jwt_secret,
                        now=ts,
                        expected_type="access",
                        issuer=self.issuer,
                    )
                    self._revoke_jti_locked(
                        conn,
                        claims["jti"],
                        "access",
                        claims["sub"],
                        float(claims["exp"]),
                        "logout",
                        ts,
                    )
                    revoked_access += 1
                    self.db.write_audit_log(
                        "auth.logout_access",
                        actor=claims.get("username"),
                        tenant_id=claims.get("tenant_id"),
                        resource_type="token",
                        resource_id=claims["jti"],
                        now=ts,
                        conn=conn,
                    )
                except TokenExpiredError:
                    pass

            if refresh_token:
                try:
                    claims = decode_jwt(
                        refresh_token,
                        self.jwt_secret,
                        now=ts,
                        expected_type="refresh",
                        issuer=self.issuer,
                    )
                    revoked_refresh += self._revoke_family_locked(conn, claims["fid"], "logout", ts)
                    self.db.write_audit_log(
                        "auth.logout_refresh",
                        actor=claims.get("sub"),
                        tenant_id=claims.get("tenant_id"),
                        resource_type="session",
                        resource_id=claims["fid"],
                        detail={"revoked_refresh": revoked_refresh},
                        now=ts,
                        conn=conn,
                    )
                except TokenExpiredError:
                    pass

        return {"revoked_access": revoked_access, "revoked_refresh": revoked_refresh}

    def require_permission(
        self,
        claims: dict[str, Any],
        permission: str,
        *,
        target_tenant: str | None = None,
        target_department: str | None = None,
        enforce_department: bool = False,
        resource_type: str | None = None,
        resource_id: str | None = None,
    ) -> None:
        roles = claims.get("roles") or []
        if not has_permission(
            roles,
            permission,
            role_matrix=self.role_matrix,
            user_tenant=claims.get("tenant_id"),
            target_tenant=target_tenant,
            user_department=claims.get("department"),
            target_department=target_department,
            enforce_department=enforce_department,
        ):
            self.db.write_audit_log(
                "rbac.forbidden",
                actor=claims.get("username") or claims.get("sub"),
                tenant_id=claims.get("tenant_id"),
                resource_type=resource_type or permission.split(":")[0],
                resource_id=resource_id,
                outcome="denied",
                detail={
                    "required_permission": permission,
                    "target_tenant": target_tenant,
                    "roles": list(roles),
                },
            )
            raise AuthorizationError(
                f"Forbidden: missing permission '{permission}' or cross-tenant scope"
            )

    def purge_expired_revocations(self, *, now: float | None = None) -> int:
        ts = time.time() if now is None else float(now)
        with self.db.transaction() as conn:
            cur = conn.execute("DELETE FROM revoked_jtis WHERE expires_at <= ?", (ts,))
            return cur.rowcount

    def list_audit_logs(
        self,
        *,
        tenant_id: str | None = None,
        event_type: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        return self.db.list_audit_logs(tenant_id=tenant_id, event_type=event_type, limit=limit)
