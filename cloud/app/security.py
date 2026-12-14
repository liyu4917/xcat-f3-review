"""Password hashing and versioned JWT helpers for customer authentication."""
from datetime import datetime, timedelta, timezone
from uuid import UUID

import bcrypt
import jwt

from .config import settings


def hash_password(password: str) -> str:
    encoded = password.encode("utf-8")
    # bcrypt only processes up to 72 bytes; reject instead of silently truncating.
    if len(encoded) > 72:
        raise ValueError("password must not exceed 72 UTF-8 bytes")
    return bcrypt.hashpw(encoded, bcrypt.gensalt()).decode("utf-8")


def verify_password(password: str, password_hash: str) -> bool:
    try:
        encoded = password.encode("utf-8")
        if len(encoded) > 72:
            return False
        return bcrypt.checkpw(encoded, password_hash.encode("utf-8"))
    except (ValueError, TypeError, AttributeError):
        return False


def create_access_token(user_id: UUID, token_version: int) -> str:
    """Create a token bound to a UUID user and the current DB token_version."""
    if not isinstance(user_id, UUID):
        raise TypeError("user_id must be UUID")
    if type(token_version) is not int or token_version < 0:
        raise ValueError("token_version must be a non-negative integer")

    expire = datetime.now(timezone.utc) + timedelta(
        minutes=settings.ACCESS_TOKEN_EXPIRE_MINUTES
    )
    payload = {"sub": str(user_id), "tv": token_version, "exp": expire}
    return jwt.encode(payload, settings.SECRET_KEY, algorithm=settings.ALGORITHM)


def decode_access_token(token: str) -> tuple[UUID, int] | None:
    """Return (user_uuid, token_version); reject malformed and legacy tokens."""
    try:
        payload = jwt.decode(
            token, settings.SECRET_KEY, algorithms=[settings.ALGORITHM]
        )
        user_id = UUID(payload["sub"])
        token_version = payload["tv"]
        # bool is an int subclass; do not accept it as a version number.
        if type(token_version) is not int or token_version < 0:
            return None
        return user_id, token_version
    except (jwt.PyJWTError, KeyError, TypeError, ValueError):
        return None
