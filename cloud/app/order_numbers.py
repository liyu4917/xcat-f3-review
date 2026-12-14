"""Collision-resistant order number generation shared by member/admin flows."""
from datetime import datetime, timezone
from uuid import uuid4


def generate_order_no(prefix: str, created_at: datetime | None = None) -> str:
    if prefix not in {"X", "A"}:
        raise ValueError("unsupported order number prefix")
    moment = created_at or datetime.now(timezone.utc)
    return f"{prefix}{moment:%Y%m%d}{uuid4().hex.upper()}"
