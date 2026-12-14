"""One-time CLI bootstrap for the first super administrator.

Run from the repository root:
    python -m cloud.app.bootstrap_admin

Requires XCAT_BOOTSTRAP_ADMIN_USERNAME and XCAT_BOOTSTRAP_ADMIN_PASSWORD.
It refuses to run when any admin identity already exists.
"""
import asyncio
import os

from sqlalchemy import select, text

from .database import SessionLocal
from .models import AdminUser
from .security import hash_password


async def bootstrap_admin() -> None:
    username = os.environ.get("XCAT_BOOTSTRAP_ADMIN_USERNAME", "").strip().lower()
    password = os.environ.get("XCAT_BOOTSTRAP_ADMIN_PASSWORD", "")
    if not username or len(username) > 64:
        raise SystemExit("Set a valid XCAT_BOOTSTRAP_ADMIN_USERNAME (1-64 chars).")
    if len(password) < 12 or len(password.encode("utf-8")) > 72:
        raise SystemExit("Bootstrap password must be 12+ chars and at most 72 UTF-8 bytes.")

    async with SessionLocal() as db:
        # Serialize first-admin bootstrap attempts across concurrent operators.
        await db.execute(text('SELECT pg_advisory_xact_lock(731942610284)'))
        existing = await db.scalar(select(AdminUser.id).limit(1))
        if existing is not None:
            raise SystemExit("Admin bootstrap refused: an admin account already exists.")

        admin = AdminUser(
            username=username,
            password_hash=hash_password(password),
            status="active",
            role="super_admin",
        )
        db.add(admin)
        try:
            await db.commit()
        except Exception:
            await db.rollback()
            raise
        print(f"Created initial super administrator: {username}")


if __name__ == "__main__":
    asyncio.run(bootstrap_admin())
