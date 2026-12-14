# -*- coding: utf-8 -*-
"""F3 0005 迁移幂等与回滚再升级测试（GPT 三轮 P1-1）。

前置迁移 0001~0004 在 SQLite 上不支持（0001 用了 ALTER CONSTRAINT），
因此用 `alembic stamp 0004` 只标记版本，**真实执行 0005 的 upgrade/downgrade/upgrade**。
覆盖：
- upgrade 0005 建表/索引/触发器成功。
- append-only 触发器拒绝 UPDATE / DELETE。
- downgrade 0004（no-op）不删表不删数据。
- 再次 upgrade 0005 幂等成功（P1-1 核心），版本号恢复，历史记录保留。
- jti 唯一索引仍生效（重复 jti 被拒，新 jti 可写）。
运行：.venv_test/Scripts/python.exe test_f3_migration.py
"""
from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path

from sqlalchemy import create_engine, text

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
from app.f3_credential_guard import is_append_only_installed  # noqa: E402

PASS = 0
FAIL = 0


def ok(name: str, cond: bool) -> None:
    global PASS, FAIL
    if not cond:
        FAIL += 1
        print("  FAIL", name)
        return
    PASS += 1
    print("  PASS", name)


def main() -> None:
    global PASS, FAIL
    with tempfile.TemporaryDirectory(prefix="f3_migration_test_", ignore_cleanup_errors=True) as td:
        db = Path(td) / "migration.db"
        env = dict(os.environ)
        env["DATABASE_URL"] = "sqlite+aiosqlite:///" + db.as_posix()
        env["SECRET_KEY"] = "test-secret-migration"

        def alembic(*args: str):
            return subprocess.run(
                [sys.executable, "-m", "alembic", *args],
                env=env, cwd=str(ROOT), capture_output=True, text=True,
                encoding="utf-8", errors="replace",
            )

        def current_version() -> str:
            r = alembic("current")
            return next((ln.strip() for ln in r.stdout.splitlines()
                         if ln.strip() and not ln.startswith("INFO")), "")

        print("=== 1. 首次升级 stamp 0004 → upgrade 0005 ===")
        ok("stamp 0004 成功", alembic("stamp", "0004").returncode == 0)
        r = alembic("upgrade", "0005")
        ok("upgrade 0005 成功", r.returncode == 0)
        ok("版本号为 0005", current_version() == "0005 (head)")

        conn = sqlite3.connect(str(db))
        tables = {r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        ok("审计表已创建", "f3_credential_issues" in tables)
        trgs = {r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name='f3_credential_issues'")}
        ok("两个防篡改触发器就位",
           {"trg_f3_cred_no_update", "trg_f3_cred_no_delete"}.issubset(trgs))

        jti1 = str(uuid.uuid4())
        admin = uuid.uuid4().hex
        conn.execute(
            "INSERT INTO f3_credential_issues "
            "(id,outcome,admin_id,role,worker_id,fault_event_id,jti,kid,"
            "issued_at_ms,expires_at_ms,deny_reason,ip_address) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            (uuid.uuid4().hex, "issued", admin, "super_admin", "w1", "e1",
             jti1, "kid-x", 1700000000000, 1700000300000, None, "127.0.0.1"),
        )
        conn.commit()
        ok("issued 记录写入成功",
           conn.execute("SELECT COUNT(*) FROM f3_credential_issues").fetchone()[0] == 1)

        print("=== 2. append-only 触发器拒绝 UPDATE / DELETE ===")
        try:
            conn.execute("UPDATE f3_credential_issues SET role='operator'")
            conn.commit()
            ok("UPDATE 被拒绝", False)
        except sqlite3.IntegrityError:
            conn.rollback()
            ok("UPDATE 被拒绝", True)
        try:
            conn.execute("DELETE FROM f3_credential_issues")
            conn.commit()
            ok("DELETE 被拒绝", False)
        except sqlite3.IntegrityError:
            conn.rollback()
            ok("DELETE 被拒绝", True)
        conn.close()

        print("=== 3. downgrade 0004（no-op）保留表与数据 ===")
        r = alembic("downgrade", "0004")
        ok("downgrade 0004 成功", r.returncode == 0)
        ok("版本号变为 0004", current_version() == "0004")
        conn = sqlite3.connect(str(db))
        ok("回滚后表仍在", "f3_credential_issues" in {
            r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")})
        ok("回滚后历史记录仍在",
           conn.execute("SELECT COUNT(*) FROM f3_credential_issues").fetchone()[0] == 1)
        conn.close()

        print("=== 4. P1-1 核心：再次 upgrade 0005 幂等成功 ===")
        r = alembic("upgrade", "0005")
        ok("误 downgrade 后重新 upgrade 成功（不再因表已存在失败）",
           r.returncode == 0)
        if r.returncode != 0:
            print("     stderr:", (r.stdout + r.stderr)[-800:])
        ok("版本号恢复 0005", current_version() == "0005 (head)")

        conn = sqlite3.connect(str(db))
        ok("重新升级后历史记录未丢失",
           conn.execute("SELECT COUNT(*) FROM f3_credential_issues").fetchone()[0] == 1)
        try:
            conn.execute(
                "INSERT INTO f3_credential_issues "
                "(id,outcome,admin_id,role,jti,kid) VALUES (?,?,?,?,?,?)",
                (uuid.uuid4().hex, "denied", admin, "operator", str(uuid.uuid4()), "kid-x"),
            )
            conn.commit()
            ok("重新升级后仍可写入新记录", True)
        except Exception:  # noqa: BLE001
            conn.rollback()
            ok("重新升级后仍可写入新记录", False)
        try:
            conn.execute(
                "INSERT INTO f3_credential_issues "
                "(id,outcome,admin_id,role,jti,kid) VALUES (?,?,?,?,?,?)",
                (uuid.uuid4().hex, "issued", admin, "operator", jti1, "kid-x"),
            )
            conn.commit()
            ok("重复 jti 被唯一索引拒绝", False)
        except sqlite3.IntegrityError:
            conn.rollback()
            ok("重复 jti 被唯一索引拒绝", True)
        conn.close()

        engine = create_engine("sqlite:///" + db.as_posix())
        try:
            with engine.connect() as c:
                ok("guard 自检确认触发器就位", is_append_only_installed(c))
        finally:
            engine.dispose()  # Windows 上必须释放连接，否则临时 DB 文件被锁无法清理

    print(f"\n=== RESULT: {PASS} passed, {FAIL} failed ===")
    if FAIL:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
