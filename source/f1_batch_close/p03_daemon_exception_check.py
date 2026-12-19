# -*- coding: utf-8 -*-
"""P0-3 离线验收：daemon 异常路径不二次崩溃、CLAIMED 不无限重试、UNKNOWN fail-closed。

针对 2026-12-14 真机失败：mark_owner 写不存在的 last_error 列 → sqlite3.OperationalError
掩盖原始握手异常 → batch 永久卡 CLAIMED → worker 见租约 SKIP → 一单没平。

用临时副本库（真实 schema + V9 迁移），逐项验证修复。
"""
import os, sys, shutil, tempfile, sqlite3

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from app.database.db import Database
from app.database.migrations import migrate
import app.f3_executor_daemon as D

PASS = 0
FAIL = 0

def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name}" + (f" — {detail}" if detail else ""))
    else:
        FAIL += 1
        print(f"  [FAIL] {name}" + (f" — {detail}" if detail else ""))

def fresh_db():
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    for s in (path, path + "-wal", path + "-shm"):
        if os.path.exists(s):
            os.remove(s)
    db = Database(path)
    with db.tx() as cur:
        migrate(cur)
    return db, path

def mk_batch(db, batch_id, owner="CLAIMED_BY_F3", with_tickets=True, final_state=None):
    now = int(__import__("time").time() * 1000)
    db.execute(
        "INSERT INTO batch_close_orders(batch_id, trigger_event_key, source_id, source_epoch,"
        " terminal_id, execution_owner, created_at_ms) VALUES(?,?,?,?,?,?,?)",
        (batch_id, f"ev-{batch_id}", "VPS01", 1, "TERM1", owner, now))
    if with_tickets:
        db.execute(
            "INSERT INTO batch_close_tickets(batch_id, master_position_id, position_ticket,"
            " symbol, side, volume, mapping_id, final_state) VALUES(?,?,?,?,?,?,?,?)",
            (batch_id, 1001, 111, "XAUUSD", "BUY", 0.01, 1, final_state))

class BoomFactory:
    """握手工厂：在第 n 次调用抛异常，模拟真机 StaleResult/ChecksumMismatch。"""
    def __init__(self, exc):
        self.exc = exc
        self.calls = 0
    def __call__(self, batch_id, targets):
        self.calls += 1
        raise self.exc

print("=" * 64)
print("P0-3 daemon 异常路径离线验收（真机失败场景复现）")
print("=" * 64)

# ---- 1. V9 诊断列存在 ----
print("\n[1] V9 迁移诊断列")
db, path = fresh_db()
cols = [r[1] for r in db.query("PRAGMA table_info(batch_close_orders)")]
need = ["last_error", "last_deal_count", "last_submitted", "updated_at_ms", "attempt_count"]
check("五列齐全", all(c in cols for c in need),
      "缺失:" + str([c for c in need if c not in cols]) if not all(c in cols for c in need) else str(need))
db.close(); os.remove(path)

# ---- 2. mark_owner 白名单拒绝未知字段（不再拼进 SQL 崩库）----
print("\n[2] mark_owner 字段白名单")
db, path = fresh_db()
mk_batch(db, "B-WL")
try:
    D.mark_owner(db, "B-WL", "UNKNOWN", bogus_field="x")
    check("未知字段被拒绝", False, "未抛 ValueError")
except ValueError as e:
    check("未知字段被拒绝", True, str(e)[:60])
except Exception as e:
    check("未知字段被拒绝", False, f"抛了非ValueError: {type(e).__name__}")
# 合法字段写入成功
try:
    D.mark_owner(db, "B-WL", "UNKNOWN", last_error="test")
    v = db.query_one("SELECT execution_owner,last_error FROM batch_close_orders WHERE batch_id='B-WL'")
    check("合法字段写入成功", v["execution_owner"] == "UNKNOWN" and v["last_error"] == "test")
except Exception as e:
    check("合法字段写入成功", False, str(e))
db.close(); os.remove(path)

# ---- 3. 核心：握手异常 → safe_mark_owner 落 UNKNOWN，不再二次崩溃 ----
print("\n[3] 握手异常路径（真机失败复现）")
db, path = fresh_db()
mk_batch(db, "B-EXC")
f = BoomFactory(RuntimeError("StaleResult: checksum mismatch"))
res = D.run_once(db, f, "B-EXC")
v = db.query_one("SELECT execution_owner,last_error FROM batch_close_orders WHERE batch_id='B-EXC'")
check("run_once 未抛异常、返回失败", res.get("ok") is False)
check("batch 落 UNKNOWN（非卡 CLAIMED）", v["execution_owner"] == "UNKNOWN", str(v["execution_owner"]))
check("原始异常写入 last_error", "StaleResult" in (v["last_error"] or ""), str(v["last_error"])[:60])
db.close(); os.remove(path)

# ---- 4. UNKNOWN / FROZEN fail-closed 不被再次执行 ----
print("\n[4] UNKNOWN/FROZEN fail-closed")
for st in ("UNKNOWN", "FROZEN"):
    db, path = fresh_db()
    mk_batch(db, "B-FC", owner=st)
    f = BoomFactory(RuntimeError("should not be called"))
    res = D.run_once(db, f, "B-FC")
    check(f"{st} 不执行且未改状态", res.get("ok") is False and f.calls == 0,
          f"calls={f.calls} reason={res.get('reason')}")
    db.close(); os.remove(path)

# ---- 5. 无票据 CLAIMED 冻结不回退 ----
print("\n[5] 无票据 CLAIMED → UNKNOWN")
db, path = fresh_db()
mk_batch(db, "B-NOTKT", with_tickets=False)
f = BoomFactory(RuntimeError("should not be called"))
res = D.run_once(db, f, "B-NOTKT")
v = db.query_one("SELECT execution_owner,last_error FROM batch_close_orders WHERE batch_id='B-NOTKT'")
check("无票据落 UNKNOWN", v["execution_owner"] == "UNKNOWN")
check("握手未被调用", f.calls == 0)
db.close(); os.remove(path)

# ---- 6. CLAIMED 无限重试保护 ----
print("\n[6] CLAIMED 重试上限")
db, path = fresh_db()
mk_batch(db, "B-RETRY")
f = BoomFactory(RuntimeError("persistent handshake fail"))
reasons = []
for _ in range(D.MAX_CLAIMED_ATTEMPTS + 3):
    reasons.append(D.run_once(db, f, "B-RETRY").get("reason"))
v = db.query_one("SELECT execution_owner,attempt_count,last_error FROM batch_close_orders WHERE batch_id='B-RETRY'")
check(f"超过{D.MAX_CLAIMED_ATTEMPTS}次后冻结", v["execution_owner"] == "UNKNOWN",
      f"attempt_count={v['attempt_count']}")
check("触发 retry limit 终态", any("retry limit" in (r or "") for r in reasons))
# 冻结后不再执行
calls_before = f.calls
D.run_once(db, f, "B-RETRY")
check("冻结后握手不再调用", f.calls == calls_before, f"calls {calls_before}->{f.calls}")
db.close(); os.remove(path)

print("\n" + "=" * 64)
print(f"结果: {PASS} PASS / {FAIL} FAIL")
print("=" * 64)
sys.exit(1 if FAIL else 0)
