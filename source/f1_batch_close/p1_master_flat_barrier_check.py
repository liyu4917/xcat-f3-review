"""P1 MASTER_FLAT 屏障专项离线验收（隔离临时库，不碰生产库/EA/真实账户）。

覆盖：
1. 屏障有效(expected==collected, 批次CLAIMED) → barrier_ready=1，daemon 放行。
2. 开关关闭 → 不放行（回退静默窗口）。
3. expected_count 与 collected 不符 → 不放行。
4. 批次已被 daemon 接管(非CLAIMED) → 不放行。
5. 无匹配会话 → 不放行。
6. daemon 选批 SQL：barrier_ready=1 立即选中；缺省0走静默窗口。
7. 幂等：重复屏障不重复放行。

用法：python f1_batch_close/p1_master_flat_barrier_check.py
"""
import os
import sys
import time
import tempfile
import sqlite3

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.database.db import Database
from app.database.migrations import migrate
from app.controller import AppController

PASS = 0
FAIL = 0
SRC = r"C:/Users/Administrator/AppData/Local/TradingCopier/data/copier.db"
CLEANUP = []


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name} {detail}")
    else:
        FAIL += 1
        print(f"  FAIL  {name} {detail}")


def fresh_db(tag):
    tmp = os.path.join(tempfile.gettempdir(), f"xcat_p1_barrier_{tag}.db")
    for suf in ("", "-wal", "-shm"):
        p = tmp + suf
        if os.path.exists(p):
            os.remove(p)
    s = sqlite3.connect(SRC)
    d = sqlite3.connect(tmp)
    s.backup(d)
    s.close()
    db = Database(tmp)
    with db.tx() as cur:
        migrate(cur)  # 确保 V12 barrier 列存在
    CLEANUP.append(tmp)
    return tmp, db


def make_stub_ctrl(db, *, enabled=True, sessions=None):
    """轻量 stub：复用真实 on_master_flat_barrier 方法，注入最小依赖。"""
    ctrl = object.__new__(AppController)
    ctrl.db = db

    class _Repo:
        def __init__(self, on): self.on = on
        def get_setting_int(self, key, default):
            return 1 if self.on else 0
    ctrl.repo = _Repo(enabled)
    ctrl._fullclose_session = sessions or {}

    class _Store:
        def __init__(self): self.acts = []
        def add_activity(self, *a, **kw): self.acts.append((a, kw))
    ctrl.store = _Store()
    return ctrl


def make_batch(db, batch_id, owner="CLAIMED_BY_F3"):
    now = int(time.time() * 1000)
    with db.tx() as cur:
        cur.execute(
            "INSERT OR REPLACE INTO batch_close_orders"
            "(batch_id,source_id,source_path,master_login,source_epoch,"
            " trigger_event_key,direction,batch_state,execution_owner,created_at_ms) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (batch_id, "MASTER_SIGNAL", "MASTER_SIGNAL", 40035931, str(now),
             trigger_key(batch_id), "ALL", "PREPARING", owner, now))


def trigger_key(batch_id):
    return "p1-test-" + batch_id


def barrier(seq=100, expected=15, epoch=1, login=40035931):
    return {"type": "MASTER_FLAT", "seq": seq, "expected_count": expected,
            "flat_epoch": epoch, "source_id": "VPS_40035931",
            "master_login": login, "detected_at_ms": int(time.time() * 1000)}


def sess(batch_id, collected=15, login=40035931):
    return {"t1": {"batch_id": batch_id, "last_ms": int(time.time() * 1000),
                   "collected_count": collected, "seqs": [], "master_login": login}}


def get_mark(db, bid):
    return db.query_one(
        "SELECT barrier_ready, barrier_expected FROM batch_close_orders WHERE batch_id=?",
        (bid,))


def main():
    print("=" * 72)
    print("P1 MASTER_FLAT 屏障专项离线验收")
    print("=" * 72)

    # 1. 有效屏障
    print("\n[1] 屏障有效 → 放行")
    p, db = fresh_db("valid")
    bid = "fc-p1-valid"
    make_batch(db, bid)
    ctrl = make_stub_ctrl(db, enabled=True, sessions=sess(bid, 15))
    ctrl.on_master_flat_barrier(barrier(expected=15))
    m = get_mark(db, bid)
    check("barrier_ready=1", m["barrier_ready"] == 1, str(m["barrier_ready"]))
    check("barrier_expected=15", m["barrier_expected"] == 15, str(m["barrier_expected"]))

    # 2. 开关关闭
    print("\n[2] 开关关闭 → 不放行")
    p, db = fresh_db("off")
    bid = "fc-p1-off"
    make_batch(db, bid)
    ctrl = make_stub_ctrl(db, enabled=False, sessions=sess(bid, 15))
    ctrl.on_master_flat_barrier(barrier(expected=15))
    check("barrier_ready=0", get_mark(db, bid)["barrier_ready"] == 0)

    # 3. 数量不符
    print("\n[3] expected != collected → 不放行")
    p, db = fresh_db("mismatch")
    bid = "fc-p1-mismatch"
    make_batch(db, bid)
    ctrl = make_stub_ctrl(db, enabled=True, sessions=sess(bid, 10))
    ctrl.on_master_flat_barrier(barrier(expected=15))
    check("barrier_ready=0", get_mark(db, bid)["barrier_ready"] == 0)

    # 4. 批次已接管
    print("\n[4] 批次非CLAIMED(已接管) → 不放行")
    p, db = fresh_db("locked")
    bid = "fc-p1-locked"
    make_batch(db, bid, owner="SUBMITTING")
    ctrl = make_stub_ctrl(db, enabled=True, sessions=sess(bid, 15))
    ctrl.on_master_flat_barrier(barrier(expected=15))
    check("barrier_ready=0", get_mark(db, bid)["barrier_ready"] == 0)

    # 5. 无匹配会话
    print("\n[5] 无匹配会话 → 不放行")
    p, db = fresh_db("nosess")
    bid = "fc-p1-nosess"
    make_batch(db, bid)
    ctrl = make_stub_ctrl(db, enabled=True, sessions={})
    ctrl.on_master_flat_barrier(barrier(expected=15))
    check("barrier_ready=0", get_mark(db, bid)["barrier_ready"] == 0)

    # 6. daemon 选批 SQL
    print("\n[6] daemon 选批：屏障标记 / 静默窗口")
    p, db = fresh_db("select")
    bid_ready = "fc-p1-ready"
    bid_quiet = "fc-p1-quiet"
    bid_new = "fc-p1-new"
    make_batch(db, bid_ready, owner="CLAIMED_BY_F3")
    make_batch(db, bid_quiet, owner="CLAIMED_BY_F3")
    make_batch(db, bid_new, owner="CLAIMED_BY_F3")
    now = int(time.time() * 1000)
    # ready: 刚创建(未静默)但 barrier_ready=1
    with db.tx() as cur:
        cur.execute("UPDATE batch_close_orders SET barrier_ready=1,barrier_at_ms=? "
                    "WHERE batch_id=?", (now, bid_ready))
    # quiet: 创建时间超过静默窗口
    with db.tx() as cur:
        cur.execute("UPDATE batch_close_orders SET created_at_ms=?, updated_at_ms=? "
                    "WHERE batch_id=?", (now - 5000, now - 5000, bid_quiet))
    # new: 刚创建且 updated_at_ms=now（模拟 claim 刚写入），未静默无屏障
    with db.tx() as cur:
        cur.execute("UPDATE batch_close_orders SET updated_at_ms=? WHERE batch_id=?",
                    (now, bid_new))
    settle_before = now - 500  # BATCH_SETTLE_MS
    rows = db.query(
        "SELECT batch_id, barrier_ready FROM batch_close_orders "
        "WHERE execution_owner=? AND "
        "(barrier_ready=1 OR COALESCE(updated_at_ms, created_at_ms)<=?)",
        ("CLAIMED_BY_F3", settle_before))
    ids = {r["batch_id"]: r["barrier_ready"] for r in rows}
    check("barrier_ready=1 立即选中(未静默)", bid_ready in ids, str(ids))
    check("静默窗口批次选中", bid_quiet in ids, str(ids))
    check("新批次(未静默无屏障)不选", bid_new not in ids, str(ids))

    # 7. 幂等
    print("\n[7] 重复屏障幂等")
    p, db = fresh_db("idem")
    bid = "fc-p1-idem"
    make_batch(db, bid)
    ctrl = make_stub_ctrl(db, enabled=True, sessions=sess(bid, 15))
    ctrl.on_master_flat_barrier(barrier(expected=15))
    ctrl.on_master_flat_barrier(barrier(expected=15))
    m = get_mark(db, bid)
    check("barrier_ready 仍为1", m["barrier_ready"] == 1)

    # 清理
    for tmp in CLEANUP:
        for suf in ("", "-wal", "-shm"):
            pp = tmp + suf
            if os.path.exists(pp):
                try:
                    os.remove(pp)
                except OSError:
                    pass

    print("\n" + "=" * 72)
    print(f"结果: {PASS} PASS / {FAIL} FAIL")
    print("=" * 72)
    if FAIL:
        sys.exit(1)


if __name__ == "__main__":
    main()
