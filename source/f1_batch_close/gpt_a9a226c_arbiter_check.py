"""GTP a9a226c 仲裁改动专项离线验收（不碰生产库/EA/真实账户）。

覆盖：
1. 同 batch 重复 CLOSE_FULL（同 ticket 同 ident）幂等，不重复入批。
2. 同 batch 同 ticket 不同 ident 身份冲突 → 整批拒绝。
3. 新票 CLAIM 冲突 → 整批回滚，不出现部分票归 F3 部分票归 worker。
4. claim_for_f3 写 updated_at_ms，daemon 静默窗口从最后票计时（不是首票）。

用法：python f1_batch_close/gpt_a9a226c_arbiter_check.py
"""
import os
import sys
import time
import tempfile
import sqlite3

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.database.db import Database
from app.fullclose_arbiter import (
    FullCloseIntentSubmitter, OWNER_CLAIMED, F3_ACTOR_ID, F3_CHANNEL,
)

PASS = 0
FAIL = 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name} {detail}")
    else:
        FAIL += 1
        print(f"  FAIL  {name} {detail}")


SRC = r"C:/Users/Administrator/AppData/Local/TradingCopier/data/copier.db"
CLEANUP = []


def fresh_db(tag):
    """从生产库结构复制一个隔离临时库，清空 F3 相关表（每个场景独立文件）。"""
    tmp = os.path.join(tempfile.gettempdir(), f"xcat_a9a226c_{tag}.db")
    for suf in ("", "-wal", "-shm"):
        p = tmp + suf
        if os.path.exists(p):
            os.remove(p)
    s = sqlite3.connect(SRC)
    d = sqlite3.connect(tmp)
    s.backup(d)
    s.close()
    d.close()
    CLEANUP.append(tmp)
    db = Database(tmp)
    with db.tx() as cur:
        cur.execute("DELETE FROM batch_close_tickets")
        cur.execute("DELETE FROM batch_close_positions")
        cur.execute("DELETE FROM batch_close_orders")
        cur.execute("DELETE FROM position_close_leases")
    return db


def target(ticket, ident=None, volume=0.01):
    return {
        "ticket": ticket,
        "identifier": ident if ident is not None else ticket + 1_000_000,
        "mapping_id": 1,
        "symbol": "XAUUSD",
        "side": "BUY",
        "volume": volume,
        "step": 0.01,
        "units": 1,
        "remaining_units": 1,
    }


def claim(sub, *, bid, tid, key, targets):
    return sub.claim_for_f3(
        batch_id=bid, terminal_id=tid, master_login=40035931,
        source_path="MASTER_SIGNAL", trigger_event_key=key, targets=targets)


def n_tickets(db, bid):
    return db.query_one(
        "SELECT count(*) c FROM batch_close_tickets WHERE batch_id=?", (bid,))["c"]


def main():
    # --- 1. 重复票幂等 ---
    db = fresh_db("dup")
    sub = FullCloseIntentSubmitter(db)
    bid = "fc-dup-check"
    tid = "TERM-A9-DUP"
    t = target(1001)
    r1 = claim(sub, bid=bid, tid=tid, key="e1", targets=[t])
    r2 = claim(sub, bid=bid, tid=tid, key="e1", targets=[t])
    check("首次 CLAIM 成功", r1.get("ok") is True, f"-> {r1.get('reason')}")
    check("重复 CLOSE_FULL 幂等成功", r2.get("ok") is True, f"-> {r2.get('reason')}")
    check("重复票只入批一次", n_tickets(db, bid) == 1, f"-> tickets={n_tickets(db, bid)}")
    n_lease = db.query_one(
        "SELECT count(*) c FROM position_close_leases WHERE terminal_id=? AND position_ticket=?",
        (tid, 1001))["c"]
    check("重复票租约只有一条", n_lease == 1, f"-> leases={n_lease}")

    # --- 2. 身份不一致拒绝 ---
    bad = target(1001, ident=999999999)
    r3 = claim(sub, bid=bid, tid=tid, key="e1", targets=[bad])
    check("身份不一致被拒绝", r3.get("ok") is False, f"-> {r3.get('reason')}")
    check("身份不一致不改变已有票", n_tickets(db, bid) == 1)
    ident_row = db.query_one(
        "SELECT position_identifier FROM batch_close_tickets "
        "WHERE batch_id=? AND terminal_id=? AND position_ticket=?", (bid, tid, 1001))
    check("原票身份未被篡改",
          ident_row and int(ident_row["position_identifier"]) == t["identifier"],
          f"-> {ident_row['position_identifier'] if ident_row else 'none'}")

    # --- 3. CLAIM 冲突整批回滚 ---
    db2 = fresh_db("conflict")
    sub2 = FullCloseIntentSubmitter(db2)
    repo = sub2._get_repo()
    check("Repo 可用", repo is not None, f"-> {sub2._repo_err}")
    tid2 = "TERM-A9-CONFLICT"
    now_ms = int(time.time() * 1000)
    # 让 ticket 2001 被别的 owner / 别的 batch 持有
    repo.acquire_close_right(tid2, 2001, 3_000_001, "PYTHON", "OTHER_ACTOR",
                             now_ms, "other-batch")
    bid2 = "fc-conflict-check"
    r4 = claim(sub2, bid=bid2, tid=tid2, key="e2",
               targets=[target(2001, ident=3_000_001), target(2002, ident=3_000_002)])
    check("新票 CLAIM 冲突整批失败", r4.get("ok") is False, f"-> {r4.get('reason')}")
    check("整批回滚：冲突批次无票", n_tickets(db2, bid2) == 0,
          f"-> tickets={n_tickets(db2, bid2)}")
    n_lease_2002 = db2.query_one(
        "SELECT count(*) c FROM position_close_leases WHERE terminal_id=? AND position_ticket=?",
        (tid2, 2002))["c"]
    check("整批回滚：无半接管票", n_lease_2002 == 0, f"-> lease2002={n_lease_2002}")

    # --- 4. updated_at_ms 与静默窗口 ---
    db3 = fresh_db("settle")
    sub3 = FullCloseIntentSubmitter(db3)
    bid3 = "fc-settle-check"
    r5 = claim(sub3, bid=bid3, tid="TERM-A9-SETTLE", key="e3",
               targets=[target(3001), target(3002)])
    check("CLAIM 成功（静默测试）", r5.get("ok") is True, f"-> {r5.get('reason')}")
    row = db3.query_one(
        "SELECT created_at_ms, updated_at_ms, execution_owner FROM batch_close_orders "
        "WHERE batch_id=?", (bid3,))
    check("批次 execution_owner=CLAIMED_BY_F3", row["execution_owner"] == OWNER_CLAIMED)
    check("updated_at_ms 已写入", int(row["updated_at_ms"] or 0) > 0,
          f"-> {row['updated_at_ms']}")
    # 模拟首票很老、最后票很新（14 票陆续到达的场景）：
    # 把 created_at_ms 改到 10 秒前，updated_at_ms 保持当前。
    stale = int(time.time() * 1000) - 10_000
    with db3.tx() as cur:
        cur.execute("UPDATE batch_close_orders SET created_at_ms=? WHERE batch_id=?",
                    (stale, bid3))
    settle_before = int(time.time() * 1000) - 500
    rows_new = db3.query(
        "SELECT batch_id FROM batch_close_orders "
        "WHERE execution_owner=? AND COALESCE(updated_at_ms, created_at_ms)<=? "
        "ORDER BY COALESCE(updated_at_ms, created_at_ms)",
        (OWNER_CLAIMED, settle_before))
    selected_new = any(r["batch_id"] == bid3 for r in rows_new)
    rows_old = db3.query(
        "SELECT batch_id FROM batch_close_orders "
        "WHERE execution_owner=? AND created_at_ms<=?",
        (OWNER_CLAIMED, settle_before))
    selected_old = any(r["batch_id"] == bid3 for r in rows_old)
    check("新口径：静默窗口未满不选批", selected_new is False,
          f"-> new_selected={selected_new}")
    check("旧口径：首票老会误选批", selected_old is True,
          f"-> old_selected={selected_old}")
    # 再把 updated_at_ms 改老，验证新口径会选中
    with db3.tx() as cur:
        cur.execute("UPDATE batch_close_orders SET updated_at_ms=? WHERE batch_id=?",
                    (stale, bid3))
    rows_new2 = db3.query(
        "SELECT batch_id FROM batch_close_orders "
        "WHERE execution_owner=? AND COALESCE(updated_at_ms, created_at_ms)<=?",
        (OWNER_CLAIMED, settle_before))
    check("新口径：最后票静默后选批",
          any(r["batch_id"] == bid3 for r in rows_new2))

    # 清理临时库
    for p in set(CLEANUP):
        for suf in ("", "-wal", "-shm"):
            fp = p + suf
            if os.path.exists(fp):
                try:
                    os.remove(fp)
                except OSError:
                    pass
    print(f"\n结果: PASS={PASS} FAIL={FAIL} | 临时库已清理，生产库未动")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
