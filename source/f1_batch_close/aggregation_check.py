"""全平聚合离线验收：验证 N 个 CLOSE_FULL 合并成 1 个 batch（一次握手）。

用真实 claim_for_f3 + 生产库结构的临时副本模拟 controller 会话逻辑，不碰生产库、不碰 EA。
"""
import os, sys, time, tempfile, sqlite3
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.database.db import Database
from app.fullclose_arbiter import FullCloseIntentSubmitter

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

def main():
    src = r"C:/Users/Administrator/AppData/Local/TradingCopier/data/copier.db"
    tmp = os.path.join(tempfile.gettempdir(), "xcat_agg_check.db")
    for suf in ("", "-wal", "-shm"):
        p = tmp + suf
        if os.path.exists(p):
            os.remove(p)
    # 用生产库结构副本（backup API 复制含全部 schema）
    s = sqlite3.connect(src)
    d = sqlite3.connect(tmp)
    s.backup(d)
    s.close(); d.close()
    db = Database(tmp)
    sub = FullCloseIntentSubmitter(db)

    with db.tx() as cur:
        cur.execute("DELETE FROM batch_close_tickets")
        cur.execute("DELETE FROM batch_close_positions")
        cur.execute("DELETE FROM batch_close_orders")
        cur.execute("DELETE FROM position_close_leases")

    TID = "TERM-AGG-CHECK"
    ML = 40035931
    MERGE_MS = 400
    session = {}

    def locked(bid):
        row = db.query_one("SELECT execution_owner FROM batch_close_orders WHERE batch_id=?", (bid,))
        return row is None or row["execution_owner"] != "CLAIMED_BY_F3"

    def send_close_full(action_id, now_ms, tid=TID):
        sess = session.get(tid)
        if sess and (now_ms - sess["last_ms"]) <= MERGE_MS and not locked(sess["batch_id"]):
            bid = sess["batch_id"]
            sess["last_ms"] = now_ms
        else:
            bid = "fc-" + action_id[:16]
            session[tid] = {"batch_id": bid, "last_ms": now_ms}
        tk = 156560000 + int(action_id[-8:], 16)  # 低位才是序号；真实量级避免 0 被拒
        target = {"ticket": tk, "identifier": tk, "mapping_id": 1,
                  "symbol": "XAUUSD", "side": "BUY", "volume": 0.01,
                  "step": 0.01, "units": 1, "remaining_units": 1}
        res = sub.claim_for_f3(batch_id=bid, terminal_id=tid, master_login=ML,
                               source_path="MASTER_SIGNAL", trigger_event_key=action_id,
                               targets=[target])
        return bid, res

    base = int(time.time() * 1000)
    bids = []
    for i in range(14):
        bid, _ = send_close_full(f"{i:016x}", base + i * 8)  # 0..104ms
        bids.append(bid)
    check("14笔复用1个batch_id", len(set(bids)) == 1, f"-> {len(set(bids))} batch")

    bid = bids[0]
    n = db.query_one("SELECT count(*) c FROM batch_close_tickets WHERE batch_id=?", (bid,))["c"]
    check("batch内含14票", n == 14, f"-> tickets={n}")

    # daemon settle 查询：批次静默后能选中
    settle_before = int(time.time() * 1000) - 500
    db.execute("UPDATE batch_close_orders SET created_at_ms=? WHERE batch_id=?",
               (settle_before - 1, bid))
    rows = db.query("SELECT batch_id FROM batch_close_orders "
                    "WHERE execution_owner=? AND created_at_ms<=? ORDER BY created_at_ms",
                    ("CLAIMED_BY_F3", settle_before))
    sel = [r["batch_id"] for r in rows]
    check("daemon选中已静默批次", bid in sel, f"-> selected={len(sel)}")

    # 未静默批次不选
    db.execute("UPDATE batch_close_orders SET created_at_ms=? WHERE batch_id=?",
               (int(time.time()*1000), bid))
    rows2 = db.query("SELECT batch_id FROM batch_close_orders "
                     "WHERE execution_owner=? AND created_at_ms<=? ORDER BY created_at_ms",
                     ("CLAIMED_BY_F3", settle_before))
    check("daemon不选未静默批次", all(r["batch_id"] != bid for r in rows2))

    # 迟到事件（窗口外）开新批次
    bid_late, _ = send_close_full("ff" * 8, base + 5000)
    check("迟到事件开新批次", bid_late != bid, f"-> new={bid_late[:16]}")

    # 锁定批次不接受追加（daemon 已 CAS 到 SUBMITTING）
    db.execute("UPDATE batch_close_orders SET execution_owner='SUBMITTING' WHERE batch_id=?", (bid,))
    bid_lock, _ = send_close_full("aa" * 8, base + 5010)
    check("锁定批次强制新批次", bid_lock != bid, f"-> new={bid_lock[:16]}")

    # 不同 terminal 不共享 batch
    bid_t2, _ = send_close_full("bb" * 8, base + 20, tid="TERM-OTHER")
    check("不同终端独立批次", bid_t2 != bid, f"-> other={bid_t2[:16]}")

    db.close()
    for suf in ("", "-wal", "-shm"):
        p = tmp + suf
        if os.path.exists(p):
            try: os.remove(p)
            except Exception: pass

    print(f"\n结果: PASS={PASS} FAIL={FAIL} | 临时库已清理，生产库未动")
    return 0 if FAIL == 0 else 1

if __name__ == "__main__":
    raise SystemExit(main())
