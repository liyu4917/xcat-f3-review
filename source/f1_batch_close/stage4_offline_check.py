"""阶段4离线自检：验证 CLAIM→daemon resume→单写入者 控制面闭环（不下单、不碰生产库）。

覆盖 GPT 裁决 + 本轮发现的 4 处断链：
  P1-1 CLAIM 写全 batch_close_tickets 快照（daemon 能取到票）
  P1-2 身份统一（真实 terminal_id + F3_ACTOR_ID，不把 actor 当终端ID）
  P1-3 daemon resume 跳过 prepare（不重复建批 UNIQUE 冲突）+ 单写入者 CAS
  P1-4 六路径来源分类（synthetic event.type 精确映射）
  + 空/缺失仓位拒绝、FROZEN/UNKNOWN fail-closed、映射回写
用临时库（tempfile），绝不触碰实盘 copier.db。
"""
import os
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "f1_batch_close"))

from app.database.db import Database
from app.fullclose_arbiter import (
    FullCloseIntentSubmitter, CloseRightReader, F3_ACTOR_ID, F3_CHANNEL,
    LS_HANDED_OFF, OWNER_CLAIMED,
)
import app.f3_executor_daemon as daemon

PASS, FAIL = [], []


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))


def make_target(ticket, ident=100, mid=7, vol=0.03):
    return {"ticket": ticket, "identifier": ident, "mapping_id": mid,
            "symbol": "ETHUSD", "side": "BUY", "volume": vol, "step": 0.01,
            "units": int(round(vol / 0.01)), "remaining_units": int(round(vol / 0.01)),
            "snapshot_version": 1}


def main():
    tmp = tempfile.mkdtemp(prefix="stage4_")
    db_path = os.path.join(tmp, "copier.db")
    db = Database(db_path)
    sub = FullCloseIntentSubmitter(db)
    TID = "term-real-slave-001"

    print("\n=== 1. CLAIM 写全快照 (P1-1) ===")
    targets = [make_target(5101, 100, 7), make_target(5102, 101, 8, 0.05)]
    r = sub.claim_for_f3(batch_id="fc-batch-001", terminal_id=TID,
                         master_login=40021868, source_path="MASTER_SIGNAL",
                         trigger_event_key="act-001", targets=targets)
    check("CLAIM 返回 ok", r.get("ok") is True, str(r))
    rows = db.query("SELECT * FROM batch_close_tickets WHERE batch_id='fc-batch-001'")
    check("batch_close_tickets 写入 2 票（daemon 可取票）", len(rows) == 2, f"got {len(rows)}")
    border = db.query_one("SELECT execution_owner FROM batch_close_orders WHERE batch_id='fc-batch-001'")
    check("批次 execution_owner=CLAIMED_BY_F3", border["execution_owner"] == OWNER_CLAIMED)
    lease = db.query_one("SELECT owner_channel, owner_instance_id, owner_state FROM position_close_leases "
                         "WHERE terminal_id=? AND position_ticket=5101", (TID,))
    check("租约 channel=F3_CHANNEL", lease["owner_channel"] == F3_CHANNEL, lease["owner_channel"])
    check("租约 actor=F3_ACTOR_ID", lease["owner_instance_id"] == F3_ACTOR_ID, lease["owner_instance_id"])
    check("租约已推进 HANDED_OFF", lease["owner_state"] == LS_HANDED_OFF, lease["owner_state"])

    print("\n=== 2. 身份统一 (P1-2) ===")
    check("F3_ACTOR_ID 未被当作 terminal_id", lease["owner_instance_id"] != TID and TID.startswith("term-"))
    snap_tid = db.query_one("SELECT terminal_id FROM batch_close_tickets WHERE batch_id='fc-batch-001' LIMIT 1")
    check("快照 terminal_id = 真实终端ID", snap_tid["terminal_id"] == TID, snap_tid["terminal_id"])

    print("\n=== 3. daemon 取票 + resume 数据完整 (P1-3) ===")
    tks = daemon.collect_batch_tickets(db, "fc-batch-001")
    check("collect_batch_tickets 返回 2 票", len(tks) == 2)
    tgts = daemon._targets_from_tickets(tks)
    check("targets 还原 volume/step 正确", abs(tgts[0]["volume"] - 0.03) < 1e-9 and tgts[0]["units"] == 3,
          f"vol={tgts[0]['volume']} units={tgts[0]['units']}")
    # resume handoff 内存态（用一个假 controller）
    class FakeHandoff:
        pass
    class FakeCtl:
        pass
    ctl = FakeCtl()
    ctl.handoff = FakeHandoff()
    daemon._resume_handoff_tickets(ctl, tks)
    check("handoff._tickets 恢复 2 票", len(ctl.handoff._tickets) == 2)
    check("handoff._tickets 带 lease_version", all("lease_version" in v for v in ctl.handoff._tickets.values()))

    print("\n=== 4. 单写入者 CAS ===")
    check("首个 writer 拿到 CAS", daemon._claim_single_writer(db, "fc-batch-001") is True)
    check("第二个 writer 被拒", daemon._claim_single_writer(db, "fc-batch-001") is False)
    # 复位供后续
    db.execute("UPDATE batch_close_orders SET execution_owner='CLAIMED_BY_F3' WHERE batch_id='fc-batch-001'")

    print("\n=== 5. 空/缺失仓位拒绝 (GPT P1-1) ===")
    r2 = sub.claim_for_f3(batch_id="fc-batch-bad", terminal_id=TID, master_login=0,
                          source_path="MASTER_SIGNAL", trigger_event_key="act-bad",
                          targets=[make_target(0, vol=0.0)])
    check("空 ticket + 0 volume 被拒", r2.get("ok") is False, str(r2))
    r3 = sub.claim_for_f3(batch_id="fc-batch-empty", terminal_id=TID, master_login=0,
                          source_path="MASTER_SIGNAL", trigger_event_key="act-empty", targets=[])
    check("空 targets 被拒", r3.get("ok") is False)

    print("\n=== 6. worker 执行权查询（单写入者 SKIP/fail-closed）===")
    reader = CloseRightReader(db_path)  # 只读新连接
    v = reader.close_right_owner(TID, 5101)
    check("F3 活动租约 → worker SKIP", v.action == "SKIP", v.action)
    # 冻结态
    db.execute("UPDATE position_close_leases SET owner_state='FROZEN' WHERE terminal_id=? AND position_ticket=5101", (TID,))
    v2 = reader.close_right_owner(TID, 5101)
    check("FROZEN → worker FAIL_CLOSED", v2.action == "FAIL_CLOSED", v2.action)
    db.execute("UPDATE position_close_leases SET owner_state='UNKNOWN' WHERE terminal_id=? AND position_ticket=5101", (TID,))
    v3 = reader.close_right_owner(TID, 5101)
    check("UNKNOWN → worker FAIL_CLOSED", v3.action == "FAIL_CLOSED", v3.action)
    db.execute("UPDATE position_close_leases SET owner_state='HANDED_OFF' WHERE terminal_id=? AND position_ticket=5101", (TID,))

    print("\n=== 7. 六路径来源分类 (P1-4) ===")
    cases = [
        ("MANUAL_CLOSE_ALL", "MANUAL_CLOSE_ALL"),
        ("MANUAL_CLOSE_ACCOUNT", "MANUAL_CLOSE_ONE"),
        ("EARLY_FILL_TIMEOUT", "EARLY_FILL_TIMEOUT"),
        ("RECONCILE_CLOSE", "RECONCILER_MASTER_GONE"),
        ("POSITION_CLOSE_FULL", "MASTER_SIGNAL"),
    ]
    from app.controller import AppController
    for et, expected in cases:
        got = AppController._infer_close_source({}, event_type=et)
        check(f"event.type={et} → {expected}", got == expected, got)
    # 参数回退（reconciler 用 _reconcile）
    check("params._reconcile 回退分类", AppController._infer_close_source({"_reconcile": True}) == "RECONCILER_MASTER_GONE")

    print("\n=== 8. mapping 回写 ===")
    # 造 terminal + mapping（FK 完整性）
    db.execute("INSERT OR IGNORE INTO terminals(id,name,terminal_path,role) VALUES(?,?,?,?)",
               ("term-real-slave-001", "test-slave", "/fake", "slave"))
    db.execute("INSERT INTO copy_mappings(id,master_login,master_position_id,master_order_id,master_symbol,slave_terminal_id,status,created_at_ms) "
               "VALUES(7,40021868,100,0,'ETHUSD','term-real-slave-001','OPEN',0)")
    db.execute("INSERT INTO copy_mappings(id,master_login,master_position_id,master_order_id,master_symbol,slave_terminal_id,status,created_at_ms) "
               "VALUES(8,40021868,101,0,'ETHUSD','term-real-slave-001','OPEN',0)")
    n = daemon._writeback_mappings(db, tks, {5101: 1, 5102: 1})
    check("F3 成交后回写 mapping CLOSED", n == 2, f"n={n}")
    mstat = db.query_one("SELECT status FROM copy_mappings WHERE id=7")
    check("mapping 状态=CLOSED", mstat["status"] == "CLOSED", mstat["status"])
    # deal_count=0 的票不回写（防误标）
    db.execute("UPDATE copy_mappings SET status='OPEN' WHERE id=8")
    n2 = daemon._writeback_mappings(db, tks, {5101: 1, 5102: 0})
    check("deal_count=0 不回写（防误标成交）", n2 == 1, f"n2={n2}")

    db.close()
    print(f"\n{'='*50}")
    print(f"自检结果: PASS={len(PASS)} FAIL={len(FAIL)}")
    if FAIL:
        print("失败项:", FAIL)
        sys.exit(1)
    print("全部通过 — 阶段4控制面闭环离线验证 SUCCESS")


if __name__ == "__main__":
    main()
