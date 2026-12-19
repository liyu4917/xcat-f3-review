"""离线检验：主账号 SL/TP 达成后核对（已平放过 / 没平跟平 / fail-closed）。

不碰生产库、不碰 MT5。用临时 SQLite + 真实 Database/Repo/CopyEngine，
构造 CLOSE_FULL 事件 + close_full 动作 + mapping，再喂入 worker 的各种结果，
验证 on_action_result 的核对语义。

判定口径（2026-12-14 用户定稿：保留原生 SL/TP + 事后核对）：
  - 从端已平(absent) + 主账号CLOSE_FULL事件确认 -> 核对通过，mapping CLOSED，action VERIFIED
  - unknown/partial/rejected/absent但无主事件确认 -> 不放过，原 RECONCILIATION/FAILED 语义
  - 重复结果 -> 幂等（已终态直接返回）
  - F3 仲裁 -90/-91/-92 走 unknown 分支，绝不被本次放过
"""
from __future__ import annotations

import os
import sys
import tempfile
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from app.core import constants as C
from app.database.db import Database
from app.database.repository import Repository
from app.engine.copy_engine import CopyEngine

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [OK]   {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name}  {detail}")


def build_case(db: Database, *, event_type: str = C.EventType.POSITION_CLOSE_FULL.value,
               master_pos: int = 0, verify: str = "absent",
               error_code: int = -7, retcode: int = 0, ok: bool = False):
    """造一条 close_full 场景：events + event_actions + copy_mappings。"""
    repo = Repository(db)
    eng = CopyEngine(repo, None)  # on_action_result 不依赖 mapper
    ev_id = "ev_" + uuid.uuid4().hex[:12]
    action_id = "ac_" + uuid.uuid4().hex[:12]
    tid = "term-recon-slave"
    # 每个 case 用唯一键，避免 copy_mappings UNIQUE 冲突（测试隔离）
    seq = uuid.uuid4().hex[:6]
    slave_ticket = int(f"9{int(seq, 16) % 10**7:07d}")
    if not master_pos:
        master_pos = int(f"8{int(uuid.uuid4().hex[:6], 16) % 10**7:07d}")

    db.execute(
        "INSERT OR IGNORE INTO terminals(id,name,terminal_path,role) VALUES(?,?,?,?)",
        (tid, "recon-slave", "/fake/terminal64.exe", "slave"))
    repo.insert_event({
        "id": ev_id,
        "event_key": f"CLOSE:{master_pos}:{ev_id}",
        "type": event_type,
        "master_login": 40021868,
        "position_id": master_pos,  # insert_event 内部映射到 events.master_position_id
        "symbol": "XAUUSD",
        "state": C.EventState.DETECTED.value,
        "detected_at_ms": 1,
    })
    repo.insert_action(action_id, ev_id, tid,
                       {"_type": "close_full", "slave_position_id": 90001},
                       state=C.ActionState.SENT.value)
    mid = repo.insert_mapping(
        master_login=40021868, master_position_id=master_pos,
        master_order_id=0, master_symbol="XAUUSD",
        slave_terminal_id=tid, slave_symbol="XAUUSD",
        slave_position_id=slave_ticket, slave_volume_current=0.1,
        status=C.MappingStatus.OPEN.value, created_at_ms=1)
    data = {"verify": verify}
    if verify == "partial":
        data["remaining_volume"] = 0.05
    return repo, eng, action_id, ev_id, mid, {
        "ok": ok, "data": data, "error": "position not found",
        "error_code": error_code, "retcode": retcode,
        "latencies": {}, "result_latency_us": 100,
    }


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="recon_")
    db = Database(os.path.join(tmp, "copier.db"))

    print("\n=== 1. 已平放过：absent + 主账号 CLOSE_FULL 确认 ===")
    repo, eng, aid, eid, mid, r = build_case(db)
    st = eng.on_action_result(aid, **r)
    check("action 标 VERIFIED", st == C.ActionState.VERIFIED.value, st)
    m = db.query_one("SELECT status,error_message FROM copy_mappings WHERE id=?", (mid,))
    check("mapping 标 CLOSED", m["status"] == C.MappingStatus.CLOSED.value, m["status"])
    check("mapping 记核对原因", "reconciled" in (m["error_message"] or ""), m["error_message"])
    ev = db.query_one("SELECT state FROM events WHERE id=?", (eid,))
    check("事件核对通过 VERIFIED", ev["state"] == C.EventState.VERIFIED.value, ev["state"])

    print("\n=== 2. 幂等：重复同一结果不改变状态 ===")
    st2 = eng.on_action_result(aid, **r)
    check("重复结果仍 VERIFIED", st2 == C.ActionState.VERIFIED.value, st2)

    print("\n=== 3. unknown 不放过：维持 RECONCILIATION_REQUIRED ===")
    repo, eng, aid, eid, mid, r = build_case(db, verify="unknown", error_code=-8)
    r["error"] = "positions_get None"
    st = eng.on_action_result(aid, **r)
    check("action RECONCILIATION_REQUIRED",
          st == C.ActionState.RECONCILIATION_REQUIRED.value, st)
    m = db.query_one("SELECT status FROM copy_mappings WHERE id=?", (mid,))
    check("mapping 保持 OPEN 不误标 CLOSED",
          m["status"] == C.MappingStatus.OPEN.value, m["status"])

    print("\n=== 4. partial 不放过：有残量走 PARTIAL ===")
    repo, eng, aid, eid, mid, r = build_case(db, verify="partial", error_code=0)
    r["error"] = "residual volume"
    st = eng.on_action_result(aid, **r)
    check("action RECONCILIATION_REQUIRED",
          st == C.ActionState.RECONCILIATION_REQUIRED.value, st)
    m = db.query_one("SELECT status,slave_volume_current FROM copy_mappings WHERE id=?", (mid,))
    check("mapping PARTIAL + 残量记录",
          m["status"] == C.MappingStatus.PARTIAL.value
          and abs(float(m["slave_volume_current"]) - 0.05) < 1e-9,
          f"{m['status']}/{m['slave_volume_current']}")

    print("\n=== 5. F3 仲裁码不放过：-90/-91/-92 走 unknown ===")
    for ec in (-90, -91, -92):
        repo, eng, aid, eid, mid, r = build_case(
            db, verify="unknown", error_code=ec)
        r["error"] = "f3 arbiter"
        st = eng.on_action_result(aid, **r)
        check(f"error_code={ec} 不放过",
              st == C.ActionState.RECONCILIATION_REQUIRED.value, st)

    print("\n=== 6. absent 但非主账号 CLOSE_FULL 事件：不放过（fail-closed）===")
    repo, eng, aid, eid, mid, r = build_case(
        db, event_type="RECONCILE_CLOSE", verify="absent", error_code=-7)
    st = eng.on_action_result(aid, **r)
    check("合成事件 absent 仍 RECONCILIATION_REQUIRED",
          st == C.ActionState.RECONCILIATION_REQUIRED.value, st)

    print("\n=== 7. absent 但无 master_position_id：不放过 ===")
    repo, eng, aid, eid, mid, r = build_case(db, verify="absent", error_code=-7)
    db.execute("UPDATE events SET master_position_id=NULL WHERE id=?", (eid,))
    st = eng.on_action_result(aid, **r)
    check("无主仓位确认不放过",
          st == C.ActionState.RECONCILIATION_REQUIRED.value, st)

    print("\n=== 8. rejected 不放过：FAILED ===")
    repo, eng, aid, eid, mid, r = build_case(db, verify="rejected", error_code=10006)
    r["error"] = "market closed"
    st = eng.on_action_result(aid, **r)
    check("action FAILED", st == C.ActionState.FAILED.value, st)

    print(f"\n{'='*46}\n通过 {PASS} / 失败 {FAIL}\n{'='*46}")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
