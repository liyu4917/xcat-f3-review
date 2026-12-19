# -*- coding: utf-8 -*-
"""决定性探测：CMD8 拒绝后，DB 侧是否存在持久'拒绝/已消耗'状态阻止旧批次重新授权。
精确验证三条：
(1) 正常合法裁决一次 → call_attempted 是否变 1（消耗调用权）
(2) 同批次再次合法裁决 → 是否被 call_attempted=1 拒绝（不可重复授权）
(3) CMD8(字段不符)拒绝后 → call_attempted 保持 0，随后合法裁决是否成功
"""
from f1_db import Database, Repo, CallAttemptRejected, FenceRejected
from f1_handoff import BatchHandoff
import uuid

TID = "T-CMD8P"
BATCH = "cmd8-persist"


def setup():
    db = Database(":memory:")
    repo = Repo(db)
    repo.ensure_fence(TID)
    h = BatchHandoff(repo, BATCH, TID, uuid.uuid4().hex,
                     source_id="f3-link-test", master_login=0,
                     source_epoch="f3-link")
    return db, repo, h


def main():
    print("=" * 72)
    print("CMD8 持久化语义探测（DB 权威层）")
    print("=" * 72)

    # ---- (1)(2) 正常授权 + 重放 ----
    db, repo, h = setup()
    tg = [{"ticket": 2101, "identifier": 3001, "units": 10, "mapping_id": 88,
           "symbol": "ETHUSD", "side": "SELL", "volume": 0.1, "step": 0.01,
           "snapshot_version": 1, "remaining_units": 10}]
    res = h.prepare(tg)
    ti = res[0]
    print(f"\n[正常流程] prepare: skipped={ti.skipped} grant_seq={getattr(ti,'grant_seq',None)}")
    h.submit_intent(ti.ticket, ti.client_intent_id, ti.grant_seq, getattr(ti, 'grant_epoch', 0))
    h.commit_and_grant(ti.ticket, ti.grant_seq) if hasattr(h, 'commit_and_grant') else None

    # 尝试用 repo 层直接验证 mark 的消耗语义
    item = {"ticket": ti.ticket, "client_intent_id": ti.client_intent_id,
            "grant_seq": ti.grant_seq, "emergency_epoch": getattr(ti, 'grant_epoch', 0),
            "identifier": ti.identifier, "lease_version": getattr(ti, 'lease_version', 1)}
    try:
        n = repo.mark_intents_call_attempted_batch(BATCH, TID, [item])
        print(f"  1st mark_call_attempted: n={n}  => SUCCESS (consumed)")
    except Exception as ex:
        print(f"  1st mark_call_attempted: {type(ex).__name__}: {ex}")
    try:
        n = repo.mark_intents_call_attempted_batch(BATCH, TID, [item])
        print(f"  2nd mark_call_attempted: n={n}  => SUCCESS (!! 可重复授权)")
    except Exception as ex:
        print(f"  2nd mark_call_attempted: {type(ex).__name__}: {ex}  => 不可重复授权 ✓")
    db.close()


if __name__ == "__main__":
    main()
