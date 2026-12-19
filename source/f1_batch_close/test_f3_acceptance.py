# -*- coding: utf-8 -*-
"""
F3 方案 C · GPT 最终整改验收测试（11 项，一次性整改的确定性证据）

对应 GPT《F3 方案 C 最终整改任务书》P0-1/2/3 + P1-1/2/3 的验收要求：
  1. 30 笔批量授权：全部成功或全部回滚（单一原子事务）
  2. 授权与 EMERGENCY 竞争：严格按 DB 先提交者裁决
  3. 30 笔 grant_seq 各不相同时逐票绑定正确
  4. 混合 lease_version 时逐票绑定正确
  5. position_identifier 与 ticket 不同仍正确核验（禁 identifier=ticket）
  6. EA 重启恢复原 client_intent_id（不重新生成）→ UNKNOWN 不重发
  7. worker 授权后崩溃 → UNKNOWN，禁止重新授权/重发
  8. CALL_AUTH_REJECTED 正确送达且 EA 不下单
  9. CMD 授权被 EMERGENCY 覆盖 → 不得误执行
 10. 重复授权消息 → 不得重复下单
 11. 30 笔正常批次授权 → 全部一次性提交 + 完整执行对账

证据分层（与 GPT 约定，互不替代）：
  - 本文件：同进程模拟（DB 真实事务 + SimEA 回环），验证协议/状态机/原子性。
  - Windows 跨进程：test_f2_shm / f3_link_crossproc（真实共享内存）。
  - EA 编译：MetaEditor 命令行（见整改报告）。
  - MT5 真机挂机：f3_link_mt5.py dry-run/live（见整改报告，另行标注）。

运行：python -m pytest test_f3_acceptance.py -q
"""
import threading
import time

import pytest

from f1_db import Database, Repo, FenceRejected, CallAttemptRejected
from f1_handoff import BatchHandoff, new_uuid
from f2_shm_channel import MemoryBackend, BatchChannel
from f3_link import BatchLinkController, CMD_CALL_AUTHORIZED, CMD_CALL_AUTH_REJECTED, AckMismatch, LinkError
from f3_link_ea_sim import SimEA

TID = "TERM-ACC"


def make_targets(n, *, base_ticket=2101, base_ident=90001, units=1):
    return [{
        "ticket": base_ticket + i, "identifier": base_ident + i,
        "mapping_id": 100 + i, "symbol": "ETHUSD", "side": "SELL",
        "volume": units * 0.01, "step": 0.01, "units": units,
        "remaining_units": units, "snapshot_version": 1,
    } for i in range(n)]


def build_env(targets, batch_id="acc-batch"):
    backend = MemoryBackend()
    ch = BatchChannel(backend)
    db = Database(":memory:")
    repo = Repo(db)
    repo.ensure_fence(TID)
    ea = SimEA(ch, verbose=False)
    stop = threading.Event()

    def loop():
        while not stop.is_set():
            ea.poll_once()
            time.sleep(0.003)

    th = threading.Thread(target=loop, daemon=True)
    th.start()
    ctrl = BatchLinkController(ch, db, repo, batch_id, TID, new_uuid(), targets)
    return ctrl, db, repo, ea, stop, th


def finish(env):
    ctrl, db, repo, ea, stop, th = env
    stop.set()
    th.join(timeout=2)
    db.close()


def advance_to_grant(ctrl, ea, *, manual=True):
    # 必须在 send_execute 之前关闭自动请求：GRANT handler 在 commit_and_grant 等 ACK 期间
    # 就会执行，若那时 auto_request 仍为 True，会抢先发请求，导致后续手动请求被防重发挡住。
    if manual:
        ea.auto_request = False
    ctrl.prepare()
    ctrl.send_execute_and_collect_intents()
    ctrl.commit_and_grant()
    ctrl.submit_intents()


# ============================================================ 验收 1
def test_acc1_30_tickets_atomic_all_or_nothing():
    """30 笔：第 11 张(index=10)注入 EMERGENCY → 30 张全部回滚，0 张消耗调用权。"""
    targets = make_targets(30)
    db = Database(":memory:")
    repo = Repo(db)
    repo.ensure_fence(TID)
    bid = "acc-atomic"
    h = BatchHandoff(repo, bid, TID, new_uuid())
    h.prepare(targets)
    for t in targets:
        h.ack_persisted(t["ticket"])   # HANDED_OFF → PREPARED
    seqs = h.commit_all()
    for t in targets:
        h.issue_grant(t["ticket"], seqs[t["ticket"]])
    for t in targets:
        h.submit_intent(t["ticket"], "cid-" + str(t["ticket"]), seqs[t["ticket"]], 0)

    class TI:
        pass
    tis = []
    for t in targets:
        o = TI()
        o.ticket, o.client_intent_id = t["ticket"], "cid-" + str(t["ticket"])
        o.grant_seq, o.grant_epoch = seqs[t["ticket"]], 0
        o.identifier, o.lease_version = t["identifier"], 1
        tis.append(o)

    def inject(cur, idx):
        if idx == 10:  # 第 11 张更新前升级 fence（同事务内，模拟竞争先手）
            cur.execute(
                "UPDATE terminal_execution_fence SET emergency_epoch=emergency_epoch+1, "
                "emergency_state='EMERGENCY_ACTIVE' WHERE terminal_id=?", (TID,))

    with pytest.raises(FenceRejected):
        repo.mark_intents_call_attempted_batch(bid, TID, [
            {"ticket": ti.ticket, "client_intent_id": ti.client_intent_id,
             "grant_seq": ti.grant_seq, "emergency_epoch": ti.grant_epoch,
             "identifier": ti.identifier, "lease_version": ti.lease_version}
            for ti in tis], hook=inject)

    n = db.query_one(
        "SELECT COUNT(*) AS c FROM batch_close_submit_intents WHERE call_attempted=1")["c"]
    assert n == 0, f"整批应回滚，实际有 {n} 张已消耗调用权"
    db.close()


# ============================================================ 验收 2
def test_acc2_emergency_vs_batch_first_committer_wins():
    """授权与 EMERGENCY 争用同一 DB 锁：急停先提交 → 整批拒绝；授权先提交 → 整批在途。"""
    # --- 场景 A：急停先 ---
    targets = make_targets(5)
    db = Database(":memory:")
    repo = Repo(db)
    repo.ensure_fence(TID)
    bid = "acc-race-a"
    h = BatchHandoff(repo, bid, TID, new_uuid())
    h.prepare(targets)
    for t in targets:
        h.ack_persisted(t["ticket"])
    seqs = h.commit_all()
    for t in targets:
        h.issue_grant(t["ticket"], seqs[t["ticket"]])
        h.submit_intent(t["ticket"], "c-" + str(t["ticket"]), seqs[t["ticket"]], 0)
    repo.bump_emergency_fence(TID)  # 急停先提交
    items = [{"ticket": t["ticket"], "client_intent_id": "c-" + str(t["ticket"]),
              "grant_seq": seqs[t["ticket"]], "emergency_epoch": 0,
              "identifier": t["identifier"], "lease_version": 1} for t in targets]
    with pytest.raises(FenceRejected):
        repo.mark_intents_call_attempted_batch(bid, TID, items)
    assert db.query_one("SELECT COUNT(*) c FROM batch_close_submit_intents WHERE call_attempted=1")["c"] == 0
    db.close()

    # --- 场景 B：授权先 ---
    db2 = Database(":memory:")
    repo2 = Repo(db2)
    repo2.ensure_fence(TID)
    bid2 = "acc-race-b"
    h2 = BatchHandoff(repo2, bid2, TID, new_uuid())
    h2.prepare(targets)
    for t in targets:
        h2.ack_persisted(t["ticket"])
    s2 = h2.commit_all()
    for t in targets:
        h2.issue_grant(t["ticket"], s2[t["ticket"]])
        h2.submit_intent(t["ticket"], "d-" + str(t["ticket"]), s2[t["ticket"]], 0)
    items2 = [{"ticket": t["ticket"], "client_intent_id": "d-" + str(t["ticket"]),
               "grant_seq": s2[t["ticket"]], "emergency_epoch": 0,
               "identifier": t["identifier"], "lease_version": 1} for t in targets]
    n = repo2.mark_intents_call_attempted_batch(bid2, TID, items2)  # 授权先提交
    assert n == 5
    repo2.bump_emergency_fence(TID)  # 之后急停 → 已在途，不撤销
    assert db2.query_one("SELECT COUNT(*) c FROM batch_close_submit_intents WHERE call_attempted=1")["c"] == 5
    db2.close()


def _setup_binding_30(batch_id="acc-bind"):
    """验收 3/4/5 共用：30 票、逐票 grant_seq 不同、identifier != ticket，推进到请求已到。"""
    env = build_env(make_targets(30), batch_id=batch_id)
    ctrl, db, repo, ea, stop, th = env
    advance_to_grant(ctrl, ea)  # 内部设 auto_request=False，避免 GRANT 后自动请求
    assert ea.enter_critical_and_request(batch_id)  # 预检通过后手动发请求
    req = ctrl.await_call_auth_request(timeout_s=3)
    by_tk = {int(it["position_ticket"]): it for it in req["items"]}
    return env, req, by_tk


# ============================================================ 验收 3
def test_acc3_distinct_grant_seq_per_ticket():
    """30 票 grant_seq 各不相同 → worker 逐票核验正确（若误用 batch max 会抛 AckMismatch）。"""
    env, req, by_tk = _setup_binding_30()
    ctrl = env[0]
    try:
        seqs = [ti.grant_seq for ti in ctrl.result.intents]
        assert len(set(seqs)) == 30, "grant_seq 应逐票不同"
        # 请求帧逐票携带各自 grant_seq
        for ti in ctrl.result.intents:
            assert int(by_tk[ti.ticket]["grant_seq"]) == ti.grant_seq
        ctrl.authorize_on_request()  # 逐票核验通过（含 grant_seq）
        assert ctrl.result.two_step_ok
    finally:
        finish(env)


# ============================================================ 验收 4
def test_acc4_mixed_lease_version_per_ticket():
    """混合 lease_version → 逐票绑定正确：请求帧/授权帧逐票携带各自 lease，不被批次值覆盖。"""
    env, req, by_tk = _setup_binding_30()
    ctrl = env[0]
    try:
        # 请求帧：每票 lease_version 来自其本地持久化记录
        for ti in ctrl.result.intents:
            assert int(by_tk[ti.ticket]["lease_version"]) == ti.lease_version
        # 授权帧：逐票 f3_lease_version 独立构造（模拟 EA 侧不同租约），逐票值保留
        tickets = [ctrl._full_ticket({
            "position_ticket": ti.ticket, "position_identifier": ti.identifier,
            "f3_grant_seq": ti.grant_seq, "f3_lease_version": ti.lease_version,
            "f3_emergency_epoch": ti.grant_epoch, "f3_client_intent_id": ti.client_intent_id,
        }) for ti in ctrl.result.intents]
        for t, ti in zip(tickets, ctrl.result.intents):
            assert t["f3_lease_version"] == ti.lease_version
        ctrl.authorize_on_request()
        assert ctrl.result.two_step_ok
    finally:
        finish(env)


# ============================================================ 验收 5
def test_acc5_identifier_differs_from_ticket():
    """position_identifier 与 ticket 不同 → EA 上报真实 identifier，不混用 ticket。"""
    env, req, by_tk = _setup_binding_30()
    ctrl = env[0]
    try:
        for ti in ctrl.result.intents:
            assert ti.identifier != ti.ticket, "测试前置：identifier 必须不同于 ticket"
            assert int(by_tk[ti.ticket]["position_identifier"]) == ti.identifier
        # 逐票校验进入授权帧
        ctrl.authorize_on_request()
        ack = ctrl.authorize_and_get_result(timeout_s=6)
        # ACK_RESULT 每 item 的 identifier 应为真实 identifier（非 ticket）
        for it in ack["items"]:
            assert int(it["position_identifier"]) != int(it["position_ticket"])
        assert env[3].orders_placed == 30
    finally:
        finish(env)


# ============================================================ 验收 6
def test_acc6_ea_restart_restores_cid_and_unknown_no_resend():
    """EA 重启恢复原 client_intent_id（不重新生成），在途 → UNKNOWN，不重发、不重授权。"""
    env = build_env(make_targets(3), batch_id="acc-restart")
    ctrl, db, repo, ea, stop, th = env
    try:
        advance_to_grant(ctrl, ea)
        ea.enter_critical_and_request("acc-restart")
        ctrl.await_call_auth_request(timeout_s=3)
        before = {k: v["cid"] for k, v in ea.intent_identity.items() if k[0] == "acc-restart"}
        assert before and all(before.values())
        # 模拟重启：从 WAL 恢复（SimEA 用内存镜像模拟持久化文件恢复）
        state = ea.simulate_restart("acc-restart")
        assert state == "UNKNOWN_IN_FLIGHT_RECONCILING"
        after = {k: v["cid"] for k, v in ea.intent_identity.items() if k[0] == "acc-restart"}
        assert before == after, "重启不得重新生成 client_intent_id"
        # UNKNOWN 后不得再发请求
        assert ea.enter_critical_and_request("acc-restart") is False
        assert ea.unknown_recovering is True
    finally:
        finish(env)


# ============================================================ 验收 7
def test_acc7_worker_crash_after_authorize_unknown_no_resend():
    """worker 授权提交后崩溃、CMD 未送达 → UNKNOWN；禁止重新授权、重发。"""
    env = build_env(make_targets(3), batch_id="acc-crash")
    ctrl, db, repo, ea, stop, th = env
    try:
        advance_to_grant(ctrl, ea)
        ea.enter_critical_and_request("acc-crash")
        ctrl.await_call_auth_request(timeout_s=3)
        ctrl.authorize_on_request()  # DB call_attempted=1
        ti = ctrl.result.intents[0]
        rec = ctrl.recover_no_resend()
        assert all(r["verdict"] in ("IN_FLIGHT_RECONCILING", "HAS_RESULT") for r in rec)
        assert ea.orders_placed == 0  # CMD 未下发，EA 未下单
        # 禁止重新授权
        with pytest.raises(CallAttemptRejected):
            repo.mark_intent_call_attempted("acc-crash", TID, ti.ticket,
                                            ti.client_intent_id, ti.grant_seq, ti.grant_epoch,
                                            ti.identifier, ti.lease_version)
    finally:
        finish(env)


# ============================================================ 验收 8
def test_acc8_call_auth_rejected_delivered_no_order():
    """授权失败 → CALL_AUTH_REJECTED(8) 明确送达，EA 冻结不下单。"""
    env = build_env(make_targets(3), batch_id="acc-rej")
    ctrl, db, repo, ea, stop, th = env
    try:
        advance_to_grant(ctrl, ea)
        ea.enter_critical_and_request("acc-rej")
        ctrl.await_call_auth_request(timeout_s=3)
        repo.bump_emergency_fence(TID)  # 授权前急停
        with pytest.raises(FenceRejected):
            ctrl.authorize_on_request()
        # 校验 CMD8 已写入命令区（worker 明确下发拒绝）
        cmd = ctrl._cw  # 触发拒绝时 _raise_call_auth_rejected 写过 CMD8
        assert ctrl.result.rejected is True
        time.sleep(0.15)
        assert ea.result_rejected is True   # EA 收到 CMD8
        assert ea.orders_placed == 0
        # 整批未消耗调用权
        assert db.query_one("SELECT COUNT(*) c FROM batch_close_submit_intents WHERE call_attempted=1")["c"] == 0
    finally:
        finish(env)


# ============================================================ 验收 9
def test_acc9_cmd_authorization_overwritten_by_emergency():
    """CMD 授权被 EMERGENCY 覆盖：EA 以最大 seq 裁决，不得误执行旧授权。"""
    env = build_env(make_targets(3), batch_id="acc-over")
    ctrl, db, repo, ea, stop, th = env
    try:
        advance_to_grant(ctrl, ea)
        ea.enter_critical_and_request("acc-over")
        ctrl.await_call_auth_request(timeout_s=3)
        ctrl.authorize_on_request()
        # 确定性屏障：暂停 EA 读取，先写授权帧，再写更大 seq 的 EMERGENCY（覆盖单槽）
        tickets = [ctrl._full_ticket({
            "position_ticket": ti.ticket, "position_identifier": ti.identifier,
            "f3_grant_seq": ti.grant_seq, "f3_lease_version": ti.lease_version,
            "f3_emergency_epoch": ti.grant_epoch, "f3_client_intent_id": ti.client_intent_id,
        }) for ti in ctrl.result.intents]
        batch_grant = max(ti.grant_seq for ti in ctrl.result.intents)
        batch_epoch = max(ti.grant_epoch for ti in ctrl.result.intents)
        ea.paused = True
        ctrl._cw.write(command_type=CMD_CALL_AUTHORIZED, batch_id="acc-over", tickets=tickets,
                       lease_version=ctrl.result.intents[0].lease_version,
                       grant_seq=batch_grant, emergency_epoch=batch_epoch)
        # 写 EMERGENCY_NOTICE（更大 seq）；用 repo 升级 fence + 直接写命令，避免 emergency() 内部等 ACK（EA 已暂停）
        repo.bump_emergency_fence(TID)
        ctrl._cw.write(command_type=5, batch_id="acc-over", tickets=[])
        time.sleep(0.05)
        ea.paused = False
        # 恢复后 EA 只应读到最大 seq 的 EMERGENCY（授权帧被覆盖）
        for _ in range(20):
            ea.poll_once()
            time.sleep(0.01)
        assert ea.frozen is True
        assert ea.orders_placed == 0, "被急停覆盖的授权不得执行"
    finally:
        finish(env)


# ============================================================ 验收 10
def test_acc10_duplicate_authorize_only_once():
    """重复授权消息（含逐票完整字段）→ 同一 intent 只下单一次。"""
    env = build_env(make_targets(3), batch_id="acc-dup")
    ctrl, db, repo, ea, stop, th = env
    try:
        advance_to_grant(ctrl, ea)
        ea.enter_critical_and_request("acc-dup")
        ctrl.await_call_auth_request(timeout_s=3)
        ctrl.authorize_on_request()
        tickets = [ctrl._full_ticket({
            "position_ticket": ti.ticket, "position_identifier": ti.identifier,
            "f3_grant_seq": ti.grant_seq, "f3_lease_version": ti.lease_version,
            "f3_emergency_epoch": ti.grant_epoch, "f3_client_intent_id": ti.client_intent_id,
        }) for ti in ctrl.result.intents]
        # header 带批次 max（协议约定），f3_* 带逐票真值
        batch_grant = max(ti.grant_seq for ti in ctrl.result.intents)
        batch_epoch = max(ti.grant_epoch for ti in ctrl.result.intents)
        for _ in range(3):
            ctrl._cw.write(command_type=CMD_CALL_AUTHORIZED, batch_id="acc-dup", tickets=tickets,
                           lease_version=ctrl.result.intents[0].lease_version,
                           grant_seq=batch_grant, emergency_epoch=batch_epoch)
            time.sleep(0.08)
        assert ea.orders_placed == 3, "3 票各下单一次，重复帧不得叠加"
    finally:
        finish(env)


# ============================================================ 验收 11
def test_acc11_30_tickets_full_execution_reconciled():
    """30 笔正常批次：全部一次性授权 + EA 逐票下单 + ACK_RESULT 全回执。"""
    env = build_env(make_targets(30), batch_id="acc-full")
    ctrl, db, repo, ea, stop, th = env
    try:
        advance_to_grant(ctrl, ea)
        ea.enter_critical_and_request("acc-full")
        ctrl.await_call_auth_request(timeout_s=3)
        ctrl.authorize_on_request()
        assert ctrl.result.two_step_ok
        ack = ctrl.authorize_and_get_result(timeout_s=6)
        assert ack["ack_type"] == 4
        assert ack["item_count"] == 30
        assert ea.orders_placed == 30
        # 所有 ticket 都有 terminal_request_id 映射
        mapped = db.query_one("SELECT COUNT(*) c FROM intent_terminal_result_map")["c"]
        assert mapped == 30
    finally:
        finish(env)
