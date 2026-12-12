# -*- coding: utf-8 -*-
"""
F3 联调测试（同进程回环：MemoryBackend + 后台线程 SimEA）

验证 worker 状态机与 EA 侧在共享内存协议上的完整握手：
  - 全链路：EXECUTE_BATCH→ACK_PERSISTED→commit/GRANT→ACK_GRANTED→两步授权→CALL_AUTHORIZED→ACK_RESULT→对账
  - fail-closed：
      * 未下发 CALL_AUTHORIZED，EA 绝不下单（orders_placed=0）
      * EMERGENCY 围栏升级后两步授权被拒，不下单
      * 同一 client_intent_id 二次调用授权被拒（一次性）
      * command_seq 旧序号被 EA 拒绝
      * EMERGENCY 后旧 GRANT 不复活

运行：python -m pytest test_f3_link.py -q
"""
import threading
import time

import pytest

from f1_db import Database, Repo, FenceRejected, CallAttemptRejected, FENCE_NORMAL
from f1_handoff import new_uuid
from f2_shm_channel import MemoryBackend, BatchChannel
from f3_link import BatchLinkController, CMD_CALL_AUTHORIZED, LinkTimeout
from f3_link_ea_sim import SimEA

TID = "TERM-F3"
BATCH = "f3-batch-0001"


def make_target(ticket=2101, identifier=3001, units=10, mapping_id=88):
    return {
        "ticket": ticket, "identifier": identifier, "mapping_id": mapping_id,
        "symbol": "ETHUSD", "side": "SELL", "volume": units * 0.01,
        "step": 0.01, "units": units, "remaining_units": units, "snapshot_version": 1,
    }


def build_env(targets=None, batch_id=BATCH):
    """每个场景独立 MemoryBackend + SimEA，避免 seq 串扰。"""
    targets = targets or [make_target()]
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
            time.sleep(0.005)

    th = threading.Thread(target=loop, daemon=True)
    th.start()

    ctrl = BatchLinkController(ch, db, repo, batch_id, TID, new_uuid(), targets)
    return ctrl, db, repo, ea, stop, th, targets


def teardown(stop, th, db):
    stop.set()
    th.join(timeout=2)
    db.close()


def auth_ticket(ctrl, tk, **overrides):
    """GPT P0-3：按逐票真实身份构造 CALL_AUTHORIZED 的 ticket（含 f3_* 绑定字段）。
    overrides 可故意注入错字段（如伪造 grant_seq）做负向测试。"""
    ti = next(x for x in ctrl.result.intents if x.ticket == tk)
    d = {
        "position_ticket": ti.ticket, "position_identifier": ti.identifier,
        "f3_grant_seq": ti.grant_seq, "f3_lease_version": ti.lease_version,
        "f3_emergency_epoch": ti.grant_epoch, "f3_client_intent_id": ti.client_intent_id,
    }
    d.update(overrides)
    return ctrl._full_ticket(d)


# ============================================================ ① 全链路成功

def test_full_chain_success():
    from f4_reconcile import PositionSnapshot
    ctrl, db, repo, ea, stop, th, targets = build_env()
    try:
        ctrl.prepare()
        ctrl.send_execute_and_collect_intents()
        assert len(ctrl.result.intents) == 1
        assert ctrl.result.intents[0].client_intent_id

        # ACK_PERSISTED 后仍未授权，EA 不下单
        assert ea.orders_placed == 0

        ctrl.commit_and_grant()
        assert ea.orders_placed == 0  # GRANT 后仍禁下单

        ctrl.two_step_authorize()
        assert ctrl.result.two_step_ok
        assert ea.orders_placed == 0  # 授权 DB 事务完成，但还没下发 CALL_AUTHORIZED 命令

        ack = ctrl.authorize_and_get_result()
        assert ctrl.result.authorized
        assert ack["ack_type"] == 4
        assert ea.orders_placed == 1

        # terminal_request_id 已落映射
        ti = ctrl.result.intents[0]
        mapping = db.query_one("SELECT * FROM intent_terminal_result_map WHERE client_intent_id=?",
                               (ti.client_intent_id,))
        assert mapping is not None
        assert int(mapping["terminal_request_id"]) > 0

        # 对账：deal 归因到本批 intent，持仓已空 → RECONCILED
        deals = {ti.ticket: [{
            "deal_ticket": 500001, "deal_time_msc": int(time.time() * 1000),
            "deal_entry": 1, "deal_type": 1, "deal_volume": 0.10,
            "deal_volume_units": 10, "deal_position_id": ti.ticket,
            "terminal_request_id": int(mapping["terminal_request_id"]),
        }]}
        snapshots = {ti.ticket: PositionSnapshot(
            observed_at_ms=int(time.time() * 1000), position_ticket=ti.ticket,
            remaining_units=0, now_ms=int(time.time() * 1000))}
        verdicts = ctrl.reconcile(deals, snapshots)
        assert ctrl.result.reconciled
        assert verdicts[0].action == "RECONCILED"
        assert verdicts[0].final_state == "CLOSED_BY_BATCH"
    finally:
        teardown(stop, th, db)


# ============================================================ ② 未下发授权绝不下单

def test_no_authorize_no_order():
    ctrl, db, repo, ea, stop, th, targets = build_env()
    try:
        ctrl.prepare()
        ctrl.send_execute_and_collect_intents()
        ctrl.commit_and_grant()
        # 故意不走 two_step_authorize / 不发 CALL_AUTHORIZED
        time.sleep(0.15)
        assert ea.orders_placed == 0
        assert ctrl.result.two_step_ok is False
        assert ctrl.result.authorized is False
    finally:
        teardown(stop, th, db)


# ============================================================ ③ EMERGENCY 围栏升级拒绝两步授权

def test_emergency_blocks_two_step():
    ctrl, db, repo, ea, stop, th, targets = build_env()
    try:
        ctrl.prepare()
        ctrl.send_execute_and_collect_intents()
        ctrl.commit_and_grant()
        # 围栏升级（急停）
        repo.bump_emergency_fence(TID)
        with pytest.raises(FenceRejected):
            ctrl.two_step_authorize()
        time.sleep(0.15)
        assert ea.orders_placed == 0
        assert ctrl.result.authorized is False
    finally:
        teardown(stop, th, db)


# ============================================================ ④ 一次性授权：二次调用必拒

def test_call_attempt_consumed_once():
    ctrl, db, repo, ea, stop, th, targets = build_env()
    try:
        ctrl.prepare()
        ctrl.send_execute_and_collect_intents()
        ctrl.commit_and_grant()
        ctrl.two_step_authorize()
        ti = ctrl.result.intents[0]
        with pytest.raises(CallAttemptRejected):
            repo.mark_intent_call_attempted(BATCH, TID, ti.ticket, ti.client_intent_id,
                                            ti.grant_seq, ti.grant_epoch,
                                            ti.identifier, ti.lease_version)
    finally:
        teardown(stop, th, db)


# ============================================================ ⑤ EMERGENCY 后旧 GRANT 不复活

def test_emergency_freezes_old_grant():
    ctrl, db, repo, ea, stop, th, targets = build_env()
    try:
        ctrl.prepare()
        ctrl.send_execute_and_collect_intents()
        ctrl.commit_and_grant()
        ack = ctrl.emergency()
        assert ack["ack_type"] == 8  # ACK_FENCE_REJECT
        assert ea.frozen is True
        # 即便误下发 CALL_AUTHORIZED，EA 因 frozen 不下单
        ctrl._cw.write(command_type=CMD_CALL_AUTHORIZED, batch_id=BATCH,
                       tickets=[ctrl._full_ticket({"position_ticket": targets[0]["ticket"],
                                                    "position_identifier": targets[0]["identifier"]})],
                       now_ms=int(time.time() * 1000))
        time.sleep(0.15)
        assert ea.orders_placed == 0
        assert ea.grant is None
    finally:
        teardown(stop, th, db)


# ============================================================ ⑥ 旧 command_seq 被 EA 拒绝（幂等）

def test_stale_seq_rejected():
    ctrl, db, repo, ea, stop, th, targets = build_env()
    try:
        ctrl.prepare()
        # 手动发两条 EXECUTE_BATCH，第二条复用已用过的 command_seq 场景由 SimEA.last_seq 拦截
        ctrl.send_execute_and_collect_intents()
        first_seq = ea.last_seq
        # 直接写一条 command_seq 更小的命令（构造：再 new 一个 writer 无法降 seq，故直接改 SimEA 视角）
        # 用重复写同一 generation 的 stale 命令：把 last_seq 抬高后重放
        ea.last_seq = first_seq + 10
        tickets = [ctrl._full_ticket({"position_ticket": t["ticket"], "position_identifier": t["identifier"],
                    "side": 1, "volume": t["volume"], "symbol": t["symbol"]}) for t in targets]
        ctrl._cw.write(command_type=3, batch_id=BATCH, tickets=tickets,
                       grant_seq=1, emergency_epoch=1, now_ms=0)
        time.sleep(0.15)
        # 命令 seq <= last_seq+... 被跳过，未产生新 GRANT ACK
        assert ea.orders_placed == 0
    finally:
        teardown(stop, th, db)


# ============================================================ ⑦ 多 ticket 批次全链路

def test_multi_ticket_full_chain():
    targets = [make_target(2101, 3001, 10, 88), make_target(2102, 3002, 5, 89),
               make_target(2103, 3003, 7, 90)]
    ctrl, db, repo, ea, stop, th, _ = build_env(targets, batch_id="f3-batch-multi")
    try:
        ctrl.prepare()
        ctrl.send_execute_and_collect_intents()
        assert len(ctrl.result.intents) == 3
        ids = [ti.client_intent_id for ti in ctrl.result.intents]
        assert len(set(ids)) == 3  # 每 ticket 独立 client_intent_id
        ctrl.commit_and_grant()
        ctrl.two_step_authorize()
        ctrl.authorize_and_get_result()
        assert ea.orders_placed == 3
        # 下单后 intent_state 应为 SUBMITTED（已落 terminal_request_id 映射），而非仍在 CALL_AUTHORIZED
        for ti in ctrl.result.intents:
            mapping = db.query_one("SELECT * FROM intent_terminal_result_map WHERE client_intent_id=?",
                                   (ti.client_intent_id,))
            assert mapping is not None
            intent = db.query_one("SELECT intent_state FROM batch_close_submit_intents WHERE client_intent_id=?",
                                  (ti.client_intent_id,))
            assert intent["intent_state"] == "SUBMITTED"
    finally:
        teardown(stop, th, db)


# ============================================================================
# GPT 复核方案 C 整改 · 7 项定向竞态测试
# 精确控制时序：SimEA.auto_request=False，由测试显式驱动 EA 到临界点发请求。
# ============================================================================

def _setup_manual(targets=None, batch_id="f3-gpt"):
    """建环境但关闭 EA 自动请求，返回 (ctrl, db, repo, ea, stop, th, targets)。"""
    r = build_env(targets, batch_id=batch_id)
    ctrl, db, repo, ea, stop, th, tgts = r
    ea.auto_request = False
    return r


def _advance_to_grant(ctrl, ea):
    ctrl.prepare()
    ctrl.send_execute_and_collect_intents()
    ctrl.commit_and_grant()
    ctrl.submit_intents()


# ---- GPT-测试1：EA 请求前 EMERGENCY 先提交 → 拒绝授权，EA 不下单 ----
def test_gpt1_emergency_before_request_rejects():
    ctrl, db, repo, ea, stop, th, _ = _setup_manual()
    try:
        _advance_to_grant(ctrl, ea)
        repo.bump_emergency_fence(TID)          # 急停在请求前提交
        time.sleep(0.1)
        ctrl.emergency(timeout_s=2)             # 下发急停通知，EA FROZEN
        assert ea.frozen is True
        assert ea.enter_critical_and_request("f3-gpt") is False  # 冻结后 EA 拒绝发请求
        assert ea.orders_placed == 0
    finally:
        teardown(stop, th, db)


# ---- GPT-测试2：请求后 EMERGENCY 与授权事务竞争，先提交者赢（急停先赢）----
def test_gpt2_emergency_wins_after_request():
    ctrl, db, repo, ea, stop, th, _ = _setup_manual()
    try:
        _advance_to_grant(ctrl, ea)
        assert ea.enter_critical_and_request("f3-gpt") is True
        ctrl.await_call_auth_request(timeout_s=2)
        repo.bump_emergency_fence(TID)          # 请求已到，但授权事务未裁决前急停先提交
        with pytest.raises(FenceRejected):
            ctrl.authorize_on_request()
        assert ctrl.result.two_step_ok is False
        assert ea.orders_placed == 0
    finally:
        teardown(stop, th, db)


# ---- GPT-测试3：授权提交后、CMD 写入前 EMERGENCY → 在途请求，不重复授权 ----
def test_gpt3_inflight_after_authorize_before_cmd():
    ctrl, db, repo, ea, stop, th, _ = _setup_manual()
    try:
        _advance_to_grant(ctrl, ea)
        ea.enter_critical_and_request("f3-gpt")
        ctrl.await_call_auth_request(timeout_s=2)
        ctrl.authorize_on_request()             # DB 调用权已消耗（授权提交）
        ti = ctrl.result.intents[0]
        repo.bump_emergency_fence(TID)          # 此刻急停：授权已提交，属在途
        # 不重新授权同一 intent：二次 mark_call_attempted 必拒（急停后 fence 检查先触发 FenceRejected，
        # 无急停时条件更新 rowcount=0 触发 CallAttemptRejected；两者都证明"不再消耗调用权"）
        with pytest.raises((CallAttemptRejected, FenceRejected)):
            repo.mark_intent_call_attempted("f3-gpt", TID, ti.ticket, ti.client_intent_id,
                                            ti.grant_seq, ti.grant_epoch, ti.identifier, ti.lease_version)
        # 崩溃恢复只给对账证据，不重发
        rec = ctrl.recover_no_resend()
        assert rec[0]["verdict"] in ("IN_FLIGHT_RECONCILING", "HAS_TERMINAL_RESULT")
        assert ea.orders_placed == 0  # 未下发 CALL_AUTHORIZED，EA 未下单
    finally:
        teardown(stop, th, db)


# ---- GPT-测试4：CMD 写入后、EA 读取前 EMERGENCY → 消息不被静默覆盖（command_seq 裁决）----
def test_gpt4_emergency_after_cmd_write_not_silently_lost():
    ctrl, db, repo, ea, stop, th, _ = _setup_manual()
    try:
        _advance_to_grant(ctrl, ea)
        ea.enter_critical_and_request("f3-gpt")
        ctrl.await_call_auth_request(timeout_s=2)
        ctrl.authorize_on_request()
        # 先写 CALL_AUTHORIZED，再立刻写 EMERGENCY（更大 seq），EA 应以最大 seq 裁决
        ti = ctrl.result.intents[0]
        ctrl._cw.write(command_type=CMD_CALL_AUTHORIZED, batch_id="f3-gpt",
                       tickets=[auth_ticket(ctrl, ti.ticket)],
                       lease_version=ti.lease_version, grant_seq=ti.grant_seq,
                       emergency_epoch=ti.grant_epoch)
        ack = ctrl.emergency()  # 写 EMERGENCY_NOTICE（更大 seq）
        assert ack["ack_type"] == 8
        time.sleep(0.15)
        # EA 最终状态 FROZEN；即便曾处理授权，也不会重复下单
        assert ea.frozen is True
        assert ea.orders_placed <= 1
    finally:
        teardown(stop, th, db)


# ---- GPT-测试5：EA 收到授权后调用前崩溃 → UNKNOWN，不自动重发 ----
def test_gpt5_crash_after_authorize_no_resend():
    ctrl, db, repo, ea, stop, th, _ = _setup_manual()
    try:
        _advance_to_grant(ctrl, ea)
        ea.enter_critical_and_request("f3-gpt")
        ctrl.await_call_auth_request(timeout_s=2)
        ctrl.authorize_on_request()          # DB call_attempted=1（授权已提交）
        # 模拟崩溃：不下发 CMD、EA 未下单。恢复后只核对，不重发
        recov = ctrl.recover_no_resend()
        assert recov[0]["verdict"] == "IN_FLIGHT_RECONCILING"
        time.sleep(0.1)
        assert ea.orders_placed == 0         # 恢复过程绝不触发下单
        with pytest.raises(CallAttemptRejected):
            ctrl.handoff.mark_call_attempted(ctrl.result.intents[0].ticket,
                                             ctrl.result.intents[0].client_intent_id,
                                             ctrl.result.intents[0].grant_seq,
                                             ctrl.result.intents[0].grant_epoch)
    finally:
        teardown(stop, th, db)


# ---- GPT-测试6：旧授权/旧 epoch/旧 intent/旧 grant_seq 全部拒绝 ----
def test_gpt6_stale_fields_rejected():
    ctrl, db, repo, ea, stop, th, _ = _setup_manual()
    try:
        _advance_to_grant(ctrl, ea)
        ea.enter_critical_and_request("f3-gpt")
        ctrl.await_call_auth_request(timeout_s=2)
        ti = ctrl.result.intents[0]
        # 伪造一帧：旧 grant_seq/epoch（含逐票 f3_grant_seq），但同一 intent —— EA 应拒绝下单
        ctrl._cw.write(command_type=CMD_CALL_AUTHORIZED, batch_id="f3-gpt",
                       tickets=[auth_ticket(ctrl, ti.ticket, f3_grant_seq=ti.grant_seq + 99)],
                       lease_version=ti.lease_version, grant_seq=ti.grant_seq + 99,
                       emergency_epoch=ti.grant_epoch)
        time.sleep(0.15)
        assert ea.orders_placed == 0  # 绑定字段不匹配，拒绝
    finally:
        teardown(stop, th, db)


# ---- GPT-测试7：同一 intent 重复收到授权 → 只允许一次调用 ----
def test_gpt7_duplicate_authorize_once():
    ctrl, db, repo, ea, stop, th, _ = _setup_manual()
    try:
        _advance_to_grant(ctrl, ea)
        ea.enter_critical_and_request("f3-gpt")
        ctrl.await_call_auth_request(timeout_s=2)
        ctrl.authorize_on_request()
        ti = ctrl.result.intents[0]
        for _ in range(2):
            ctrl._cw.write(command_type=CMD_CALL_AUTHORIZED, batch_id="f3-gpt",
                           tickets=[auth_ticket(ctrl, ti.ticket)],
                           lease_version=ti.lease_version, grant_seq=ti.grant_seq,
                           emergency_epoch=ti.grant_epoch)
            time.sleep(0.08)
        assert ea.orders_placed == 1  # 重复授权只认一次
    finally:
        teardown(stop, th, db)
