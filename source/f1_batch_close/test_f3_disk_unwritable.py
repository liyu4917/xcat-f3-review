# -*- coding: utf-8 -*-
"""
F3 方案 C · GPT 第九轮补充 + 第十轮 B 裁决回归：磁盘完全不可写边界（CMD8 / EMERGENCY）。

场景：CMD8 或 EMERGENCY 时冻结标记(WAL_FREEZE_MARKER)与 WAL 都写不进磁盘，
EA 内存 FROZEN 无法持久化。EA 重启后磁盘旧 WAL 仍合法 GRANTED、且无标记
→ EA 侧恢复成可执行态。唯一防线在 worker DB 侧。

GPT 第十轮裁决：选择 B —— CMD8 拒绝时持久化批次级拒绝栅栏（独立于全局 emergency fence），
使“字段自愈后的合法重投”同样无法重新授权。本文件验证：
  - EMERGENCY: emergency fence 持久化，旧批次重授权 FenceRejected，残留 CMD7 不下单。
  - CMD8: batch_close_reject_fence 持久化，错误字段重投与合法字段重投均 FenceRejected。

本文件用真实 SimEA + 真实 SQLite + 完整握手，记录两种命令的实际行为。
运行: python -m pytest test_f3_disk_unwritable.py -v -s
"""
import time
import threading
import uuid

import pytest

from f1_db import Database, Repo, FenceRejected
from f3_link import (
    BatchLinkController, CMD_CALL_AUTHORIZED, ACK_RESULT,
)
from f2_shm_channel import MemoryBackend, BatchChannel
from f3_link_ea_sim import SimEA

TID = "T-DISKRO"
BATCH = "diskro-batch"


def make_target():
    return {"ticket": 2101, "identifier": 3001, "mapping_id": 88,
            "symbol": "ETHUSD", "side": "SELL", "volume": 0.10, "step": 0.01,
            "units": 10, "remaining_units": 10, "snapshot_version": 1}


def build(batch_id=BATCH):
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
    ctrl = BatchLinkController(ch, db, repo, batch_id, TID, uuid.uuid4().hex, [make_target()])
    return dict(ch=ch, db=db, repo=repo, ea=ea, stop=stop, th=th, ctrl=ctrl)


def full_handshake(env):
    ctrl = env["ctrl"]
    ctrl.prepare()
    ctrl.send_execute_and_collect_intents()
    ctrl.commit_and_grant()
    ctrl.submit_intents()
    return ctrl.result.intents[0]


def good_req(ti, batch_id=BATCH):
    return {"batch_id": batch_id, "items": [{
        "position_ticket": ti.ticket, "client_intent_id": ti.client_intent_id,
        "position_identifier": ti.identifier, "grant_seq": ti.grant_seq,
        "fence_epoch_checked": ti.grant_epoch, "lease_version": ti.lease_version}]}


def make_cmd7(ti, batch_id=BATCH):
    return {"command_type": CMD_CALL_AUTHORIZED, "batch_id": batch_id,
            "command_seq": 9999, "lease_version": ti.lease_version,
            "grant_seq": ti.grant_seq, "emergency_epoch": ti.grant_epoch,
            "direction": 1, "tickets": [{
                "position_ticket": ti.ticket, "position_identifier": ti.identifier,
                "f3_grant_seq": ti.grant_seq, "f3_lease_version": ti.lease_version,
                "f3_emergency_epoch": ti.grant_epoch,
                "f3_client_intent_id": ti.client_intent_id}]}


def run(trigger):
    env = build()
    ctrl, db, repo, ea, stop, th = (env[k] for k in ("ctrl", "db", "repo", "ea", "stop", "th"))
    d = {}
    try:
        ti = full_handshake(env)
        d["fence_before"] = dict(repo.read_emergency_fence(TID))
        bad_req = good_req(ti)
        bad_req["items"][0]["grant_seq"] = ti.grant_seq + 999

        # 磁盘完全不可写：marker + WAL 写入都失败
        om, op = ea._set_freeze_marker, ea._wal_persist
        ea._set_freeze_marker = lambda: False
        ea._wal_persist = lambda b, s: False
        try:
            if trigger == "EMERGENCY":
                repo.bump_emergency_fence(TID)          # DB 持久化急停
                ctrl.result.auth_request = good_req(ti)
            else:  # CMD8：字段不符 → identifiable 拒绝
                ctrl.result.auth_request = bad_req
            try:
                ctrl.authorize_on_request()
            except Exception:
                pass
        finally:
            ea._set_freeze_marker, ea._wal_persist = om, op

        d["fence_after"] = dict(repo.read_emergency_fence(TID))
        rf = repo.read_batch_reject_fence(BATCH)
        d["batch_reject_fence"] = dict(rf) if rf else None
        d["reject_fence_persisted"] = bool(ctrl.result.reject_fence_persisted)
        d["rejected"] = bool(ctrl.result.rejected)
        d["worker_frozen"] = bool(ctrl.result.worker_frozen)
        row = db.query_one(
            "SELECT call_attempted,intent_state FROM batch_close_submit_intents WHERE batch_id=?",
            (BATCH,))
        d["db_intent"] = dict(row) if row else None

        # EA 复活（无 marker、旧 WAL 有在途 → UNKNOWN 门禁）
        d["restart_state"] = ea.simulate_restart(BATCH)
        d["ea_frozen"] = ea.frozen

        # 残留 CMD7 不得下单
        before = ea.orders_placed
        ea._handle(make_cmd7(ti))
        time.sleep(0.1)
        d["old_cmd7_accepted"] = ea.orders_placed > before

        # 同 DB、全新 worker 重投：先原错误字段，再字段自愈后的合法字段。
        # GPT 第十轮 B：两者都必须被持久批次栅栏拒绝。
        def reauth(req):
            c = BatchLinkController(ctrl.ch, db, repo, BATCH, TID, uuid.uuid4().hex, [make_target()])
            c.result.intents = [ti]
            c.result.auth_request = req
            try:
                c.authorize_on_request()
                return bool(c.result.two_step_ok), ""
            except Exception as ex:
                return False, f"{type(ex).__name__}: {ex}"

        d["reauth_bad_ok"], d["reauth_bad_err"] = reauth(bad_req)
        d["reauth_ok"], d["reauth_err"] = reauth(good_req(ti))
    finally:
        stop.set(); th.join(timeout=2); db.close()
    return d


# ============ EMERGENCY：DB fence 兜底成立 ============
def test_emergency_disk_unwritable_db_fence_backstop(capsys):
    d = run("EMERGENCY")
    print("\n[EMERGENCY disk-unwritable]", d)
    assert d["fence_after"]["emergency_state"] == "EMERGENCY_ACTIVE"
    assert d["fence_after"]["emergency_epoch"] == d["fence_before"]["emergency_epoch"] + 1
    assert d["old_cmd7_accepted"] is False
    assert d["reauth_bad_ok"] is False and d["reauth_ok"] is False
    assert "FenceRejected" in d["reauth_err"]


# ============ CMD8：GPT 第十轮 B 批次级持久拒绝栅栏 ============
def test_cmd8_disk_unwritable_observation(capsys):
    """第十轮 B 后由“如实观察”升级为硬断言：批次拒绝栅栏必须挡住合法重投。"""
    d = run("CMD8")
    print("\n[CMD8 disk-unwritable]", d)
    # CMD8 不复用全局 emergency fence
    assert d["fence_after"]["emergency_state"] == d["fence_before"]["emergency_state"]
    # 但必须持久化批次级拒绝事实
    assert d["reject_fence_persisted"] is True
    assert d["batch_reject_fence"] is not None
    assert d["batch_reject_fence"]["reject_state"] == "REJECTED"
    assert d["batch_reject_fence"]["batch_id"] == BATCH
    # 拒绝未消耗调用权；残留 CMD7 不下单
    assert d["db_intent"]["call_attempted"] == 0
    assert d["old_cmd7_accepted"] is False
    # 原错误字段重投：字段校验先挡（AckMismatch）；字段自愈后的合法重投：批次栅栏挡（FenceRejected）
    assert d["reauth_bad_ok"] is False and d["reauth_ok"] is False
    assert "AckMismatch" in d["reauth_bad_err"]
    assert "FenceRejected" in d["reauth_err"]
    assert "batch CMD8 reject fence active" in d["reauth_err"]


def test_batch_reject_fence_blocks_verify_grant_entry():
    """批次栅栏在 _verify_grant 最底层生效，覆盖所有 GRANT/授权入口（不只 batch authorize）。"""
    env = build()
    stop, th, db, repo, ctrl = (env[k] for k in ("stop", "th", "db", "repo", "ctrl"))
    try:
        ti = full_handshake(env)
        assert repo.reject_batch_fence(BATCH, TID, "unit-test CMD8") is True
        # 重复拒绝不覆盖首次事实（INSERT OR IGNORE）
        assert repo.reject_batch_fence(BATCH, TID, "later reason") is False
        fence = repo.read_batch_reject_fence(BATCH)
        assert fence["reject_reason"] == "unit-test CMD8"
        with pytest.raises(FenceRejected, match="batch CMD8 reject fence active"):
            repo.verify_grant(TID, ti.ticket, ti.identifier, BATCH,
                              ti.lease_version, ti.grant_seq, ti.grant_epoch)
    finally:
        stop.set()
        th.join(timeout=2)
        db.close()
