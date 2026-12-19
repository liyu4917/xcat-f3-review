# -*- coding: utf-8 -*-
"""探测 GPT 第九轮'磁盘完全不可写边界'的 worker DB 兜底：
CMD8/EMERGENCY 后 EA 复活 GRANTED，worker 是否仍会对旧批次发 CMD7。真实 DB，不预设结论。"""
import time
import threading
from f1_db import Database, Repo
from f3_link import BatchLinkController
from f2_shm_channel import MemoryBackend, BatchChannel
from f3_link_ea_sim import SimEA
import uuid

TID = "T-DISKRO"
BATCH = "diskro-batch"


def make_target():
    return {"ticket": 2101, "identifier": 3001, "mapping_id": 88,
            "symbol": "ETHUSD", "side": "SELL", "volume": 0.10, "step": 0.01,
            "units": 10, "remaining_units": 10, "snapshot_version": 1}


def build():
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
    ctrl = BatchLinkController(ch, db, repo, BATCH, TID, uuid.uuid4().hex, [make_target()])
    return ctrl, db, repo, ea, stop, th


def scenario(trigger):
    ctrl, db, repo, ea, stop, th = build()
    try:
        ctrl.prepare()
        ctrl.send_execute_and_collect_intents()
        ctrl.commit_and_grant()
        ti = ctrl.result.intents[0]

        # 构造一个合法 CALL_AUTH_REQUEST 对象（EA 临界点请求）
        def good_req():
            return {"batch_id": BATCH, "items": [{
                "position_ticket": ti.ticket, "client_intent_id": ti.client_intent_id,
                "position_identifier": ti.identifier, "grant_seq": ti.grant_seq,
                "fence_epoch_checked": ti.grant_epoch, "lease_version": ti.lease_version}]}

        fence_before = dict(repo.read_emergency_fence(TID))
        if trigger == "EMERGENCY":
            # worker 持久化急停（这是磁盘不可写时唯一能落到 DB 的冻结事实）
            repo.bump_emergency_fence(TID)
            ctrl.result.auth_request = good_req()  # 复活 EA 仍带旧绑定字段请求
        else:  # CMD8
            # 用错字段触发裁决拒绝（模拟 identifiable 失败）
            bad = good_req(); bad["items"][0]["grant_seq"] = ti.grant_seq + 999
            ctrl.result.auth_request = bad

        first_rejected = False
        try:
            ctrl.authorize_on_request()
        except Exception:
            pass
        first_rejected = bool(ctrl.result.rejected)
        fence_after = dict(repo.read_emergency_fence(TID))

        # 关键：EA 磁盘不可写重启复活 GRANTED → 用【合法旧绑定字段】重新请求授权
        # 模拟全新 worker 实例（旧 worker 冻结状态不跨进程），仍是同一 DB
        ctrl2 = BatchLinkController(ctrl.ch, db, repo, BATCH, TID, uuid.uuid4().hex, [make_target()])
        ctrl2.result.intents = [ti]  # 沿用旧 intents（旧 GRANT 的身份）
        ctrl2.result.auth_request = good_req()
        reauth_ok = False
        reauth_err = ""
        try:
            ctrl2.authorize_on_request()
            reauth_ok = bool(ctrl2.result.two_step_ok)
        except Exception as ex:
            reauth_err = f"{type(ex).__name__}: {ex}"

        print(f"\n[{trigger}]")
        print(f"  fence before/after : {fence_before} -> {fence_after}")
        print(f"  first rejected     : {first_rejected}")
        print(f"  RE-AUTH old batch  : two_step_ok={reauth_ok}  err={reauth_err[:60]}")
        print(f"  => old GRANT re-authorizable? {reauth_ok}")
    finally:
        stop.set(); th.join(timeout=2); db.close()


if __name__ == "__main__":
    print("=" * 72)
    print("worker DB 兜底探测：磁盘不可写、EA 复活 GRANTED 后旧批次能否再授权")
    print("=" * 72)
    scenario("EMERGENCY")
    scenario("CMD8")
