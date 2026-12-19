# -*- coding: utf-8 -*-
"""
F3 联调 · 真实跨进程共享内存往返（WindowsBackend）

补 F2 报告 §4.1 遗留缺口：WindowsBackend 此前只做了 API 签名自检，未做真实跨进程读写。
本脚本：
  - 主进程：BatchLinkController + WindowsBackend 创建三块全局映射，跑完整三阶段 + 两步授权链路
  - 子进程：f3_link_ea_sim.py 用 WindowsBackend 打开同名映射，模拟 EA 读命令/回 ACK
  - 两端 checksum / generation / result_seq / 旧序号拒绝 均为真实跨进程生效

边界：不碰快车道 v1 映射；不真实下单（SimEA 只计数）；不合并 main、不部署。
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time

from f1_db import Database, Repo
from f1_handoff import new_uuid
from f2_shm_channel import WindowsBackend, BatchChannel, ShmError
from f3_link import BatchLinkController, LinkError, LinkTimeout

TID = "TERM-F3-XPROC"
BATCH = "f3-xproc-0001"


def make_target(ticket=2201, identifier=4001, units=10, mapping_id=91):
    return {
        "ticket": ticket, "identifier": identifier, "mapping_id": mapping_id,
        "symbol": "ETHUSD", "side": "SELL", "volume": units * 0.01,
        "step": 0.01, "units": units, "remaining_units": units, "snapshot_version": 1,
    }


def run(verbose=True):
    targets = [make_target(2201, 4001, 10, 91), make_target(2202, 4002, 5, 92)]
    backend = WindowsBackend()
    ch = BatchChannel(backend)  # create=True：创建三块全局映射
    db = Database(":memory:")
    repo = Repo(db)
    repo.ensure_fence(TID)

    # 启动独立 SimEA 子进程（打开同名映射）
    ea_proc = subprocess.Popen(
        [sys.executable, os.path.join(os.path.dirname(__file__), "f3_link_ea_sim.py"),
         "--duration", "40", "--verbose" if verbose else ""],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    time.sleep(0.4)  # 等子进程 attach

    ctrl = BatchLinkController(ch, db, repo, BATCH, TID, new_uuid(), targets)
    out = {"scenario": "cross-process", "steps": [], "pass": False}
    try:
        def step(name, fn):
            fn()
            out["steps"].append(name)
            if verbose:
                print(f"  [OK] {name}", flush=True)

        step("prepare(DB 仲裁)", ctrl.prepare)
        step("EXECUTE_BATCH→ACK_PERSISTED(跨进程)", ctrl.send_execute_and_collect_intents)
        assert len(ctrl.result.intents) == 2
        step("commit+GRANT→ACK(跨进程)", ctrl.commit_and_grant)
        # 方案 C：SimEA 到临界点后跨进程发 ACK_CALL_AUTH_REQUEST(11)，worker 收到后才裁决调用权
        step("EA临界点→CALL_AUTH_REQUEST(跨进程)", ctrl.await_call_auth_request)
        step("请求后DB条件事务裁决调用权(task2)", lambda: (ctrl.submit_intents(), ctrl.authorize_on_request()))
        ack = ctrl.authorize_and_get_result()
        step("CALL_AUTHORIZED→ACK_RESULT(跨进程)", lambda: None)
        assert ack["ack_type"] == 4

        # 每 ticket 的 terminal_request_id 已跨进程回传并落库
        tri = [int(it["terminal_request_id"]) for it in ack["items"]]
        assert all(t > 0 for t in tri), tri
        assert len(set(tri)) == 2

        out["acks"] = [a["ack_type"] for a in ctrl.result.acks]
        out["terminal_request_ids"] = tri
        out["client_intent_ids"] = [ti.client_intent_id for ti in ctrl.result.intents]
        # 方案 C ACK 序列含 2(PERSISTED) / 11(CALL_AUTH_REQUEST) / 4(RESULT)；
        # 3(GRANTED) 可能被 11 覆盖（单 slot），故用子集判定。
        out["pass"] = ({2, 11, 4}.issubset(set(out["acks"]))
                       and ctrl.result.two_step_ok and ctrl.result.authorized)
        if verbose:
            print(f"\n  ACK 序列: {out['acks']}")
            print(f"  terminal_request_id: {tri}")
            print(f"  判定: {'PASS' if out['pass'] else 'FAIL'}")
    finally:
        ea_proc.terminate()
        try:
            logs, _ = ea_proc.communicate(timeout=5)
            if verbose and logs:
                tail = "\n".join(logs.splitlines()[-6:])
                print(f"\n  [SimEA 子进程输出]\n{tail}", flush=True)
        except subprocess.TimeoutExpired:
            ea_proc.kill()
        backend.close()
        db.close()

    path = os.path.join(os.path.dirname(__file__), "f3_link_crossproc_results.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=2)
    if verbose:
        print(f"  结果已存: {path}")
    return out


if __name__ == "__main__":
    r = run()
    sys.exit(0 if r["pass"] else 2)
