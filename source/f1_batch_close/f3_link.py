# -*- coding: utf-8 -*-
"""
F3 联调 · worker 侧编排（DB 权威 + F2 共享内存通道）

把 F1（三阶段 DB 权威）、F2（共享内存 CMD/ACK 通道）、F3（EA 侧执行）在
"真实跨进程共享内存" 上接成一条链。边界与动机见 F3_联调测试报告.md。

=== 当前协议：方案 C（GPT 两轮独立复核后的定稿，勿再按旧设计理解）===
  调用权的触发时机由 **EA** 决定，不是 worker 提前消耗：
    - EA 在下单临界点、完成整批执行前预检后，写一行 ack_type=11 CALL_AUTH_REQUEST；
    - worker 收到请求后，才在 **一个 BEGIN IMMEDIATE 事务** 内对整批 ticket 做
      _verify_grant / fence NORMAL+epoch / 六元 / intent / call_attempted=0 校验，
      全部通过后批量条件更新 0→1（rowcount 总数==批次数），任一失败整批回滚；
      与 EMERGENCY 争用同一把 DB 锁，先提交者赢；
    - 批次事务提交成功 → 下发 CMD 7 CALL_AUTHORIZED（逐 ticket 携带真实绑定字段）；
      失败 → 明确下发 CMD 8 CALL_AUTH_REJECTED，EA 冻结且绝不重试；
    - EA 逐张核对授权字段与本地持久化 WAL 完全一致后，才 OrderSendAsync（最多一次）。
  MQL5 EA 讲不了 Python 的 AF_PIPE+authkey；EA→worker 的请求复用 ACK 区
  （EA 本就是 ACK 区单写者），worker→EA 的命令走 CMD 区，均不违反单写者约束。
  授权提交后 worker 崩溃 / CMD 未送达 → 按 UNKNOWN/IN_FLIGHT_RECONCILING 处理：
  恢复只核对、不重发、不重新授权（recover_no_resend）。

历史说明：首轮曾是 "worker 主导两步授权"（worker 提前消耗调用权），已被 GPT 否定
（非严格等价 + TOCTOU + 扩大在途窗口），现全部移除，勿再回退到该设计。

本模块：
  - BatchLinkController：一个批次的状态机，驱动 prepare→CMD→ACK→GRANT→临界点请求
    →批次原子裁决→授权/拒绝→RESULT→对账
  - 只操作 F2 专用三块对象（Global\\XCATCross_Batch*_v1），不碰快车道 v1
  - 真实下单 executor 由注入（模拟回环 / 真机 MQL5 EA 经 ACK 回报），本模块不直接调 MT5
"""
from __future__ import annotations

import json
import logging
import os
import time
import uuid

log = logging.getLogger("f3_link")
from dataclasses import dataclass, field
from typing import Callable, Optional

from f1_db import (
    Database, Repo, FenceRejected, CallAttemptRejected, StaleLeaseRejected,
    FENCE_NORMAL, LS_EXECUTE_GRANTED,
)
from f1_handoff import BatchHandoff
from f2_shm_channel import (
    BatchChannel, CommandWriter, AckReader, ShmError, NotReady, StaleResult,
    ChecksumMismatch, TornRead,
)
from xc_batch_shm import (
    CMD_EXECUTE_BATCH, CMD_GRANT, CMD_REVOKE, CMD_EMERGENCY_NOTICE,
    CMD_BATCH_COMPLETE,
    ACK_PERSISTED, ACK_GRANTED, ACK_RESULT, ACK_FENCE_REJECT,
    ACK_RECEIVED, ACK_STALE_REJECT, SUBMIT_INTENT_GRANTED, CALL_ATTEMPT_GRANTED,
)

# ---- F3 协议增补（GPT 方案 C 整改，见 F3_协议增补_CallAuthRequest.md）----
# command_type: 7=CALL_AUTHORIZED(worker->EA), 8=CALL_AUTH_REJECTED(worker->EA)
# ack_type:     11=CALL_AUTH_REQUEST(EA->worker)
# 三值均已在 F3_协议增补 中定义；冻结枚举文件 1..6 / 1..10 保持不变。
CMD_CALL_AUTHORIZED = 7
CMD_CALL_AUTH_REJECTED = 8
ACK_CALL_AUTH_REQUEST = 11


class LinkError(Exception):
    """联调协议违规 / fail-closed。"""


class LinkTimeout(LinkError):
    """等待 EA ACK 超时。"""


class AckMismatch(LinkError):
    """ACK 内容与期望批次/票据不符。"""


@dataclass
class TicketIntent:
    ticket: int
    identifier: int
    client_intent_id: str
    lease_version: int
    grant_seq: int
    grant_epoch: int


@dataclass
class LinkResult:
    batch_id: str
    acks: list[dict] = field(default_factory=list)
    intents: list[TicketIntent] = field(default_factory=list)
    intents_submitted: bool = False      # SUBMIT_INTENT 已登记（不消耗调用权）
    auth_request: Optional[dict] = None  # EA 在临界点发来的 CALL_AUTH_REQUEST
    two_step_ok: bool = False            # mark_call_attempted 已在请求后裁决成功
    authorized: bool = False
    result_ack: Optional[dict] = None
    reconciled: bool = False
    rejected: bool = False               # 收到 CALL_AUTH_REJECTED（fail-closed）
    reject_reason: Optional[str] = None  # GPT四轮 P1-1：拒绝/无法识别身份的原因（不静默悬空）
    worker_frozen: bool = False          # GPT五轮 P1-2：worker 侧真实冻结硬门禁（不可再裁决/授权）
    worker_freeze_reason: Optional[str] = None
    cmd_write_failed: bool = False       # GPT五轮 P1-1：CMD8 写入失败的明确故障状态
    cmd_write_error: Optional[str] = None
    reject_fence_persisted: bool = False  # GPT 第十轮 B：CMD8 批次级拒绝栅栏已持久化
    reject_fence_write_failed: bool = False
    reject_fence_error: Optional[str] = None
    recovery: Optional[dict] = None      # 崩溃恢复对账证据（不重发）


class BatchLinkController:
    """单批次联调控制器。

    channel: F2 BatchChannel（真实 WindowsBackend 或测试用 MemoryBackend）
    db/repo: F1 权威 DB
    targets: [{ticket, identifier, mapping_id, symbol, side, volume, step, units, remaining_units}]
    """

    def __init__(self, channel: BatchChannel, db: Database, repo: Repo,
                 batch_id: str, terminal_id: str, owner_id: str,
                 targets: list[dict], clock=lambda: int(time.time() * 1000)):
        self.ch = channel
        self.db = db
        self.repo = repo
        self.batch_id = batch_id
        self.tid = terminal_id
        self.owner = owner_id
        self.targets = targets
        self.clock = clock
        self.handoff = BatchHandoff(repo, batch_id, terminal_id, owner_id,
                                    source_id="f3-link-test", master_login=0,
                                    source_epoch="f3-link", clock=clock)
        self.result = LinkResult(batch_id=batch_id)
        self._cw = CommandWriter(channel.backend, channel.cmd_region, channel.event)
        self._ar = AckReader(channel.ack_region)
        # GPT五轮 P1-2：worker 侧真实冻结硬门禁（不是只设 result.rejected=True）。
        # 一旦冻结，本 controller 的所有授权/裁决入口必须 fail-closed 拒绝，禁止后续继续处理。
        self._worker_frozen = False
        self._worker_freeze_reason: Optional[str] = None

    # ---------------------------------------------------------------- ACK 等待
    def _wait_ack(self, ack_type, timeout_s: float = 8.0,
                  min_seq: int = 0) -> dict:
        """轮询 ACK 区，等指定 ack_type（int 或 int 集合）且 result_seq>min_seq、batch_id 匹配的帧。
        checksum/torn/stale 异常按 §6.2 丢弃重试（真实通道可能出现瞬时撕裂）。

        GPT 复核补充：ACK 是单 slot，EA 连续写两帧（如 GRANTED 后紧接 CALL_AUTH_REQUEST）时，
        慢读者会看到后帧覆盖前帧。故允许接受"等价回执集合"——例如 GRANT 阶段接受
        ACK_GRANTED 或 ACK_CALL_AUTH_REQUEST（后者携带 grant_seq/epoch/lease，本身就是 EA
        已消费 GRANT 且到达临界点的证明）。这是"消息可能被覆盖，不能只靠 seq 判断送达"的防御。
        """
        wanted = set(ack_type) if isinstance(ack_type, (list, tuple, set)) else {ack_type}
        deadline = time.monotonic() + timeout_s
        seen_issues = []
        while time.monotonic() < deadline:
            try:
                ack = self._ar.read()
            except (ChecksumMismatch, TornRead, StaleResult, NotReady) as ex:
                seen_issues.append(type(ex).__name__)
                time.sleep(0.02)
                continue
            if ack is None:
                time.sleep(0.02)
                continue
            self.result.acks.append(ack)
            # 先过滤其他批次的单槽残留帧，再识别当前批次的明确拒绝。
            if ack.get("batch_id") and ack["batch_id"] != self.batch_id:
                continue
            ack_type_seen = int(ack.get("ack_type", 0))
            # 先匹配本次 wanted：emergency() 主动等待 ACK_FENCE_REJECT(8) 作为
            # 急停成功确认，必须在 fail-fast 之前返回，否则急停被误报为异常。
            if ack_type_seen in wanted:
                return ack
            # 未命中的明确拒绝才 fail-fast（prepare/execute 等路径等待
            # ACK_PERSISTED/ACK_RESULT 时收到 8/5 属意外拒绝，不再傻等超时）。
            if ack_type_seen in (ACK_FENCE_REJECT, ACK_STALE_REJECT):
                reason = ("ACK_FENCE_REJECT(8)" if ack_type_seen == ACK_FENCE_REJECT
                          else "ACK_STALE_REJECT(5)")
                raise LinkError(
                    f"{reason}: batch={self.batch_id}, seq={ack.get('result_seq')}, "
                    f"items={ack.get('item_count')}; fail-fast, no retry")
            continue
        raise LinkTimeout(f"等待 ack_type={wanted} 超时 ({timeout_s}s); "
                          f"issues={set(seen_issues)}; got={[a['ack_type'] for a in self.result.acks]}")

    # ---------------------------------------------------------------- 工具
    @staticmethod
    def _full_ticket(t: dict) -> dict:
        """把任意 ticket 标识补齐为 CommandWriter 所需的完整字段。
        GPT P0-3：保留 f3_* 逐票绑定字段（GRANT/CALL_AUTHORIZED 逐票携带真实身份）。"""
        out = {
            "position_ticket": int(t.get("position_ticket", t.get("ticket", 0))),
            "position_identifier": int(t.get("position_identifier", t.get("identifier", 0))),
            "mapping_id": int(t.get("mapping_id", 0)),
            "side": int(t.get("side", 0)),
            "volume": float(t.get("volume", 0.0)),
            "snapshot_version": int(t.get("snapshot_version", 1)),
            "volume_step": float(t.get("volume_step", t.get("step", 0.01))),
            "symbol": t.get("symbol", "ETHUSD"),
        }
        for k in ("f3_grant_seq", "f3_lease_version", "f3_emergency_epoch", "f3_client_intent_id"):
            if k in t:
                out[k] = t[k]
        return out

    # ---------------------------------------------------------------- 阶段 0：DB 仲裁
    def prepare(self) -> None:
        """批次仲裁 + 冻结快照（单事务，RESERVED→HANDED_OFF）。"""
        res = self.handoff.prepare(self.targets)
        skipped = [r.ticket for r in res if r.skipped]
        if skipped:
            raise LinkError(f"prepare 出现 CONFLICT_SKIP: {skipped}（联调要求全通过）")

    # ---------------------------------------------------------------- 阶段 1：EXECUTE_BATCH → ACK_PERSISTED
    def send_execute_and_collect_intents(self, timeout_s: float = 8.0) -> None:
        tickets = [self._full_ticket({
            "position_ticket": t["ticket"],
            "position_identifier": t["identifier"],
            "mapping_id": t["mapping_id"],
            "side": 0 if t["side"] == "BUY" else 1,
            "volume": t["volume"],
            "snapshot_version": t.get("snapshot_version", 1),
            "volume_step": t["step"],
            "symbol": t["symbol"],
        }) for t in self.targets]
        lv = self.handoff.lease_version_of(self.targets[0]["ticket"])
        self._cw.write(command_type=CMD_EXECUTE_BATCH, batch_id=self.batch_id,
                       tickets=tickets, lease_version=lv, now_ms=self.clock())
        ack = self._wait_ack(ACK_PERSISTED, timeout_s)
        if ack["item_count"] != len(self.targets):
            raise AckMismatch(f"ACK_PERSISTED item_count={ack['item_count']} != {len(self.targets)}")
        by_ticket = {}
        for it in ack["items"]:
            by_ticket[int(it["position_ticket"])] = it
        for t in self.targets:
            tk = int(t["ticket"])
            it = by_ticket.get(tk)
            if it is None:
                raise AckMismatch(f"ACK_PERSISTED 缺 ticket={tk}")
            cid = it.get("client_intent_id", "")
            if not cid or len(cid) < 8:
                raise AckMismatch(f"ticket={tk} client_intent_id 无效: {cid!r}")
            self.result.intents.append(TicketIntent(
                ticket=tk, identifier=int(t["identifier"]), client_intent_id=cid,
                lease_version=int(it.get("lease_version", lv)), grant_seq=0, grant_epoch=0))
        # HANDED_OFF → PREPARED（DB）
        for t in self.targets:
            self.handoff.ack_persisted(int(t["ticket"]))

    # ---------------------------------------------------------------- 阶段 2/3：commit + GRANT
    def commit_and_grant(self, timeout_s: float = 8.0) -> None:
        seqs = self.handoff.commit_all()
        epochs = {}
        for t in self.targets:
            tk = int(t["ticket"])
            epochs[tk] = self.handoff.issue_grant(tk, seqs[tk])
        lv = self.handoff.lease_version_of(self.targets[0]["ticket"])
        # GPT P0-3：回填每张 ticket 的真实 grant_seq/epoch（逐票不同，不再只用批次 max）
        for ti in self.result.intents:
            ti.grant_seq = seqs[ti.ticket]
            ti.grant_epoch = epochs[ti.ticket]
        # GRANT 帧逐 ticket 携带真实绑定字段（f3_*），供 EA 逐张持久化到本地 WAL
        tickets = []
        for t in self.targets:
            tk = int(t["ticket"])
            ti = next((x for x in self.result.intents if x.ticket == tk), None)
            tickets.append(self._full_ticket({
                "position_ticket": tk,
                "position_identifier": t["identifier"],
                "side": 0 if t["side"] == "BUY" else 1,
                "volume": t["volume"], "symbol": t["symbol"],
                "f3_grant_seq": seqs[tk],
                "f3_lease_version": ti.lease_version if ti else lv,
                "f3_emergency_epoch": epochs[tk],
                "f3_client_intent_id": ti.client_intent_id if ti else "",
            }))
        self._cw.write(command_type=CMD_GRANT, batch_id=self.batch_id,
                       tickets=tickets, lease_version=lv,
                       grant_seq=max(seqs.values()),
                       emergency_epoch=max(epochs.values()), now_ms=self.clock())
        # 接受 ACK_GRANTED 或提前到达的 ACK_CALL_AUTH_REQUEST（单 slot 覆盖防御）：
        # 后者携带 grant_seq/epoch/lease，是 EA 已消费 GRANT 并到达临界点的更强证明。
        ack = self._wait_ack((ACK_GRANTED, ACK_CALL_AUTH_REQUEST), timeout_s)
        if ack["ack_type"] == ACK_GRANTED:
            for it in ack["items"]:
                if int(it.get("fence_epoch_checked", 0)) != max(epochs.values()):
                    raise AckMismatch(f"EA fence_epoch_checked != DB grant epoch")
        else:
            # 请求提前到达（GRANTED 帧被覆盖），缓存起来供 await_call_auth_request 直接使用
            self.result.auth_request = ack

    # ---------------------------------------------------------------- 阶段 4：SUBMIT_INTENT（提前登记，不消耗调用权）
    def submit_intents(self) -> None:
        """登记 intent（call_attempted=0）。可在 EA 到临界点之前做——登记不消耗调用权，不产生 TOCTOU。
        GPT 方案 C：调用权的消耗必须等 EA 临界点请求后再裁决。"""
        for ti in self.result.intents:
            self.handoff.submit_intent(ti.ticket, ti.client_intent_id,
                                       ti.grant_seq, ti.grant_epoch)
        self.result.intents_submitted = True

    # ---------------------------------------------------------------- 阶段 5a：等 EA 在临界点发来的 CALL_AUTH_REQUEST
    def await_call_auth_request(self, timeout_s: float = 8.0) -> dict:
        """等 EA 在即将调用交易接口时写入的 ack_type=11 请求。
        该请求是 EA '我已到临界点，请裁决调用权' 的声明——授权事务开始的时机由 EA 决定（GPT 方案 C 核心）。"""
        # 先查本次已缓存的 ACK（可能 _wait_ack  predecessors 已读到）
        for ack in self.result.acks:
            if ack.get("ack_type") == ACK_CALL_AUTH_REQUEST and ack.get("batch_id") == self.batch_id:
                self.result.auth_request = ack
                return ack
        ack = self._wait_ack(ACK_CALL_AUTH_REQUEST, timeout_s)
        self.result.auth_request = ack
        return ack

    # ---------------------------------------------------------------- 阶段 5b：请求后最终裁决（worker 权威，BEGIN IMMEDIATE）
    def authorize_on_request(self) -> None:
        """收到 EA 临界点请求后，才在 DB 事务中消耗调用权。
        mark_intent_call_attempted 在单个 BEGIN IMMEDIATE 内重校验 fence/epoch/六元/GRANT/intent 并
        条件更新 call_attempted 0->1，与 EMERGENCY 同一把锁竞争、先提交者赢（F0 §5.4，GPT 方案 C）。

        GPT四轮 P1-1：请求解析 / 票数校验 / 逐票字段校验 / DB 批次事务 **统一纳入异常处理**。
        可确认属于本批请求（batch_id 匹配）的任一校验失败 → 明确下发 CMD8，EA 冻结、不重试；
        无法确认请求身份（batch_id 缺失/不匹配）→ 记录异常 + worker 侧冻结，绝不静默等待或自行重试。
        禁止"worker 抛异常但 EA 永久等待"的悬空窗口。
        """
        # GPT五轮 P1-2：worker 冻结硬门禁——冻结后禁止任何后续裁决/授权入口。
        self._assert_worker_active()
        identifiable = False
        try:
            # GPT五轮 P1-1：请求对象全部解析纳入异常域（req is None / 类型 / batch_id / items）。
            req = self.result.auth_request
            if req is None:
                raise LinkError("未收到 EA 的 CALL_AUTH_REQUEST，禁止裁决调用权")
            if not isinstance(req, dict):
                raise AckMismatch(f"CALL_AUTH_REQUEST 请求对象类型非法: {type(req).__name__}")
            # 请求身份判定：只有 batch_id 与本批一致，才允许对该请求下发 CMD8（避免误伤其他批次）
            req_batch = str(req.get("batch_id", "") or "")
            identifiable = (req_batch == self.batch_id)
            items = req.get("items")
            if not isinstance(items, list) or not items:
                raise AckMismatch("CALL_AUTH_REQUEST 缺 items 或 items 为空")
            # P1-1：重复 ticket / 类型错误 / 缺 ticket 全部在异常域内（原代码在 try 外会漏 CMD8）
            by_ticket = {}
            for it in items:
                tk = int(it["position_ticket"])   # KeyError/TypeError/ValueError → 统一拒绝
                if tk in by_ticket:
                    raise AckMismatch(f"CALL_AUTH_REQUEST 重复 ticket={tk}")
                by_ticket[tk] = it
            if len(by_ticket) != len(self.result.intents):
                raise AckMismatch(
                    f"CALL_AUTH_REQUEST item 数不符: {len(by_ticket)} != {len(self.result.intents)}")
            # GPT P0-3：逐 ticket 核验真实身份字段。grant_seq/epoch/lease 逐票不同，不得再用批次 max。
            # 任何一张字段不匹配 → 整批 fail-closed，明确下发 CALL_AUTH_REJECTED（P1-2）。
            for ti in self.result.intents:
                it = by_ticket.get(ti.ticket)
                if it is None:
                    raise AckMismatch(f"CALL_AUTH_REQUEST 缺 ticket={ti.ticket}")
                if str(it.get("client_intent_id", "")) != ti.client_intent_id:
                    raise AckMismatch(f"ticket={ti.ticket} client_intent_id 与上报不一致（拒绝裁决）")
                if int(it.get("position_identifier", -1)) != ti.identifier:
                    raise AckMismatch(f"ticket={ti.ticket} position_identifier 不一致（禁 identifier=ticket）")
                if int(it.get("grant_seq", -1)) != ti.grant_seq:
                    raise AckMismatch(f"ticket={ti.ticket} grant_seq 不一致（逐票绑定）")
                if int(it.get("fence_epoch_checked", -1)) != ti.grant_epoch:
                    raise AckMismatch(f"ticket={ti.ticket} emergency_epoch 不一致（逐票绑定）")
                if int(it.get("lease_version", -1)) != ti.lease_version:
                    raise AckMismatch(f"ticket={ti.ticket} lease_version 不一致（逐票绑定）")
            # GPT P0-1：批次级原子授权——一个 BEGIN IMMEDIATE 内整批校验+整批 0→1，
            # 任一失败整批回滚（不会留部分已授权状态）；与 EMERGENCY 争用同一把 DB 锁。
            # GPT三轮 P1-3：最终授权条件全部在此原子事务内完成（六元/grant/fence/epoch/
            # intent_state/call_attempted=0 + rowcount 总数==批次数）。事务提交成功即权威。
            self.handoff.mark_call_attempted_batch(self.result.intents)
            # 事务提交成功即权威，调用权已消耗（整批 0→1 全部生效）。
        except Exception as ex:
            # GPT五轮 P1-1/P1-2：任何异常都必须有明确归宿，不允许 EA 永久等待、不允许空冻结。
            self.result.reject_reason = f"{type(ex).__name__}: {ex}"
            if identifiable:
                # 确认是本批请求：整批未消耗调用权（事务失败会回滚），明确下发 CMD8。
                # _raise_call_auth_rejected 内部处理写入失败（故障状态 + 冻结）。
                self._raise_call_auth_rejected()
            else:
                # 无法确认请求身份：不误伤其他批，但必须 worker 侧真实冻结 + 记录。
                self._freeze_worker(
                    f"unidentifiable CALL_AUTH_REQUEST: {type(ex).__name__}: {ex}")
            raise
        # 事务已提交：调用权全部消耗，只有此刻才允许下发 CALL_AUTHORIZED。
        self.result.two_step_ok = True

    # ---------------------------------------------------------------- worker 冻结硬门禁（GPT五轮 P1-2）
    def _assert_worker_active(self) -> None:
        """worker 冻结后禁止任何后续裁决/授权入口；防止"只设 result.rejected=True 却继续处理"。"""
        if self._worker_frozen:
            raise LinkError(f"worker 已冻结，禁止继续授权: {self._worker_freeze_reason}")

    def _freeze_worker(self, reason: str) -> None:
        """worker 侧真实冻结：设置不可回退的硬状态，所有授权入口由 _assert_worker_active 拦截。"""
        self._worker_frozen = True
        self._worker_freeze_reason = reason
        self.result.worker_frozen = True
        self.result.worker_freeze_reason = reason
        self.result.rejected = True
        self.result.reject_reason = reason

    def _raise_call_auth_rejected(self) -> None:
        """DB 裁决拒绝：先持久化批次级拒绝栅栏，再下发 CALL_AUTH_REJECTED(8)。

        GPT 第十轮 B 裁决：CMD8 拒绝事实必须落 DB（独立于 emergency fence / WAL）。
        磁盘完全不可写时 EA 可能复活并携带合法字段重投；批次栅栏保证 worker 不再授权。
        栅栏持久化失败 → 不发 CMD8，worker 真实冻结 + 明确故障状态（fail-closed）。
        GPT五轮 P1-1：CMD8 写入失败必须留下明确故障状态 + 冻结 worker，绝不静默退出。
        """
        self.result.rejected = True
        reason = self.result.reject_reason or "CALL_AUTH_REJECTED"
        try:
            self.repo.reject_batch_fence(self.batch_id, self.tid, reason)
            self.result.reject_fence_persisted = True
        except Exception as ex:
            self.result.reject_fence_write_failed = True
            self.result.reject_fence_error = f"{type(ex).__name__}: {ex}"
            self._freeze_worker(f"CMD8 拒绝栅栏持久化失败: {type(ex).__name__}: {ex}")
            raise
        try:
            self._cw.write(command_type=CMD_CALL_AUTH_REJECTED, batch_id=self.batch_id,
                           tickets=[], now_ms=self.clock())
        except Exception as ex:
            # 写入失败：EA 可能收不到拒绝 → 记录故障状态 + worker 冻结，杜绝后续授权。
            self.result.cmd_write_failed = True
            self.result.cmd_write_error = f"{type(ex).__name__}: {ex}"
            self._freeze_worker(f"CMD8 写入失败: {type(ex).__name__}: {ex}")

    # ---------------------------------------------------------------- 阶段 6：下发授权命令 → EA 下单
    def authorize_and_get_result(self, timeout_s: float = 8.0) -> dict:
        """裁决成功后下发 CALL_AUTHORIZED（携带完整绑定字段），EA 逐条核验后才 OrderSendAsync。"""
        self._assert_worker_active()   # GPT五轮 P1-2：冻结后禁止下发授权
        if not self.result.two_step_ok:
            raise LinkError("调用权未裁决成功，禁止下发 CALL_AUTHORIZED")
        # GPT P0-3：CALL_AUTHORIZED 逐 ticket 携带真实绑定字段（f3_* 新增字段），
        # EA 逐张与本地持久化 WAL 核对；不再只靠 header 的批次 max。
        tickets = [
            self._full_ticket({
                "position_ticket": ti.ticket, "position_identifier": ti.identifier,
                "f3_grant_seq": ti.grant_seq, "f3_lease_version": ti.lease_version,
                "f3_emergency_epoch": ti.grant_epoch, "f3_client_intent_id": ti.client_intent_id,
            }) for ti in self.result.intents
        ]
        # header 仍带批次值（兼容既有 EA/测试），但逐票真值以 f3_* 为准
        self._cw.write(command_type=CMD_CALL_AUTHORIZED, batch_id=self.batch_id,
                       tickets=tickets, lease_version=self.result.intents[0].lease_version,
                       grant_seq=max(ti.grant_seq for ti in self.result.intents),
                       emergency_epoch=max(ti.grant_epoch for ti in self.result.intents),
                       now_ms=self.clock())
        ack = self._wait_ack(ACK_RESULT, timeout_s)
        self.result.authorized = True
        self.result.result_ack = ack
        # 落 client_intent_id → terminal_request_id 映射（terminal_request_id 来自 EA 的 MqlTradeResult.request_id）
        for it in ack["items"]:
            cid = it.get("client_intent_id", "")
            tri = int(it.get("terminal_request_id", 0))
            if not cid or tri == 0:
                continue
            self.repo.record_terminal_result(cid, tri, int(it.get("submit_result", 0)),
                                             int(it.get("submit_retcode", 0)),
                                             terminal_id=self.tid, batch_id=self.batch_id)
        return ack

    # ---------------------------------------------------------------- 一步到位（顺序编排，供 test/真机）
    def two_step_authorize(self, timeout_s: float = 8.0) -> None:
        """方案 C 全流程：登记 intent -> 等 EA 临界点请求 -> 请求后裁决调用权。
        注意：本方法不再主动消耗调用权；调用权只在收到 CALL_AUTH_REQUEST 后消耗。"""
        self.submit_intents()
        self.await_call_auth_request(timeout_s)
        self.authorize_on_request()

    # ---------------------------------------------------------------- 崩溃恢复（只核对，不重发）
    def recover_no_resend(self) -> list[dict]:
        """授权已提交但结果不明时的恢复：对每张 intent 取 IN_FLIGHT/HAS_RESULT 证据，绝不重新授权/下单。"""
        out = []
        for ti in self.result.intents:
            out.append(self.handoff.recover_after_call_attempt(ti.ticket, ti.client_intent_id))
        self.result.recovery = out
        return out

    # ---------------------------------------------------------------- 阶段 7：对账（复用 F4）
    def reconcile(self, deals_by_ticket: dict[int, list[dict]],
                  snapshots: dict[int, object]) -> list:
        from f4_reconcile import Reconciler, DealEvidence
        rec = Reconciler(self.db, self.repo)
        for ti in self.result.intents:
            for d in deals_by_ticket.get(ti.ticket, []):
                ev = DealEvidence(
                    deal_ticket=int(d["deal_ticket"]),
                    deal_time_msc=int(d.get("deal_time_msc", 0)),
                    deal_entry=int(d.get("deal_entry", 1)),
                    deal_type=int(d.get("deal_type", 1)),
                    deal_volume=float(d.get("deal_volume", 0)),
                    deal_volume_units=int(d.get("deal_volume_units", 0)),
                    deal_position_id=int(d.get("deal_position_id", ti.ticket)),
                    terminal_request_id=int(d.get("terminal_request_id", 0)),
                    order_ticket=d.get("order_ticket"),
                )
                rec.record_deal(self.batch_id, self.tid, ti.ticket, ev)
        verdicts = rec.reconcile_batch(self.batch_id, self.tid, snapshots)
        self.result.reconciled = all(v.action == "RECONCILED" for v in verdicts)
        return verdicts

    # ---------------------------------------------------------------- 1.8A：WAL 完成态收口
    def complete_wal(self, timeout_s: float = 8.0) -> dict:
        """F4 已证明本批全部成交后，下发 CMD_BATCH_COMPLETE 让 EA 归档 WAL、回 IDLE。

        这是唯一的解冻收口入口：EA 侧该命令在 FrozenGateReject 之前处理，能在
        FROZEN/UNKNOWN 下执行，但严格校验 batch_id 与 WAL 一致、不下单。
        仅当 batch_id 匹配才发；命令失败不改变 DB 已核销事实（F4 是成交权威）。
        """
        self._cw.write(command_type=CMD_BATCH_COMPLETE, batch_id=self.batch_id,
                       tickets=[], now_ms=self.clock())
        ack = self._wait_ack((ACK_RECEIVED, ACK_STALE_REJECT, ACK_FENCE_REJECT), timeout_s)
        ack_type = int(ack.get("ack_type", 0))
        # PR-1E：明确区分三层状态——EA 归档确认(ok) / 审计文件持久化审计 / 持久化失败告警补写。
        # F4 的成交核销事实不受审计成败影响（成交权威在 DB, 审计只是可核对留痕）。
        audit_persisted, audit_error = self._audit_wal_complete_ack(ack_type, ack)
        result = {"ok": ack_type == ACK_RECEIVED,
                  "ack": ack_type, "batch_id": self.batch_id,
                  "ea_archived": bool(ack_type == ACK_RECEIVED),
                  "audit_persisted": bool(audit_persisted),
                  "audit_error": audit_error}
        if not audit_persisted:
            # 审计未落盘 → 明确告警, 供运维补写; 不撤销 EA 已归档的事实。
            log.warning("WAL_COMPLETE_ACK audit NOT persisted batch=%s ack=%s err=%s "
                        "(EA archive fact kept; audit needs backfill)",
                        self.batch_id, ack_type, audit_error)
        return result

    def _audit_wal_complete_ack(self, ack_type: int, ack: dict) -> tuple[bool, str]:
        """把 WAL 完成 ACK 追加到审计 JSONL。
        返回 (persisted, error)：明确告知调用方审计是否落盘（不再静默 fail-soft）。
        这是"文件审计"而非 DB 事务记录——保证级别为 at-least-once 追加 + fsync;
        写入失败返回 False + 原因, 由 complete_wal 告警并供补写。
        """
        _db = getattr(self, "db", None)
        db_path = getattr(_db, "db_path", "") or ""
        if not db_path:
            # 测试用假 controller 无 db_path：无审计目标, 视为"不适用"而非失败。
            return False, "NO_AUDIT_PATH"
        try:
            audit = os.path.join(os.path.dirname(db_path), "f3_wal_complete_ack_audit.jsonl")
            rec = {
                "ts_ms": self.clock(), "batch_id": self.batch_id,
                "terminal_id": getattr(self, "tid", ""), "ack_type": ack_type,
                "ack_name": {ACK_RECEIVED: "ACK_RECEIVED",
                             ACK_STALE_REJECT: "ACK_STALE_REJECT",
                             ACK_FENCE_REJECT: "ACK_FENCE_REJECT"}.get(ack_type, "UNKNOWN"),
                "result_seq": ack.get("result_seq"),
            }
            line = json.dumps(rec, ensure_ascii=False) + "\n"
            with open(audit, "a", encoding="utf-8") as f:
                f.write(line)
                f.flush()
                os.fsync(f.fileno())
            return True, ""
        except Exception as exc:
            return False, f"{type(exc).__name__}: {exc}"

    # ---------------------------------------------------------------- 急停路径
    def emergency(self, timeout_s: float = 8.0) -> dict:
        """围栏升级 + 下发 EMERGENCY_NOTICE，EA 应回 FENCE_REJECT 并冻结。"""
        self.repo.bump_emergency_fence(self.tid)
        self._cw.write(command_type=CMD_EMERGENCY_NOTICE, batch_id=self.batch_id,
                       tickets=[], now_ms=self.clock())
        return self._wait_ack(ACK_FENCE_REJECT, timeout_s)

    def revoke(self) -> None:
        self._cw.write(command_type=CMD_REVOKE, batch_id=self.batch_id,
                       tickets=[], now_ms=self.clock())
