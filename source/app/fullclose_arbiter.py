"""FullCloseIntent 统一仲裁入口 + 单写入者执行权查询.

依 GPT 2026-12-14 裁决 / F0 设计冻结 §3.2/§5.3:
- 六条全平来源统一经此入口产生 FullCloseIntent 并仲裁执行权。
- copier.db 为业务权威账本；f1_db.py 的 Repo 提供冻结的事务逻辑。
- 单写入者：同一 (terminal_id, position_ticket) 任一时刻只有一个执行者持有平仓权。
- worker 侧通过 close_right_owner() 只读查询：若票已被 F3 接管，worker 跳过该笔，
  禁止双执行体竞争；UNKNOWN/FROZEN 一律 fail-closed（不自动回退逐笔）。

设计原则：本模块只新增，不修改任何现有文件的现有函数。
"""
from __future__ import annotations

import os
import sqlite3
import time
from dataclasses import dataclass

# F1 冻结的租约状态（与 f1_batch_close/f1_db.py 严格一致）
LS_RESERVED = "RESERVED"
LS_HANDED_OFF = "HANDED_OFF"
LS_PREPARED = "PREPARED"
LS_OWNERSHIP_COMMITTED = "OWNERSHIP_COMMITTED"
LS_EXECUTE_GRANTED = "EXECUTE_GRANTED"
LS_SUBMITTED = "SUBMITTED"
LS_RELEASED = "RELEASED"
LS_CONFLICT_SKIP = "CONFLICT_SKIP"
LS_FROZEN = "FROZEN"
LS_UNKNOWN = "UNKNOWN"
ACTIVE_LEASE_STATES = {
    LS_RESERVED, LS_HANDED_OFF, LS_PREPARED,
    LS_OWNERSHIP_COMMITTED, LS_EXECUTE_GRANTED, LS_SUBMITTED,
}

# F3 执行器唯一身份（controller CLAIM 与 daemon 握手必须用同一个，
# 否则 _acquire_close_right 会判"不同 owner"冲突）。F0 六元绑定的一部分。
# 关键（GPT P1-2）：F3_ACTOR_ID 是 actor/owner_instance_id，不是 terminal_id。
# 真实 terminal_id 来自 controller cfg.terminal_id，必须单独传递。
F3_ACTOR_ID = "TERM-F3-MT5"

# 仲裁通道（与 f1_db.CH_EA_BATCH 一致）——CLAIM 与握手必须同 channel，
# 否则 _acquire_close_right 的幂等判断（owner_instance_id + batch_id）虽不看
# channel，但 worker 侧 close_right_owner 用 channel 判 F3/EA 接管必须认得。
F3_CHANNEL = "EA_BATCH"

# 批次状态（与 daemon 的 OWNER_* 一致）
BATCH_PREPARING = "PREPARING"
OWNER_CLAIMED = "CLAIMED_BY_F3"

# 六条全平来源标识
SOURCE_PATHS = {
    "MASTER_SIGNAL",        # 1 copy_engine._plan_close_full
    "EARLY_FILL_TIMEOUT",   # 2 controller._check_early_fill_timeout
    "MANUAL_CLOSE_ALL",     # 3 controller.close_all_copied_positions
    "MANUAL_CLOSE_ONE",     # 4 controller.close_slave_positions
    "RECONCILER_MASTER_GONE",  # 5 reconciler master_gone
    "EA_BATCH_PREPARE",     # 6 f3_link.prepare
}


@dataclass
class FullCloseIntent:
    batch_id: str
    source_path: str
    source_id: str
    master_login: int
    source_epoch: str
    trigger_event_key: str
    direction: str
    terminal_id: str
    position_tickets: list  # [(ticket, identifier, symbol, side, volume, volume_step, mapping_id)]
    created_at_ms: int


@dataclass
class OwnerVerdict:
    """worker 查询某 ticket 执行权的结论。"""
    action: str   # "PROCEED" | "SKIP" | "FAIL_CLOSED"
    owner_channel: str = ""
    owner_state: str = ""
    reason: str = ""


class CloseRightReader:
    """worker 侧只读执行权查询。

    只读 position_close_leases / terminal_execution_fence / batch_close_orders。
    不写库，不持有事务锁，仅用短连接快照；worker 下单前调用一次。
    """
    def __init__(self, db_path: str):
        self.db_path = db_path

    def _query_one(self, sql, params=()):
        conn = sqlite3.connect(self.db_path, timeout=2)
        conn.row_factory = sqlite3.Row
        try:
            return conn.execute(sql, params).fetchone()
        finally:
            conn.close()

    def close_right_owner(self, terminal_id: str, ticket: int) -> OwnerVerdict:
        row = self._query_one(
            "SELECT owner_channel, owner_state, batch_id, lease_version "
            "FROM position_close_leases WHERE terminal_id=? AND position_ticket=?",
            (terminal_id, ticket))
        if row is None:
            # 无租约 = 未被 F3 接管，worker 按原逐笔逻辑执行
            return OwnerVerdict("PROCEED", reason="no lease")

        state = row["owner_state"]
        channel = row["owner_channel"]

        # fail-closed：冻结/未知态绝不自动回退逐笔
        if state in (LS_FROZEN, LS_UNKNOWN):
            return OwnerVerdict("FAIL_CLOSED", channel, state,
                                "lease FROZEN/UNKNOWN - no auto fallback to worker")
        if state == LS_RELEASED:
            # 已释放，无活动 owner，worker 可以执行
            return OwnerVerdict("PROCEED", channel, state, "lease released")

        # 活动租约在 F3/EA 手里 → worker 必须跳过，禁止双执行体
        # 注意：F0 冻结的 CH_EA_BATCH="EA_BATCH"，CLAIM 用它作 channel（F3_CHANNEL），
        # 必须一并识别，否则 F3 接管的票被误判 FAIL_CLOSED（-90）而非 SKIP（-92）。
        f3_channels = ("F3", "EA", F3_CHANNEL)
        if state in ACTIVE_LEASE_STATES and channel in f3_channels:
            return OwnerVerdict("SKIP", channel, state,
                                f"ticket owned by {channel}/{state}; worker must not submit")

        # 活动租约在 worker/Python 手里 → 正常执行（幂等同 owner）
        if state in ACTIVE_LEASE_STATES and channel in ("PYTHON", "WORKER"):
            return OwnerVerdict("PROCEED", channel, state, "owned by worker")

        return OwnerVerdict("FAIL_CLOSED", channel, state, "unknown owner state")

    def batch_execution_owner(self, batch_id: str) -> str:
        row = self._query_one(
            "SELECT execution_owner FROM batch_close_orders WHERE batch_id=?", (batch_id,))
        return row["execution_owner"] if row else ""


def default_db_path() -> str:
    base = os.environ.get("LOCALAPPDATA") or os.path.expanduser("~\\AppData\\Local")
    return os.path.join(base, "TradingCopier", "data", "copier.db")


class FullCloseIntentSubmitter:
    """六条全平来源的统一提交入口（生产侧）。

    在 controller._send_action 的 close_full 分支调用：
    1. 用 trigger_event_key 幂等建批（防重复全平信号）
    2. 把每个受影响 ticket 的平仓权 CLAIM 给 F3（acquire_close_right）
    3. 批次 execution_owner = CLAIMED_BY_F3
    4. 返回 batch_id 供 worker 关联；失败则 fail-closed 不发送

    事务逻辑复用 f1_batch_close/f1_db.py 的 Repo（F0 冻结、GPT 10 轮审查），
    底层 Database 传入 copier.db 的现有 Database 实例——业务权威统一到 copier.db。
    """
    def __init__(self, db):
        self.db = db
        self._repo = None
        self._repo_err = None

    def _get_repo(self):
        if self._repo is None and self._repo_err is None:
            try:
                sys_path = os.path.join(os.path.dirname(os.path.dirname(
                    os.path.abspath(__file__))), "f1_batch_close")
                if sys_path not in __import__("sys").path:
                    __import__("sys").path.insert(0, sys_path)
                from f1_db import Repo
                self._repo = Repo(self.db)
            except Exception as exc:
                self._repo_err = str(exc)
        return self._repo

    def claim_for_f3(self, *, batch_id: str, terminal_id: str, master_login: int,
                     source_path: str, trigger_event_key: str, targets: list) -> dict:
        """CLAIM 一批 ticket 的平仓权给 F3，并冻结目标仓位快照（GPT P1-1/P1-2）。

        本方法是 F0 BatchHandoff.prepare 在「生产 CLAIM 侧」的等价实现：单事务内
        建批 + ensure_fence/counter + 逐 ticket 仲裁 + 写 batch_close_tickets/positions
        快照 + 推进 RESERVED→HANDED_OFF。daemon 侧因此可从 HANDED_OFF 直接 resume，
        不再重复 prepare（避免 batch_close_orders UNIQUE 冲突）。

        身份统一（GPT P1-2）：terminal_id=真实终端ID；actor/owner_instance_id=
        F3_ACTOR_ID；channel=F3_CHANNEL；batch_id 三者共用。绝不再把 actor 当终端ID，
        也不再随机生成 UUID 替代已有身份。

        targets: [{ticket, identifier, mapping_id, symbol, side, volume, step,
                   units, remaining_units}]
        返回 {ok, batch_id, claimed:[ticket], skipped:[ticket], reason}。
        空 ticket / 非法 volume / 冲突租约的票跳过；若一张都没 CLAIM 成功则 ok=False。
        """
        if source_path not in SOURCE_PATHS:
            return {"ok": False, "reason": f"unknown source_path {source_path}",
                    "claimed": [], "skipped": []}
        if not targets:
            return {"ok": False, "reason": "empty targets (fail-closed)",
                    "claimed": [], "skipped": []}
        now = int(time.time() * 1000)
        repo = self._get_repo()
        if repo is None:
            return {"ok": False, "reason": f"arbiter repo unavailable: {self._repo_err}",
                    "claimed": [], "skipped": []}
        claimed, skipped = [], []
        try:
            with self.db.tx() as cur:
                # 1. 幂等建批（同 batch_id 复用；daemon resume 时不再建批）
                cur.execute(
                    "INSERT OR IGNORE INTO batch_close_orders"
                    "(batch_id, source_id, source_path, master_login, source_epoch, "
                    " trigger_event_key, direction, batch_state, execution_owner, created_at_ms) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (batch_id, source_path, source_path, int(master_login), str(now),
                     trigger_event_key, "ALL", BATCH_PREPARING, OWNER_CLAIMED, now))
                repo._ensure_fence(cur, terminal_id)
                repo._ensure_grant_counter(cur, terminal_id)
                for t in targets:
                    ticket = int(t.get("ticket", 0) or 0)
                    ident = int(t.get("identifier", 0) or 0)
                    volume = float(t.get("volume", 0) or 0)
                    if ticket <= 0 or volume <= 0:
                        # GPT P1-1：空仓位 / 缺失仓位 拒绝，绝不入批
                        skipped.append(ticket)
                        continue
                    # 同一 batch 内重复 CLOSE_FULL（同 position_id 不同 seq）
                    # 必须幂等：仅当已存在票据身份完全一致时复用原 CLAIM。
                    existing = cur.execute(
                        "SELECT position_identifier FROM batch_close_tickets "
                        "WHERE batch_id=? AND terminal_id=? AND position_ticket=?",
                        (batch_id, terminal_id, ticket)).fetchone()
                    if existing is not None:
                        if int(existing["position_identifier"] or 0) != ident:
                            raise RuntimeError(
                                f"duplicate ticket identity mismatch: {ticket}")
                        claimed.append(ticket)
                        continue
                    # 任何新票 CLAIM 冲突都整批回滚，禁止部分票归 F3、部分票归 worker。
                    grant = repo._acquire_close_right(
                        cur, terminal_id, ticket, ident,
                        F3_CHANNEL, F3_ACTOR_ID, now, batch_id, now)
                    # 冻结目标快照（PK = batch_id+terminal_id+ticket，幂等）
                    cur.execute(
                        "INSERT OR IGNORE INTO batch_close_tickets"
                        "(batch_id, terminal_id, position_ticket, position_identifier, "
                        " mapping_id, symbol, side, target_volume, volume_step, "
                        " target_volume_units, baseline_remaining_units, remaining_units, "
                        " grant_state, submit_state, owner_state, lease_version, updated_at_ms) "
                        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?, 'NONE','NONE',?,?,?)",
                        (batch_id, terminal_id, ticket, ident,
                         int(t.get("mapping_id", 0) or 0), t.get("symbol"),
                         t.get("side"), volume, float(t.get("step", 0.01) or 0.01),
                         int(t.get("units", 1) or 1),
                         int(t.get("remaining_units", t.get("units", 1)) or 1),
                         int(t.get("remaining_units", t.get("units", 1)) or 1),
                         LS_HANDED_OFF, grant.lease_version, now))
                    cur.execute(
                        "INSERT OR IGNORE INTO batch_close_positions"
                        "(batch_id, terminal_id, position_identifier, mapping_id, "
                        " symbol, side, snapshot_version) VALUES(?,?,?,?,?,?,?)",
                        (batch_id, terminal_id, ident,
                         int(t.get("mapping_id", 0) or 0), t.get("symbol"),
                         t.get("side"), int(t.get("snapshot_version", 1) or 1)))
                    # 租约幂等推进 RESERVED→HANDED_OFF（等价 F0 prepare 末步）。
                    # 已是 HANDED_OFF 或更后阶段说明此前已 CLAIM，跳过（幂等）。
                    lease = cur.execute(
                        "SELECT owner_state FROM position_close_leases "
                        "WHERE terminal_id=? AND position_ticket=?",
                        (terminal_id, ticket)).fetchone()
                    if lease is not None and lease["owner_state"] == LS_RESERVED:
                        repo._advance_owner(cur, batch_id, terminal_id, ticket,
                                            LS_RESERVED, LS_HANDED_OFF, grant.lease_version)
                    claimed.append(ticket)
                # daemon 的静默窗口从最后一张有效票重新计时，而不是从首票创建时计时。
                cur.execute(
                    "UPDATE batch_close_orders SET updated_at_ms=? WHERE batch_id=? "
                    "AND execution_owner=?",
                    (now, batch_id, OWNER_CLAIMED))
        except Exception as exc:
            return {"ok": False, "reason": f"{type(exc).__name__}: {exc}",
                    "claimed": claimed, "skipped": skipped}
        if not claimed:
            return {"ok": False, "reason": "no ticket claimed (fail-closed)",
                    "claimed": [], "skipped": skipped}
        return {"ok": True, "batch_id": batch_id,
                "claimed": claimed, "skipped": skipped, "reason": "claimed"}
