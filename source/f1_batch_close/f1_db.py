# -*- coding: utf-8 -*-
"""
F1 · 三阶段交接数据库层（f1_batch_close 独立通道）

严格照 F0 v1.3 §5.1 DDL（13 张表 + 6 个 append-only 触发器）与 §5.3 方法签名实现。
**本模块只新增 F1 批次全平通道的数据结构与条件事务，绝不改动快车道 v1 映射与正式主链路。**

实现说明：
- 测试用 SQLite（sqlite3），沿用项目 db.tx() 的 RLock + BEGIN IMMEDIATE 串行化模式。
  生产为 PostgreSQL，等价写法在关键处注释：RAISE(ABORT)->RAISE EXCEPTION、
  AUTOINCREMENT->IDENTITY/SERIAL、BEGIN IMMEDIATE->BEGIN ... （PG 用 SELECT FOR UPDATE
  或 SERIALIZABLE；本设计用单写者串行化，SQLite 的 BEGIN IMMEDIATE 足够表达语义）。
- 不引入 Redis/外部锁（Q1 裁决）。所有竞争通过同一个 BEGIN IMMEDIATE 串行化，先提交者赢。
- 底层 `_*` 方法接受 cursor，在调用方事务内执行，便于组合事务（prepare 建批 + 全 ticket 仲裁）。
  高层方法用 `with db.tx()` 自包一层。
- fail-closed：任何条件更新 rowcount != 1、围栏/六元/快照不符，抛异常并由 tx 回滚。
"""
from __future__ import annotations

import hashlib
import os
import re
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

# ---------------------------------------------------------------- 常量（§3/§4/§5）

# 所有权生命周期（lease.owner_state）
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
    LS_RESERVED, LS_HANDED_OFF, LS_PREPARED, LS_OWNERSHIP_COMMITTED,
    LS_EXECUTE_GRANTED, LS_SUBMITTED,
}

# 批次状态
BATCH_PREPARING = "PREPARING"
BATCH_AWAITING_ACK = "AWAITING_ACK"
BATCH_EXECUTING = "EXECUTING"
BATCH_RECONCILED = "RECONCILED"
BATCH_FROZEN = "FROZEN"

# grant_state（ticket）
GS_NONE = "NONE"
GS_EXECUTE_GRANTED = "EXECUTE_GRANTED"
GS_FROZEN = "FROZEN"

# submit_state（ticket）
SS_NONE = "NONE"
SS_SUBMIT_INTENT = "SUBMIT_INTENT"
SS_CALL_AUTHORIZED = "CALL_AUTHORIZED"
SS_LOCAL_SUBMITTED = "LOCAL_SUBMITTED"
SS_SERVER_ACCEPTED = "SERVER_ACCEPTED"

# intent_state
IS_COMMITTED = "COMMITTED"
IS_EXECUTE_PREPARED = "EXECUTE_PREPARED"  # PR-1D：发 CMD7 前持久化——"可能已发出"哨兵, 恢复时只读对账
IS_CALL_AUTHORIZED = "CALL_AUTHORIZED"
IS_SUBMITTED = "SUBMITTED"
IS_RECONCILED = "RECONCILED"
IS_IN_FLIGHT = "IN_FLIGHT_RECONCILING"
IS_CONFLICT = "CONFLICT"  # PR-1B：同一 intent 出现冲突 request_id/证据 → 隔离，不自动释放

# fence
FENCE_NORMAL = "NORMAL"
FENCE_EMERGENCY = "EMERGENCY_ACTIVE"

# 批次级 CMD8 持久拒绝栅栏（GPT 第十轮 B 裁决；独立于全局 emergency fence）
BATCH_REJECT_ACTIVE = "REJECTED"

# owner channel
CH_PYTHON_TICKET = "PYTHON_TICKET"
CH_EA_BATCH = "EA_BATCH"
CH_MANUAL = "MANUAL"

# 裁决事件
EV_APPROVED = "APPROVED"
EV_REJECTED = "REJECTED"
EV_EXECUTED = "EXECUTED"
LEASE_EV_REAUTH = "HIGH_PRIVILEGE_REAUTHORIZED"


# ---------------------------------------------------------------- 异常（fail-closed）

class HandoffError(Exception):
    """条件事务失败的基类；tx 捕获后回滚。"""

class ConflictDenied(HandoffError):
    """租约已被其他合法 owner 占有（P0-4 CONFLICT_SKIP）。"""

class StaleLeaseRejected(HandoffError):
    """六元/版本不匹配（P0-2 旧 GRANT/旧 lease 重放）。"""

class FenceRejected(HandoffError):
    """围栏变化或非 NORMAL（P0-3 / P0-A3）。"""

class CallAttemptRejected(HandoffError):
    """意图登记/调用授权条件不满足，禁止下单。"""

class ReauthorizationRejected(HandoffError):
    """高权限重授权前置条件不满足（P1-7）。"""


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


# ---------------------------------------------------------------- DDL（F0 §5.1 全文）

SCHEMA_SQL = r"""
CREATE TABLE IF NOT EXISTS batch_close_orders (
    batch_id            TEXT PRIMARY KEY,
    source_id           TEXT NOT NULL,
    master_login        INTEGER NOT NULL,
    source_epoch        TEXT NOT NULL,
    trigger_event_key   TEXT NOT NULL,
    direction           TEXT NOT NULL DEFAULT 'ALL',
    batch_state         TEXT NOT NULL,
    created_at_ms       INTEGER NOT NULL,
    closed_at_ms        INTEGER,
    UNIQUE(trigger_event_key, source_id, source_epoch)
);

CREATE TABLE IF NOT EXISTS batch_close_positions (
    batch_id              TEXT NOT NULL REFERENCES batch_close_orders(batch_id) ON DELETE CASCADE,
    terminal_id           TEXT NOT NULL,
    position_identifier   INTEGER NOT NULL,
    mapping_id            INTEGER NOT NULL,
    symbol                TEXT,
    side                  TEXT,
    snapshot_version      INTEGER NOT NULL,
    PRIMARY KEY (batch_id, terminal_id, position_identifier)
);

CREATE TABLE IF NOT EXISTS batch_close_tickets (
    batch_id              TEXT NOT NULL REFERENCES batch_close_orders(batch_id) ON DELETE CASCADE,
    terminal_id           TEXT NOT NULL,
    position_ticket       INTEGER NOT NULL,
    position_identifier   INTEGER NOT NULL,
    mapping_id            INTEGER NOT NULL,
    symbol                TEXT,
    side                  TEXT,
    target_volume         REAL NOT NULL,
    volume_step           REAL NOT NULL,
    target_volume_units   INTEGER NOT NULL,
    baseline_deal_ticket  INTEGER,
    baseline_remaining_units INTEGER,
    filled_units          INTEGER NOT NULL DEFAULT 0,
    remaining_units       INTEGER,
    grant_state           TEXT NOT NULL DEFAULT 'NONE',
    submit_state          TEXT NOT NULL DEFAULT 'NONE',
    submit_intent_ms      INTEGER,
    final_state           TEXT,
    close_owner           TEXT,
    owner_state           TEXT NOT NULL,
    lease_version         INTEGER NOT NULL DEFAULT 0,
    grant_seq             INTEGER,
    emergency_epoch       INTEGER,
    ack_received_ms       INTEGER,
    ack_persisted_ms      INTEGER,
    ownership_committed_ms INTEGER,
    grant_issued_ms       INTEGER,
    grant_acked_ms        INTEGER,
    submitted_ms          INTEGER,
    client_intent_id      TEXT,
    updated_at_ms         INTEGER,
    PRIMARY KEY (batch_id, terminal_id, position_ticket)
);
CREATE INDEX IF NOT EXISTS idx_bct_owner  ON batch_close_tickets(terminal_id, owner_state);
CREATE INDEX IF NOT EXISTS idx_bct_ident  ON batch_close_tickets(terminal_id, position_identifier, owner_state);

CREATE TABLE IF NOT EXISTS position_ticket_history (
    terminal_id           TEXT NOT NULL,
    position_identifier   INTEGER NOT NULL,
    position_ticket       INTEGER NOT NULL,
    first_seen_ms         INTEGER NOT NULL,
    last_seen_ms          INTEGER NOT NULL,
    superseded_by_ticket  INTEGER,
    change_reason         TEXT,
    PRIMARY KEY (terminal_id, position_identifier, position_ticket)
);

CREATE TABLE IF NOT EXISTS position_close_leases (
    terminal_id           TEXT NOT NULL,
    position_ticket       INTEGER NOT NULL,
    position_identifier   INTEGER NOT NULL,
    batch_id              TEXT,
    owner_channel         TEXT NOT NULL,
    owner_instance_id     TEXT NOT NULL,
    owner_epoch           INTEGER NOT NULL,
    lease_version         INTEGER NOT NULL DEFAULT 1,
    max_grant_seq         INTEGER NOT NULL DEFAULT 0,
    owner_state           TEXT NOT NULL,
    acquired_at_ms        INTEGER NOT NULL,
    released_at_ms        INTEGER,
    PRIMARY KEY (terminal_id, position_ticket)
);

CREATE TABLE IF NOT EXISTS terminal_execution_fence (
    terminal_id           TEXT PRIMARY KEY,
    emergency_epoch       INTEGER NOT NULL DEFAULT 0,
    emergency_state       TEXT NOT NULL DEFAULT 'NORMAL',
    updated_at_ms         INTEGER NOT NULL
);

-- F3 GPT 第十轮 B 裁决：CMD8 拒绝事实按批次持久化。
-- 独立批次级栅栏，不复用全局 emergency 状态，不改 F0 协议/WAL 格式。
-- INSERT OR IGNORE 保证首次拒绝即永久生效；解除只能人工清库。
CREATE TABLE IF NOT EXISTS batch_close_reject_fence (
    batch_id              TEXT PRIMARY KEY,
    terminal_id           TEXT NOT NULL,
    reject_state          TEXT NOT NULL,
    reject_reason         TEXT NOT NULL,
    rejected_at_ms        INTEGER NOT NULL,
    updated_at_ms         INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS batch_close_deals (
    batch_id            TEXT NOT NULL,
    terminal_id         TEXT NOT NULL,
    position_identifier INTEGER NOT NULL,
    position_ticket     INTEGER NOT NULL,
    client_intent_id    TEXT NOT NULL,
    terminal_request_id INTEGER,
    order_ticket        INTEGER,
    deal_ticket         INTEGER NOT NULL,
    deal_time_msc       INTEGER NOT NULL,
    deal_entry          INTEGER NOT NULL,
    deal_type           INTEGER NOT NULL,
    deal_volume         REAL NOT NULL,
    deal_volume_units   INTEGER NOT NULL,
    deal_position_id    INTEGER NOT NULL,
    lease_version       INTEGER NOT NULL,
    attribution_source  TEXT NOT NULL,
    raw_result          TEXT,
    created_at_ms       INTEGER NOT NULL,
    PRIMARY KEY (batch_id, terminal_id, deal_ticket),
    UNIQUE (terminal_id, deal_ticket)
);

CREATE TABLE IF NOT EXISTS external_close_events (
    id                    INTEGER PRIMARY KEY AUTOINCREMENT,
    terminal_id           TEXT NOT NULL,
    position_identifier   INTEGER NOT NULL,
    position_ticket       INTEGER NOT NULL,
    source                TEXT NOT NULL,
    external_request_id   TEXT,
    order_ticket          INTEGER,
    deal_ticket           INTEGER,
    deal_volume_units     INTEGER NOT NULL,
    observed_at           INTEGER NOT NULL,
    correlation_status    TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_external_ident ON external_close_events(terminal_id, position_identifier);
CREATE UNIQUE INDEX IF NOT EXISTS uq_external_terminal_deal
    ON external_close_events(terminal_id, deal_ticket) WHERE deal_ticket IS NOT NULL;

CREATE TABLE IF NOT EXISTS batch_close_submit_intents (
    batch_id              TEXT NOT NULL,
    terminal_id           TEXT NOT NULL,
    position_ticket       INTEGER NOT NULL,
    client_intent_id      TEXT NOT NULL,
    grant_seq             INTEGER NOT NULL,
    lease_version         INTEGER NOT NULL,
    emergency_epoch       INTEGER NOT NULL,
    intent_state          TEXT NOT NULL,
    call_attempted        INTEGER NOT NULL DEFAULT 0 CHECK (call_attempted IN (0,1)),
    call_authorized_at_ms INTEGER,
    created_at_ms         INTEGER NOT NULL,
    submitted_ms          INTEGER,
    submit_retcode        INTEGER,
    PRIMARY KEY (batch_id, terminal_id, position_ticket),
    UNIQUE (terminal_id, client_intent_id)
);
CREATE INDEX IF NOT EXISTS idx_intent_state ON batch_close_submit_intents(terminal_id, intent_state);

-- PR-1D：发 CMD 前的"执行意图已准备"哨兵。消除 SUBMITTING 误回退窗口：
-- DB 记录 SUBMITTING→写本表并提交→才发 CMD7。恢复时只要本表有记录即视为
-- "命令可能已发出", 一律只读对账, 绝不回退 CLAIMED 重发（防重复平仓）。
CREATE TABLE IF NOT EXISTS f3_execute_prepared (
    batch_id              TEXT NOT NULL,
    terminal_id           TEXT NOT NULL,
    position_ticket       INTEGER NOT NULL,
    client_intent_id      TEXT NOT NULL,
    prepared_at_ms        INTEGER NOT NULL,
    PRIMARY KEY (batch_id, terminal_id, position_ticket)
);

CREATE TABLE IF NOT EXISTS intent_terminal_result_map (
    terminal_id           TEXT NOT NULL,
    client_intent_id      TEXT NOT NULL,
    terminal_request_id   INTEGER NOT NULL,
    order_ticket          INTEGER,
    created_at_ms         INTEGER NOT NULL,
    PRIMARY KEY (terminal_id, client_intent_id),
    UNIQUE (terminal_id, terminal_request_id)
);

CREATE TABLE IF NOT EXISTS terminal_grant_counters (
    terminal_id           TEXT PRIMARY KEY,
    last_grant_seq        INTEGER NOT NULL DEFAULT 0,
    updated_at_ms         INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS close_reauthorization_decisions (
    decision_id                    TEXT PRIMARY KEY,
    old_batch_id                   TEXT NOT NULL,
    old_client_intent_id           TEXT NOT NULL,
    terminal_id                    TEXT NOT NULL,
    position_ticket                INTEGER NOT NULL,
    position_identifier            INTEGER NOT NULL,
    expected_old_owner_instance_id TEXT NOT NULL,
    expected_old_owner_epoch       INTEGER NOT NULL,
    expected_old_owner_state       TEXT NOT NULL,
    expected_old_lease_version     INTEGER NOT NULL,
    expected_old_grant_seq         INTEGER NOT NULL,
    snapshot_id                    TEXT NOT NULL,
    snapshot_observed_at_ms        INTEGER NOT NULL,
    snapshot_ticket                INTEGER NOT NULL,
    snapshot_identifier            INTEGER NOT NULL,
    snapshot_direction             TEXT NOT NULL,
    snapshot_volume_units          INTEGER NOT NULL,
    snapshot_hash                  TEXT NOT NULL,
    evidence_summary               TEXT NOT NULL,
    evidence_hash                  TEXT NOT NULL,
    requested_by                   TEXT NOT NULL,
    reason                         TEXT,
    created_at_ms                  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS close_reauthorization_decision_events (
    event_seq         INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id          TEXT NOT NULL UNIQUE,
    decision_id       TEXT NOT NULL REFERENCES close_reauthorization_decisions(decision_id),
    event_type        TEXT NOT NULL,
    actor_id          TEXT NOT NULL,
    event_at_ms       INTEGER NOT NULL,
    evidence_hash     TEXT NOT NULL,
    reason            TEXT,
    new_batch_id      TEXT,
    UNIQUE (decision_id, event_type),
    CHECK (event_type IN ('APPROVED','REJECTED','EXECUTED')),
    CHECK ((event_type = 'EXECUTED' AND new_batch_id IS NOT NULL) OR
           (event_type <> 'EXECUTED' AND new_batch_id IS NULL))
);
CREATE INDEX IF NOT EXISTS idx_reauth_decision_events
    ON close_reauthorization_decision_events(decision_id, event_seq);

CREATE TABLE IF NOT EXISTS position_close_lease_events (
    event_id              TEXT PRIMARY KEY,
    terminal_id           TEXT NOT NULL,
    position_ticket       INTEGER NOT NULL,
    position_identifier   INTEGER NOT NULL,
    old_batch_id          TEXT,
    new_batch_id          TEXT,
    old_lease_version     INTEGER NOT NULL,
    new_lease_version     INTEGER NOT NULL,
    old_owner_instance_id TEXT,
    new_owner_instance_id TEXT,
    old_owner_epoch       INTEGER,
    new_owner_epoch       INTEGER,
    old_grant_seq         INTEGER,
    new_grant_seq         INTEGER,
    old_client_intent_id  TEXT,
    decision_id           TEXT NOT NULL,
    evidence_hash         TEXT NOT NULL,
    event_type            TEXT NOT NULL,
    created_at_ms         INTEGER NOT NULL,
    UNIQUE (terminal_id, position_ticket, event_id)
);

-- 审计表由数据库层强制不可变/只追加（PG 等价：CREATE TRIGGER ... EXECUTE FUNCTION + RAISE EXCEPTION）
CREATE TRIGGER IF NOT EXISTS trg_reauth_decisions_no_update
BEFORE UPDATE ON close_reauthorization_decisions
BEGIN SELECT RAISE(ABORT, 'close_reauthorization_decisions is immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg_reauth_decisions_no_delete
BEFORE DELETE ON close_reauthorization_decisions
BEGIN SELECT RAISE(ABORT, 'close_reauthorization_decisions is immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg_reauth_decision_events_no_update
BEFORE UPDATE ON close_reauthorization_decision_events
BEGIN SELECT RAISE(ABORT, 'close_reauthorization_decision_events is append-only'); END;
CREATE TRIGGER IF NOT EXISTS trg_reauth_decision_events_no_delete
BEFORE DELETE ON close_reauthorization_decision_events
BEGIN SELECT RAISE(ABORT, 'close_reauthorization_decision_events is append-only'); END;
CREATE TRIGGER IF NOT EXISTS trg_position_lease_events_no_update
BEFORE UPDATE ON position_close_lease_events
BEGIN SELECT RAISE(ABORT, 'position_close_lease_events is append-only'); END;
CREATE TRIGGER IF NOT EXISTS trg_position_lease_events_no_delete
BEFORE DELETE ON position_close_lease_events
BEGIN SELECT RAISE(ABORT, 'position_close_lease_events is append-only'); END;
"""


# ---------------------------------------------------------------- 手数校验（§5.1 P1-2/P1-5/P1-6）

def volume_to_units(volume_text: str, step_text: str) -> int:
    """权威 Decimal 文本精确对齐，容差 0。0.01000000005/0.01 必须拒绝。"""
    try:
        v = Decimal(volume_text)
        s = Decimal(step_text)
    except (InvalidOperation, ValueError) as e:
        raise ValueError(f"invalid decimal text: {e}")
    if s <= 0:
        raise ValueError("volume_step must be positive")
    q = v / s
    if q != q.to_integral_value():
        raise ValueError("volume is not aligned to volume_step")
    return int(q)


def validate_volume_bounds(volume_text, min_text, max_text, step_text) -> int:
    v, lo, hi = Decimal(volume_text), Decimal(min_text), Decimal(max_text)
    s = Decimal(step_text)
    if s <= 0 or lo < 0 or hi < lo:
        raise ValueError("invalid volume bounds")
    if v < lo or v > hi:
        raise ValueError("volume out of [volume_min, volume_max]")
    for label, t in (("volume", volume_text), ("volume_min", min_text), ("volume_max", max_text)):
        try:
            volume_to_units(t, step_text)
        except ValueError as e:
            raise ValueError(f"{label}: {e}")
    return volume_to_units(volume_text, step_text)


# ---------------------------------------------------------------- Database（WAL/RLock/tx）

class Database:
    def __init__(self, db_path: str = ":memory:"):
        self.db_path = db_path  # PR-1D：供审计日志定位同目录（只读用途）
        if db_path != ":memory:":
            os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        cur = self._conn.cursor()
        cur.execute("PRAGMA journal_mode=WAL" if db_path != ":memory:" else "PRAGMA journal_mode=MEMORY")
        cur.execute("PRAGMA synchronous=NORMAL")
        cur.execute("PRAGMA foreign_keys=ON")
        cur.execute("PRAGMA busy_timeout=5000")
        cur.close()
        with self.tx() as cur:
            cur.executescript(SCHEMA_SQL)

    @contextmanager
    def tx(self):
        """单写者串行化事务；成功 commit，异常 rollback（PG 等价：同连接 SERIALIZABLE）。"""
        with self._lock:
            cur = self._conn.cursor()
            try:
                cur.execute("BEGIN IMMEDIATE")
                yield cur
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
            finally:
                cur.close()

    def query_one(self, sql, params=()):
        with self._lock:
            cur = self._conn.cursor()
            try:
                cur.execute(sql, params)
                return cur.fetchone()
            finally:
                cur.close()

    def query(self, sql, params=()):
        with self._lock:
            cur = self._conn.cursor()
            try:
                cur.execute(sql, params)
                return cur.fetchall()
            finally:
                cur.close()

    def close(self):
        with self._lock:
            self._conn.close()


# ---------------------------------------------------------------- Repository（§5.3）

@dataclass
class Grant:
    lease_version: int
    max_grant_seq: int
    idempotent: bool = False


class Repo:
    """§5.3 仓库层新增方法。底层 _* 接受 cur 在调用方事务内执行。"""

    def __init__(self, db: Database, clock=_now_ms):
        self.db = db
        self.clock = clock

    # ---- fence（P0-3）

    def _ensure_fence(self, cur, terminal_id: str) -> None:
        cur.execute(
            "INSERT OR IGNORE INTO terminal_execution_fence(terminal_id, emergency_epoch, emergency_state, updated_at_ms) "
            "VALUES(?,0,'NORMAL',?)", (terminal_id, self.clock()))

    def ensure_fence(self, terminal_id: str) -> None:
        with self.db.tx() as cur:
            self._ensure_fence(cur, terminal_id)
            self._ensure_grant_counter(cur, terminal_id)

    def read_emergency_fence(self, terminal_id: str):
        return self.db.query_one(
            "SELECT emergency_epoch, emergency_state FROM terminal_execution_fence WHERE terminal_id=?",
            (terminal_id,))

    def _read_fence(self, cur, terminal_id: str):
        return cur.execute(
            "SELECT emergency_epoch, emergency_state FROM terminal_execution_fence WHERE terminal_id=?",
            (terminal_id,)).fetchone()

    def bump_emergency_fence(self, terminal_id: str) -> int:
        """进入急停：原子 epoch+1 + EMERGENCY_ACTIVE；提交后再广播（调用方负责）。"""
        with self.db.tx() as cur:
            self._ensure_fence(cur, terminal_id)
            cur.execute(
                "UPDATE terminal_execution_fence SET emergency_epoch=emergency_epoch+1, "
                "emergency_state='EMERGENCY_ACTIVE', updated_at_ms=? WHERE terminal_id=?",
                (self.clock(), terminal_id))
            row = self._read_fence(cur, terminal_id)
            return int(row["emergency_epoch"])

    def clear_emergency_fence(self, terminal_id: str) -> int:
        """解除急停只置 NORMAL，不清零 epoch（防止旧 GRANT 复活）。"""
        with self.db.tx() as cur:
            self._ensure_fence(cur, terminal_id)
            cur.execute(
                "UPDATE terminal_execution_fence SET emergency_state='NORMAL', updated_at_ms=? WHERE terminal_id=?",
                (self.clock(), terminal_id))
            row = self._read_fence(cur, terminal_id)
            return int(row["emergency_epoch"])

    # ---- 批次级 CMD8 拒绝栅栏（GPT 第十轮 B 裁决）

    def _assert_batch_not_rejected(self, cur, batch_id: str) -> None:
        """任一 GRANT/授权入口在事务内先检查：本批已被 CMD8 拒绝则永久 fail-closed。"""
        row = cur.execute(
            "SELECT reject_state, reject_reason FROM batch_close_reject_fence WHERE batch_id=?",
            (batch_id,)).fetchone()
        if row and row["reject_state"] == BATCH_REJECT_ACTIVE:
            raise FenceRejected(f"batch CMD8 reject fence active: {row['reject_reason']}")

    def reject_batch_fence(self, batch_id: str, terminal_id: str, reason: str) -> bool:
        """CMD8 拒绝时持久化批次级拒绝事实；首次写入永久生效，重复拒绝不覆盖现场。"""
        with self.db.tx() as cur:
            now = self.clock()
            cur.execute(
                "INSERT OR IGNORE INTO batch_close_reject_fence"
                "(batch_id, terminal_id, reject_state, reject_reason, rejected_at_ms, updated_at_ms) "
                "VALUES(?,?,?,?,?,?)",
                (batch_id, terminal_id, BATCH_REJECT_ACTIVE, str(reason), now, now))
            return cur.rowcount == 1

    def read_batch_reject_fence(self, batch_id: str):
        """只读观测（测试/对账用）；不提供清除接口，解除只允许人工清库。"""
        return self.db.query_one(
            "SELECT batch_id, terminal_id, reject_state, reject_reason, rejected_at_ms, updated_at_ms "
            "FROM batch_close_reject_fence WHERE batch_id=?", (batch_id,))

    # ---- grant_seq 计数器（P1-3）：事务内原子递增，禁止 MAX()+1

    def _ensure_grant_counter(self, cur, terminal_id: str) -> None:
        cur.execute(
            "INSERT OR IGNORE INTO terminal_grant_counters(terminal_id, last_grant_seq, updated_at_ms) "
            "VALUES(?,0,?)", (terminal_id, self.clock()))

    def _next_grant_seq(self, cur, terminal_id: str) -> int:
        self._ensure_grant_counter(cur, terminal_id)
        cur.execute(
            "UPDATE terminal_grant_counters SET last_grant_seq=last_grant_seq+1, updated_at_ms=? WHERE terminal_id=?",
            (self.clock(), terminal_id))
        row = cur.execute(
            "SELECT last_grant_seq FROM terminal_grant_counters WHERE terminal_id=?", (terminal_id,)).fetchone()
        return int(row["last_grant_seq"])

    def next_grant_seq(self, terminal_id: str) -> int:
        with self.db.tx() as cur:
            return self._next_grant_seq(cur, terminal_id)

    # ---- acquire / verify（统一仲裁入口 §7.2）

    def _acquire_close_right(self, cur, terminal_id, ticket, identifier, channel,
                             actor_id, epoch, batch_id, now) -> Grant:
        row = cur.execute(
            "SELECT * FROM position_close_leases WHERE terminal_id=? AND position_ticket=?",
            (terminal_id, ticket)).fetchone()
        if row is None:
            cur.execute(
                "INSERT INTO position_close_leases"
                "(terminal_id, position_ticket, position_identifier, batch_id, owner_channel, "
                " owner_instance_id, owner_epoch, lease_version, max_grant_seq, owner_state, acquired_at_ms, released_at_ms) "
                "VALUES(?,?,?,?,?,?,?,1,0,?,?,NULL)",
                (terminal_id, ticket, identifier, batch_id, channel, actor_id, epoch, LS_RESERVED, now))
            return Grant(lease_version=1, max_grant_seq=0)
        state = row["owner_state"]
        if state == LS_RELEASED:
            # RELEASED 后重新 acquire 才 +1（P0-2 / P1-7 普通路径）。
            new_v = int(row["lease_version"]) + 1
            cur.execute(
                "UPDATE position_close_leases SET position_identifier=?, batch_id=?, owner_channel=?, "
                "owner_instance_id=?, owner_epoch=?, owner_state=?, lease_version=?, acquired_at_ms=?, "
                "released_at_ms=NULL "
                "WHERE terminal_id=? AND position_ticket=? AND lease_version=? AND owner_state='RELEASED'",
                (identifier, batch_id, channel, actor_id, epoch, LS_RESERVED, new_v, now,
                 terminal_id, ticket, int(row["lease_version"])))
            if cur.rowcount != 1:
                raise ConflictDenied("reacquire lost race")
            return Grant(lease_version=new_v, max_grant_seq=int(row["max_grant_seq"]))
        # 活动租约：同 owner 同 batch 幂等返回；否则冲突跳过该 ticket（不整批回滚）
        if (row["owner_instance_id"] == actor_id and row["batch_id"] == batch_id
                and state in ACTIVE_LEASE_STATES):
            return Grant(lease_version=int(row["lease_version"]),
                         max_grant_seq=int(row["max_grant_seq"]), idempotent=True)
        raise ConflictDenied(
            f"ticket {ticket} owned by {row['owner_instance_id']}/{state}")

    def acquire_close_right(self, terminal_id, ticket, identifier, channel,
                            actor_id, epoch, batch_id) -> Grant:
        with self.db.tx() as cur:
            return self._acquire_close_right(
                cur, terminal_id, ticket, identifier, channel, actor_id, epoch, batch_id, self.clock())

    def verify_close_right(self, terminal_id, ticket, actor_id, epoch, lease_version) -> bool:
        row = self.db.query_one(
            "SELECT owner_instance_id, owner_epoch, lease_version, owner_state FROM position_close_leases "
            "WHERE terminal_id=? AND position_ticket=?", (terminal_id, ticket))
        if not row:
            raise StaleLeaseRejected("no lease")
        if (row["owner_instance_id"] != actor_id or int(row["owner_epoch"]) != int(epoch)
                or int(row["lease_version"]) != int(lease_version)
                or row["owner_state"] not in ACTIVE_LEASE_STATES):
            raise StaleLeaseRejected("lease mismatch")
        return True

    # ---- advance / commit（三阶段条件推进）

    def _advance_owner(self, cur, batch_id, terminal_id, ticket,
                       from_state, to_state, expected_version) -> None:
        cur.execute(
            "UPDATE position_close_leases SET owner_state=? "
            "WHERE terminal_id=? AND position_ticket=? AND batch_id=? "
            "AND owner_state=? AND lease_version=?",
            (to_state, terminal_id, ticket, batch_id, from_state, expected_version))
        if cur.rowcount != 1:
            raise StaleLeaseRejected(
                f"advance {from_state}->{to_state} lost (ticket={ticket})")
        cur.execute(
            "UPDATE batch_close_tickets SET owner_state=?, updated_at_ms=? "
            "WHERE batch_id=? AND terminal_id=? AND position_ticket=? AND lease_version=?",
            (to_state, self.clock(), batch_id, terminal_id, ticket, expected_version))

    def advance_owner(self, batch_id, terminal_id, ticket, from_state, to_state, expected_version) -> None:
        with self.db.tx() as cur:
            self._advance_owner(cur, batch_id, terminal_id, ticket, from_state, to_state, expected_version)

    def commit_ownership(self, batch_id, terminal_id, ticket, ea_epoch, lease_version) -> int:
        """PREPARED→OWNERSHIP_COMMITTED，不可回退；与 grant_seq 分配同一事务（§5.4）。"""
        with self.db.tx() as cur:
            self._advance_owner(cur, batch_id, terminal_id, ticket,
                                LS_PREPARED, LS_OWNERSHIP_COMMITTED, lease_version)
            seq = self._next_grant_seq(cur, terminal_id)
            now = self.clock()
            cur.execute(
                "UPDATE position_close_leases SET owner_epoch=?, max_grant_seq=? "
                "WHERE terminal_id=? AND position_ticket=? AND batch_id=? AND lease_version=?",
                (ea_epoch, seq, terminal_id, ticket, batch_id, lease_version))
            cur.execute(
                "UPDATE batch_close_tickets SET grant_seq=?, ownership_committed_ms=?, updated_at_ms=? "
                "WHERE batch_id=? AND terminal_id=? AND position_ticket=? AND lease_version=?",
                (seq, now, now, batch_id, terminal_id, ticket, lease_version))
            return seq

    def release_close_right(self, terminal_id, ticket, expected_version, batch_id=None) -> None:
        """条件释放：置 RELEASED 保留行、版本不动；仅 commit 前有效。"""
        with self.db.tx() as cur:
            sql = ("UPDATE position_close_leases SET owner_state=?, released_at_ms=? "
                   "WHERE terminal_id=? AND position_ticket=? AND lease_version=? "
                   "AND owner_state IN ('RESERVED','HANDED_OFF','PREPARED')")
            params = [LS_RELEASED, self.clock(), terminal_id, ticket, expected_version]
            if batch_id is not None:
                sql += " AND batch_id=?"
                params.append(batch_id)
            cur.execute(sql, params)
            if cur.rowcount != 1:
                raise StaleLeaseRejected("release lost (not in pre-commit state)")

    # ---- GRANT 六元 + 围栏（P0-2 / P0-3）

    def _verify_grant(self, cur, terminal_id, ticket, identifier, batch_id,
                      lease_version, grant_seq, emergency_epoch) -> None:
        lease = cur.execute(
            "SELECT * FROM position_close_leases WHERE terminal_id=? AND position_ticket=?",
            (terminal_id, ticket)).fetchone()
        if not lease:
            raise StaleLeaseRejected("no lease for grant")
        if (int(lease["position_identifier"]) != int(identifier)
                or lease["batch_id"] != batch_id
                or int(lease["lease_version"]) != int(lease_version)
                or int(lease["max_grant_seq"]) != int(grant_seq)
                or lease["owner_state"] not in (LS_OWNERSHIP_COMMITTED, LS_EXECUTE_GRANTED)):
            raise StaleLeaseRejected("six-tuple mismatch")
        # GPT 第十轮 B：所有 GRANT/授权入口经此校验，CMD8 拒绝过的批次永久 fail-closed。
        self._assert_batch_not_rejected(cur, batch_id)
        fence = self._read_fence(cur, terminal_id)
        if (fence is None or fence["emergency_state"] != FENCE_NORMAL
                or int(fence["emergency_epoch"]) != int(emergency_epoch)):
            raise FenceRejected("fence not NORMAL or epoch mismatch")
        bt = cur.execute(
            "SELECT grant_state FROM batch_close_tickets "
            "WHERE batch_id=? AND terminal_id=? AND position_ticket=? AND lease_version=? AND grant_seq=?",
            (batch_id, terminal_id, ticket, lease_version, grant_seq)).fetchone()
        if not bt or bt["grant_state"] != GS_EXECUTE_GRANTED:
            raise FenceRejected("grant_state != EXECUTE_GRANTED")

    def verify_grant(self, terminal_id, ticket, identifier, batch_id,
                     lease_version, grant_seq, emergency_epoch) -> bool:
        with self.db.tx() as cur:
            self._verify_grant(cur, terminal_id, ticket, identifier, batch_id,
                               lease_version, grant_seq, emergency_epoch)
            return True

    def mark_grant_issued(self, batch_id, terminal_id, ticket, grant_seq, emergency_epoch):
        """OWNERSHIP_COMMITTED→EXECUTE_GRANTED：写 grant_state + 围栏代次。"""
        with self.db.tx() as cur:
            cur.execute(
                "UPDATE batch_close_tickets SET grant_state=?, grant_seq=?, emergency_epoch=?, grant_issued_ms=?, "
                "updated_at_ms=? WHERE batch_id=? AND terminal_id=? AND position_ticket=? "
                "AND grant_state='NONE' AND grant_seq=?",
                (GS_EXECUTE_GRANTED, grant_seq, emergency_epoch, self.clock(), self.clock(),
                 batch_id, terminal_id, ticket, grant_seq))
            if cur.rowcount != 1:
                raise StaleLeaseRejected("mark_grant_issued lost")
            self._advance_owner(cur, batch_id, terminal_id, ticket,
                                LS_OWNERSHIP_COMMITTED, LS_EXECUTE_GRANTED,
                                self._lease_version(cur, terminal_id, ticket))

    @staticmethod
    def _lease_version(cur, terminal_id, ticket) -> int:
        row = cur.execute(
            "SELECT lease_version FROM position_close_leases WHERE terminal_id=? AND position_ticket=?",
            (terminal_id, ticket)).fetchone()
        return int(row["lease_version"])

    def regrant_if_needed(self, batch_id, terminal_id, ticket, grant_seq) -> str:
        """GRANT 幂等恢复：已 EXECUTE_GRANTED 则 noop；否则不新建 client_intent_id。"""
        row = self.db.query_one(
            "SELECT grant_state FROM batch_close_tickets "
            "WHERE batch_id=? AND terminal_id=? AND position_ticket=? AND grant_seq=?",
            (batch_id, terminal_id, ticket, grant_seq))
        if not row:
            raise StaleLeaseRejected("no matching grant_seq")
        return "ALREADY_GRANTED" if row["grant_state"] == GS_EXECUTE_GRANTED else "NEED_REISSUE_SAME_SEQ"

    # ---- 两步提交边界（P0-A / P0-A3）

    def create_submit_intent(self, batch_id, terminal_id, ticket, client_intent_id,
                             grant_seq, lease_version, grant_epoch, identifier) -> None:
        """SUBMIT_INTENT：单事务校验 NORMAL/epoch/六元/GRANT 后写 intent(call_attempted=0)。
        只登记意图，不授权调用。"""
        with self.db.tx() as cur:
            self._verify_grant(cur, terminal_id, ticket, identifier, batch_id,
                               lease_version, grant_seq, grant_epoch)
            now = self.clock()
            cur.execute(
                "INSERT INTO batch_close_submit_intents"
                "(batch_id, terminal_id, position_ticket, client_intent_id, grant_seq, lease_version, "
                " emergency_epoch, intent_state, call_attempted, created_at_ms) "
                "VALUES(?,?,?,?,?,?,?,?,0,?)",
                (batch_id, terminal_id, ticket, client_intent_id, grant_seq, lease_version,
                 grant_epoch, IS_COMMITTED, now))
            cur.execute(
                "UPDATE batch_close_tickets SET submit_state=?, client_intent_id=?, submit_intent_ms=?, "
                "updated_at_ms=? WHERE batch_id=? AND terminal_id=? AND position_ticket=? AND lease_version=?",
                (SS_SUBMIT_INTENT, client_intent_id, now, now, batch_id, terminal_id, ticket, lease_version))
            # 六元第二道：GRANT 的 emergency_epoch 必须与 intent 写入的一致
            g = cur.execute(
                "SELECT emergency_epoch FROM batch_close_tickets "
                "WHERE batch_id=? AND terminal_id=? AND position_ticket=?",
                (batch_id, terminal_id, ticket)).fetchone()
            if int(g["emergency_epoch"]) != int(grant_epoch):
                raise FenceRejected("grant epoch drift at intent")

    def mark_intent_call_attempted(self, batch_id, terminal_id, ticket, client_intent_id,
                                   grant_seq, grant_emergency_epoch, identifier, lease_version) -> None:
        """CALL_AUTHORIZED：与 EMERGENCY 同一 BEGIN IMMEDIATE 串行竞争；重校验全部条件，
        条件更新 call_attempted 0→1。第二次更新必失败（rowcount=0）。"""
        with self.db.tx() as cur:
            self._verify_grant(cur, terminal_id, ticket, identifier, batch_id,
                               lease_version, grant_seq, grant_emergency_epoch)
            fence = self._read_fence(cur, terminal_id)
            if fence["emergency_state"] != FENCE_NORMAL or int(fence["emergency_epoch"]) != int(grant_emergency_epoch):
                raise FenceRejected("fence advanced before call authorization")
            intent = cur.execute(
                "SELECT * FROM batch_close_submit_intents "
                "WHERE batch_id=? AND terminal_id=? AND position_ticket=? AND client_intent_id=?",
                (batch_id, terminal_id, ticket, client_intent_id)).fetchone()
            if not intent:
                raise CallAttemptRejected("no intent")
            if (intent["intent_state"] != IS_COMMITTED
                    or int(intent["call_attempted"]) != 0
                    or int(intent["grant_seq"]) != int(grant_seq)
                    or int(intent["emergency_epoch"]) != int(grant_emergency_epoch)
                    or int(intent["lease_version"]) != int(lease_version)):
                raise CallAttemptRejected("intent state/epoch/六元 mismatch")
            now = self.clock()
            # 条件更新：WHERE call_attempted=0，先提交者赢
            cur.execute(
                "UPDATE batch_close_submit_intents SET call_attempted=1, intent_state=?, call_authorized_at_ms=? "
                "WHERE batch_id=? AND terminal_id=? AND position_ticket=? AND client_intent_id=? "
                "AND call_attempted=0",
                (IS_CALL_AUTHORIZED, now, batch_id, terminal_id, ticket, client_intent_id))
            if cur.rowcount != 1:
                raise CallAttemptRejected("call attempt already consumed (一次调用权)")
            cur.execute(
                "UPDATE batch_close_tickets SET submit_state=?, updated_at_ms=? "
                "WHERE batch_id=? AND terminal_id=? AND position_ticket=? AND lease_version=?",
                (SS_CALL_AUTHORIZED, now, batch_id, terminal_id, ticket, lease_version))

    def mark_intents_call_attempted_batch(self, batch_id, terminal_id, items, hook=None) -> int:
        """GPT P0-1：批次级原子调用授权（整批全成功或整批回滚）。

        一个 BEGIN IMMEDIATE 内逐张：六元+GRANT+fence NORMAL+epoch 校验、intent 状态校验、
        call_attempted 0->1 条件更新；全部 rowcount=1 才提交，任一张失败整批回滚。
        EMERGENCY 与本方法争用同一个 db.tx()（RLock+BEGIN IMMEDIATE），先提交者赢。

        items: [{ticket, client_intent_id, grant_seq, emergency_epoch, identifier, lease_version}, ...]
        hook(cur, index): 仅测试注入用——在第 index 张更新前调用，可在同一事务内模拟
                          中途 EMERGENCY（用于验证 30 张全部回滚）。生产不传。
        返回：更新的 ticket 数（== len(items) 才提交）。
        """
        if not items:
            raise CallAttemptRejected("empty batch")
        with self.db.tx() as cur:
            # GPT 第十轮 B：批次级 CMD8 拒绝栅栏在授权事务最早入口检查一次。
            self._assert_batch_not_rejected(cur, batch_id)
            # 终端级 fence 先校验一次；每张 _verify_grant 内还会再读（hook 注入后逐张重校验）
            fence0 = self._read_fence(cur, terminal_id)
            if (fence0 is None or fence0["emergency_state"] != FENCE_NORMAL):
                raise FenceRejected("fence not NORMAL at batch authorize")
            total = 0
            now = self.clock()
            for idx, it in enumerate(items):
                ticket = int(it["ticket"])
                cid = it["client_intent_id"]
                gseq = int(it["grant_seq"])
                epoch = int(it["emergency_epoch"])
                ident = int(it["identifier"])
                lv = int(it["lease_version"])
                # 每张都完整重校验（含 fence），保证 hook 中途注入能被下一张检测到
                self._verify_grant(cur, terminal_id, ticket, ident, batch_id, lv, gseq, epoch)
                fence = self._read_fence(cur, terminal_id)
                if (fence is None or fence["emergency_state"] != FENCE_NORMAL
                        or int(fence["emergency_epoch"]) != epoch):
                    raise FenceRejected(f"fence advanced before batch call authorization (ticket={ticket})")
                intent = cur.execute(
                    "SELECT * FROM batch_close_submit_intents "
                    "WHERE batch_id=? AND terminal_id=? AND position_ticket=? AND client_intent_id=?",
                    (batch_id, terminal_id, ticket, cid)).fetchone()
                if not intent:
                    raise CallAttemptRejected(f"no intent for ticket={ticket}")
                if (intent["intent_state"] != IS_COMMITTED
                        or int(intent["call_attempted"]) != 0
                        or int(intent["grant_seq"]) != gseq
                        or int(intent["emergency_epoch"]) != epoch
                        or int(intent["lease_version"]) != lv):
                    raise CallAttemptRejected(f"intent state/epoch/六元 mismatch ticket={ticket}")
                # 测试钩子：在第 idx 张更新前注入（如第 11 张时升级 fence）
                if hook is not None:
                    hook(cur, idx)
                cur.execute(
                    "UPDATE batch_close_submit_intents SET call_attempted=1, intent_state=?, call_authorized_at_ms=? "
                    "WHERE batch_id=? AND terminal_id=? AND position_ticket=? AND client_intent_id=? "
                    "AND call_attempted=0",
                    (IS_CALL_AUTHORIZED, self.clock(), batch_id, terminal_id, ticket, cid))
                if cur.rowcount != 1:
                    raise CallAttemptRejected(f"call attempt already consumed ticket={ticket}")
                cur.execute(
                    "UPDATE batch_close_tickets SET submit_state=?, updated_at_ms=? "
                    "WHERE batch_id=? AND terminal_id=? AND position_ticket=? AND lease_version=?",
                    (SS_CALL_AUTHORIZED, self.clock(), batch_id, terminal_id, ticket, lv))
                total += 1
            if total != len(items):
                raise CallAttemptRejected(f"batch authorized {total} != {len(items)}")
            return total

    def assert_call_authorized(self, batch_id, terminal_id, ticket, client_intent_id) -> bool:
        """EA 下单前的最后一道：只有 call_attempted=1 才返回 True。"""
        row = self.db.query_one(
            "SELECT call_attempted, intent_state FROM batch_close_submit_intents "
            "WHERE batch_id=? AND terminal_id=? AND position_ticket=? AND client_intent_id=?",
            (batch_id, terminal_id, ticket, client_intent_id))
        return bool(row and int(row["call_attempted"]) == 1 and row["intent_state"] == IS_CALL_AUTHORIZED)

    def record_terminal_result(self, client_intent_id, terminal_request_id, order_ticket, retcode,
                               terminal_id=None, batch_id=None) -> None:
        """从 MqlTradeResult.request_id 落 terminal_request_id 与映射（P0-A1）。"""
        conflict = None  # PR-1B：冲突在事务提交后单独写 CONFLICT + 抛错，避免被回滚
        with self.db.tx() as cur:
            if terminal_id is None or batch_id is None:
                row = cur.execute(
                    "SELECT terminal_id, batch_id FROM batch_close_submit_intents WHERE client_intent_id=?",
                    (client_intent_id,)).fetchone()
                if not row:
                    raise CallAttemptRejected("intent not found for result")
                terminal_id, batch_id = row["terminal_id"], row["batch_id"]
            now = self.clock()
            # R1 幂等：同一 (terminal_id, client_intent_id) 重复上报只保留一条映射。
            # 已存在时核对 terminal_request_id 一致（不一致说明身份串线，fail-closed），
            # 一致则跳过 INSERT，仅刷新状态——绝不因重复 ACK 触发 UNIQUE 违约。
            existing = cur.execute(
                "SELECT terminal_request_id FROM intent_terminal_result_map "
                "WHERE terminal_id=? AND client_intent_id=?",
                (terminal_id, client_intent_id)).fetchone()
            should_update = True
            if existing is None:
                cur.execute(
                    "INSERT INTO intent_terminal_result_map"
                    "(terminal_id, client_intent_id, terminal_request_id, order_ticket, created_at_ms) "
                    "VALUES(?,?,?,?,?)",
                    (terminal_id, client_intent_id, terminal_request_id, order_ticket, now))
            elif int(existing["terminal_request_id"]) != int(terminal_request_id):
                # PR-1B：冲突只记录，不覆盖原始映射。CONFLICT 标记与 raise 必须在
                # 本事务正常提交之后进行——在 with 内 raise 会回滚本事务，标记丢失。
                conflict = (int(existing["terminal_request_id"]), int(terminal_request_id))
                should_update = False
            if should_update:
                cur.execute(
                    "UPDATE batch_close_submit_intents SET intent_state=?, submitted_ms=?, submit_retcode=? "
                    "WHERE batch_id=? AND terminal_id=? AND client_intent_id=? AND call_attempted=1",
                    (IS_SUBMITTED, now, retcode, batch_id, terminal_id, client_intent_id))
                cur.execute(
                    "UPDATE batch_close_tickets SET submit_state=?, submitted_ms=?, updated_at_ms=? "
                    "WHERE batch_id=? AND terminal_id=? AND client_intent_id=?",
                    (SS_LOCAL_SUBMITTED, now, now, batch_id, terminal_id, client_intent_id))

        if conflict is not None:
            # 事务已提交（原映射未动）。单独写 CONFLICT 标记 + 审计文件后 fail-closed。
            import json as _json
            try:
                with self.db.tx() as cur2:
                    cur2.execute(
                        "UPDATE batch_close_submit_intents SET intent_state=? "
                        "WHERE batch_id=? AND terminal_id=? AND client_intent_id=?",
                        (IS_CONFLICT, batch_id, terminal_id, client_intent_id))
                audit = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                     "f3_intent_conflict_audit.jsonl")
                with open(audit, "a", encoding="utf-8") as fh:
                    fh.write(_json.dumps({
                        "ts_ms": now, "batch_id": batch_id, "terminal_id": terminal_id,
                        "client_intent_id": client_intent_id,
                        "original_request_id": conflict[0],
                        "conflicting_request_id": conflict[1],
                        "action": "intent_marked_CONFLICT_no_lease_release",
                    }, ensure_ascii=False) + "\n")
            except Exception:
                pass  # 留痕失败不改变 fail-closed 结论
            raise CallAttemptRejected(
                f"terminal_request_id conflict for {client_intent_id}: "
                f"{conflict[0]} != {conflict[1]} "
                f"(intent marked CONFLICT, no lease release)")

    def restore_submit_intent(self, batch_id, terminal_id, ticket):
        """EA/worker 重启查原 client_intent_id/映射，只做对账、不自动重发。"""
        return self.db.query_one(
            "SELECT client_intent_id, call_attempted, intent_state FROM batch_close_submit_intents "
            "WHERE batch_id=? AND terminal_id=? AND position_ticket=?",
            (batch_id, terminal_id, ticket))

    # ---- PR-1D：EXECUTE_INTENT_PREPARED 哨兵（发 CMD 前持久化）
    def _ensure_execute_prepared_table(self):
        """PR-1D：哨兵表可能不存在于旧库（生产 DB 由 app.database.db 建表）。
        用 CREATE TABLE IF NOT EXISTS 惰性建表, 使两类 Database 都能用同一套哨兵逻辑。"""
        with self.db.tx() as cur:
            cur.execute(
                "CREATE TABLE IF NOT EXISTS f3_execute_prepared ("
                "batch_id TEXT NOT NULL, terminal_id TEXT NOT NULL, "
                "position_ticket INTEGER NOT NULL, client_intent_id TEXT NOT NULL, "
                "prepared_at_ms INTEGER NOT NULL, "
                "PRIMARY KEY (batch_id, terminal_id, position_ticket))")

    def mark_execute_prepared(self, batch_id, terminal_id, items):
        """发 CMD 前批量落"执行意图已准备"哨兵（幂等）。items: [{position_ticket, client_intent_id}]。
        必须在同一个已提交事务里完成, 之后才允许发 CMD——这样崩溃恢复时能证明"命令可能已发出"。"""
        self._ensure_execute_prepared_table()
        now = self.clock()
        with self.db.tx() as cur:
            for it in items:
                cur.execute(
                    "INSERT OR IGNORE INTO f3_execute_prepared "
                    "(batch_id, terminal_id, position_ticket, client_intent_id, prepared_at_ms) "
                    "VALUES (?,?,?,?,?)",
                    (batch_id, terminal_id, int(it["position_ticket"]),
                     str(it.get("client_intent_id", "")), now))

    def has_execute_prepared(self, batch_id, terminal_id=None):
        """该批是否存在发 CMD 前哨兵——存在即"可能已发出", 恢复时只读对账。
        表不存在 = 该库从未走过 PR-1D 执行路径 → 无哨兵, 返回 False（惰性建表后再查）。"""
        self._ensure_execute_prepared_table()
        if terminal_id:
            row = self.db.query_one(
                "SELECT 1 FROM f3_execute_prepared WHERE batch_id=? AND terminal_id=? LIMIT 1",
                (batch_id, terminal_id))
        else:
            row = self.db.query_one(
                "SELECT 1 FROM f3_execute_prepared WHERE batch_id=? LIMIT 1", (batch_id,))
        return row is not None

    def list_inflight_intents(self, terminal_id):
        return self.db.query(
            "SELECT * FROM batch_close_submit_intents WHERE terminal_id=? AND call_attempted=1 "
            "AND intent_state IN ('COMMITTED','CALL_AUTHORIZED')", (terminal_id,))

    # ---- 成交证据与外部成交（P1-1/P1-2）

    def upsert_close_deal(self, batch_id, terminal_id, identifier, ticket, client_intent_id,
                          terminal_request_id, order_ticket, deal_ticket, deal_time_msc,
                          deal_entry, deal_type, deal_volume, deal_volume_units,
                          deal_position_id, lease_version, attribution_source="ONTRADE") -> str:
        """成交证据幂等入库（UNIQUE(terminal_id,deal_ticket) 去重：重复只更新不插入）。"""
        with self.db.tx() as cur:
            exists = cur.execute(
                "SELECT 1 FROM batch_close_deals WHERE terminal_id=? AND deal_ticket=?",
                (terminal_id, deal_ticket)).fetchone()
            now = self.clock()
            if exists:
                cur.execute(
                    "UPDATE batch_close_deals SET attribution_source=?, created_at_ms=? "
                    "WHERE terminal_id=? AND deal_ticket=? AND batch_id=?",
                    (attribution_source, now, terminal_id, deal_ticket, batch_id))
                return "UPDATED"
            cur.execute(
                "INSERT INTO batch_close_deals"
                "(batch_id, terminal_id, position_identifier, position_ticket, client_intent_id, "
                " terminal_request_id, order_ticket, deal_ticket, deal_time_msc, deal_entry, deal_type, "
                " deal_volume, deal_volume_units, deal_position_id, lease_version, attribution_source, "
                " created_at_ms) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (batch_id, terminal_id, identifier, ticket, client_intent_id, terminal_request_id,
                 order_ticket, deal_ticket, deal_time_msc, deal_entry, deal_type, deal_volume,
                 deal_volume_units, deal_position_id, lease_version, attribution_source, now))
            return "INSERTED"

    def upsert_external_close_event(self, terminal_id, identifier, ticket, source,
                                    deal_ticket, deal_volume_units, observed_at,
                                    correlation_status="VERIFIED", external_request_id=None,
                                    order_ticket=None) -> str:
        """外部成交独立落库；同一 (terminal_id,deal_ticket) 重复发现 UPDATE 原行。"""
        with self.db.tx() as cur:
            if deal_ticket is not None:
                exists = cur.execute(
                    "SELECT id FROM external_close_events WHERE terminal_id=? AND deal_ticket=?",
                    (terminal_id, deal_ticket)).fetchone()
                if exists:
                    cur.execute(
                        "UPDATE external_close_events SET correlation_status=?, observed_at=? WHERE id=?",
                        (correlation_status, observed_at, exists["id"]))
                    return "UPDATED"
            cur.execute(
                "INSERT INTO external_close_events"
                "(terminal_id, position_identifier, position_ticket, source, external_request_id, "
                " order_ticket, deal_ticket, deal_volume_units, observed_at, correlation_status) "
                "VALUES(?,?,?,?,?,?,?,?,?,?)",
                (terminal_id, identifier, ticket, source, external_request_id, order_ticket,
                 deal_ticket, deal_volume_units, observed_at, correlation_status))
            return "INSERTED"

    def release_reconciled(self, terminal_id, ticket, batch_id, lease_version,
                           identifier=None) -> None:
        """F4 核销后的精确释放（R6）。

        与 release_close_right（仅 commit 前 RESERVED/HANDED_OFF/PREPARED）不同，
        本方法用于已 GRANT/SUBMITTED 的票在 **真实成交核销完成后** 释放，前置
        状态必须是 SUBMITTED 或 EXECUTE_GRANTED，且 batch_id + lease_version
        + identifier（提供时）全部精确匹配。乐观锁：任一不符抛 StaleLeaseRejected，
        绝不降级为宽松 UPDATE，防止历史租约/票号复用被误释放。
        """
        with self.db.tx() as cur:
            sql = ("UPDATE position_close_leases SET owner_state=?, released_at_ms=? "
                   "WHERE terminal_id=? AND position_ticket=? AND batch_id=? "
                   "AND lease_version=? AND owner_state IN (?,?)")
            params = [LS_RELEASED, self.clock(), terminal_id, ticket, batch_id,
                      lease_version, LS_SUBMITTED, LS_EXECUTE_GRANTED]
            if identifier is not None:
                sql += " AND position_identifier=?"
                params.append(identifier)
            cur.execute(sql, params)
            if cur.rowcount != 1:
                raise StaleLeaseRejected(
                    f"release_reconciled lost (ticket={ticket}, batch={batch_id}, "
                    f"lv={lease_version})")

    def list_active_leases(self, terminal_id):
        return self.db.query(
            "SELECT * FROM position_close_leases WHERE terminal_id=? AND owner_state<>'RELEASED'",
            (terminal_id,))

    def list_batch_tickets(self, batch_id, state=None):
        if state:
            return self.db.query(
                "SELECT * FROM batch_close_tickets WHERE batch_id=? AND owner_state=?", (batch_id, state))
        return self.db.query("SELECT * FROM batch_close_tickets WHERE batch_id=?", (batch_id,))

    # ---- P1-7 高权限重新授权（§5.4 三阶段）

    def insert_reauthorization_decision(self, decision_id, old_batch_id, old_client_intent_id,
                                        terminal_id, position_ticket, position_identifier,
                                        expected_old_owner_instance_id, expected_old_owner_epoch,
                                        expected_old_owner_state, expected_old_lease_version,
                                        expected_old_grant_seq, snapshot_id, snapshot_observed_at_ms,
                                        snapshot_ticket, snapshot_identifier, snapshot_direction,
                                        snapshot_volume_units, snapshot_hash, evidence_summary,
                                        evidence_hash, requested_by, reason=None):
        """阶段一：不可变申请事实表，INSERT 后不可 UPDATE/DELETE（触发器强制）。快照在事务外从终端采集。"""
        with self.db.tx() as cur:
            cur.execute(
                "INSERT INTO close_reauthorization_decisions"
                "(decision_id, old_batch_id, old_client_intent_id, terminal_id, position_ticket, "
                " position_identifier, expected_old_owner_instance_id, expected_old_owner_epoch, "
                " expected_old_owner_state, expected_old_lease_version, expected_old_grant_seq, "
                " snapshot_id, snapshot_observed_at_ms, snapshot_ticket, snapshot_identifier, "
                " snapshot_direction, snapshot_volume_units, snapshot_hash, evidence_summary, "
                " evidence_hash, requested_by, reason, created_at_ms) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (decision_id, old_batch_id, old_client_intent_id, terminal_id, position_ticket,
                 position_identifier, expected_old_owner_instance_id, expected_old_owner_epoch,
                 expected_old_owner_state, expected_old_lease_version, expected_old_grant_seq,
                 snapshot_id, snapshot_observed_at_ms, snapshot_ticket, snapshot_identifier,
                 snapshot_direction, snapshot_volume_units, snapshot_hash, evidence_summary,
                 evidence_hash, requested_by, reason, self.clock()))

    def _insert_decision_event(self, c, decision_id, event_type, actor_id, evidence_hash,
                               reason=None, new_batch_id=None):
        """事务内的纯 INSERT；UNIQUE(decision_id,event_type) 保证同类事件最多一条。"""
        c.execute(
            "INSERT INTO close_reauthorization_decision_events"
            "(event_id, decision_id, event_type, actor_id, event_at_ms, evidence_hash, reason, new_batch_id) "
            "VALUES(?,?,?,?,?,?,?,?)",
            (new_uuid_local(), decision_id, event_type, actor_id, self.clock(), evidence_hash,
             reason, new_batch_id))

    def append_decision_event(self, decision_id, event_type, actor_id, evidence_hash,
                              reason=None, new_batch_id=None, cur=None):
        """审批/拒绝/执行只追加。cur 给定时在其事务内执行，否则自开事务（异常自动回滚）。"""
        if cur is not None:
            self._insert_decision_event(cur, decision_id, event_type, actor_id,
                                        evidence_hash, reason, new_batch_id)
        else:
            with self.db.tx() as c:
                self._insert_decision_event(c, decision_id, event_type, actor_id,
                                            evidence_hash, reason, new_batch_id)

    @staticmethod
    def _sha256_hex(*parts) -> str:
        h = hashlib.sha256()
        for p in parts:
            h.update(str(p).encode("utf-8"))
            h.update(b"|")
        return h.hexdigest()

    def reauthorize_after_high_privilege(self, decision_id, expected_emergency_epoch,
                                         new_batch_id, new_owner_instance_id,
                                         new_owner_epoch, max_snapshot_age_ms=5000,
                                         now=None):
        """阶段二：唯一一次重授权，全部 DB 变更在单个 BEGIN IMMEDIATE 内（F0 §5.4）。

        步骤：核验 APPROVED→从不可变申请读取全部旧值→与实时租约逐项比对→围栏/快照核验
        →受控 RELEASED→复用同一行 lease_version+1→next_grant_seq→建新 batch/tickets
        →追加租约事件与 EXECUTED 裁决事件。任一条件更新失败整体 ROLLBACK。
        返回 new_grant_seq；失败抛 ReauthorizationRejected 族异常。
        """
        now = now if now is not None else self.clock()
        with self.db.tx() as cur:
            d = cur.execute(
                "SELECT * FROM close_reauthorization_decisions WHERE decision_id=?", (decision_id,)).fetchone()
            if not d:
                raise ReauthorizationRejected("no immutable decision record")

            # 最新有效裁决必须是 APPROVED；不得已有 EXECUTED 或 REJECTED
            events = cur.execute(
                "SELECT event_type FROM close_reauthorization_decision_events WHERE decision_id=? ORDER BY event_seq",
                (decision_id,)).fetchall()
            types = [e["event_type"] for e in events]
            if not types or types[-1] != EV_APPROVED:
                raise ReauthorizationRejected("latest decision event is not APPROVED")
            if EV_EXECUTED in types or EV_REJECTED in types:
                raise ReauthorizationRejected("decision already EXECUTED or REJECTED")

            # 旧 batch/ticket/intent 必须存在；原调用从未发生；无在途未归因
            bt = cur.execute(
                "SELECT * FROM batch_close_tickets WHERE batch_id=? AND terminal_id=? AND position_ticket=?",
                (d["old_batch_id"], d["terminal_id"], d["position_ticket"])).fetchone()
            if not bt:
                raise ReauthorizationRejected("old batch ticket missing")
            intent = cur.execute(
                "SELECT * FROM batch_close_submit_intents WHERE batch_id=? AND terminal_id=? "
                "AND position_ticket=? AND client_intent_id=?",
                (d["old_batch_id"], d["terminal_id"], d["position_ticket"], d["old_client_intent_id"])).fetchone()
            # verify_original_call_never_happened：有终端结果映射或有成交证据 → 原调用已发生，拒绝
            tm = cur.execute(
                "SELECT 1 FROM intent_terminal_result_map WHERE terminal_id=? AND client_intent_id=?",
                (d["terminal_id"], d["old_client_intent_id"])).fetchone()
            deal = cur.execute(
                "SELECT 1 FROM batch_close_deals WHERE client_intent_id=?", (d["old_client_intent_id"],)).fetchone()
            if tm or deal:
                raise ReauthorizationRejected("original call evidence exists — cannot reauthorize")
            # assert_no_inflight_or_unattributed：intent 存在且已授权调用 → 在途，拒绝
            if intent and int(intent["call_attempted"]) == 1:
                raise ReauthorizationRejected("inflight or unattributed — cannot reauthorize")

            # 实时租约与不可变申请逐项比对
            lease = cur.execute(
                "SELECT * FROM position_close_leases WHERE terminal_id=? AND position_ticket=?",
                (d["terminal_id"], d["position_ticket"])).fetchone()
            if not lease:
                raise ReauthorizationRejected("lease missing")
            if not (lease["batch_id"] == d["old_batch_id"]
                    and lease["owner_instance_id"] == d["expected_old_owner_instance_id"]
                    and int(lease["owner_epoch"]) == int(d["expected_old_owner_epoch"])
                    and lease["owner_state"] == d["expected_old_owner_state"]
                    and int(lease["lease_version"]) == int(d["expected_old_lease_version"])
                    and int(lease["max_grant_seq"]) == int(d["expected_old_grant_seq"])):
                raise ReauthorizationRejected("lease no longer matches immutable decision")

            # 围栏核验
            fence = self._read_fence(cur, d["terminal_id"])
            if fence is None or fence["emergency_state"] != FENCE_NORMAL or int(fence["emergency_epoch"]) != int(expected_emergency_epoch):
                raise FenceRejected("emergency fence changed — old GRANT must not revive")

            # DB 只核验已存快照证据及字段时效（不是 MT5 实时锁）
            expect_hash = self._sha256_hex(d["snapshot_id"], d["snapshot_ticket"], d["snapshot_identifier"],
                                           d["snapshot_direction"], d["snapshot_volume_units"])
            if d["snapshot_hash"] != expect_hash:
                raise ReauthorizationRejected("snapshot hash mismatch")
            if now - int(d["snapshot_observed_at_ms"]) > max_snapshot_age_ms:
                raise ReauthorizationRejected("snapshot too old")
            if int(d["snapshot_ticket"]) != int(d["position_ticket"]) or int(d["snapshot_identifier"]) != int(d["position_identifier"]):
                raise ReauthorizationRejected("snapshot target mismatch")
            if not d["snapshot_direction"] or int(d["snapshot_volume_units"]) <= 0:
                raise ReauthorizationRejected("snapshot direction/volume invalid")

            # 受控 RELEASED（条件更新，带版本守卫）
            cur.execute(
                "UPDATE position_close_leases SET owner_state=?, released_at_ms=? "
                "WHERE terminal_id=? AND position_ticket=? AND batch_id=? AND owner_instance_id=? "
                "AND owner_state=? AND lease_version=? AND max_grant_seq=?",
                (LS_RELEASED, now, d["terminal_id"], d["position_ticket"], d["old_batch_id"],
                 d["expected_old_owner_instance_id"], d["expected_old_owner_state"],
                 d["expected_old_lease_version"], d["expected_old_grant_seq"]))
            if cur.rowcount != 1:
                raise ReauthorizationRejected("conditional RELEASED lost race")

            # 复用同一行重新 acquire，lease_version 恰好 +1（single row，PK 不变）
            new_lv = int(d["expected_old_lease_version"]) + 1
            cur.execute(
                "UPDATE position_close_leases SET batch_id=?, owner_instance_id=?, owner_epoch=?, "
                "owner_channel=?, owner_state=?, lease_version=?, acquired_at_ms=?, released_at_ms=NULL "
                "WHERE terminal_id=? AND position_ticket=? AND lease_version=? AND owner_state=?",
                (new_batch_id, new_owner_instance_id, new_owner_epoch, CH_EA_BATCH, LS_RESERVED,
                 new_lv, now, d["terminal_id"], d["position_ticket"],
                 d["expected_old_lease_version"], LS_RELEASED))
            if cur.rowcount != 1:
                raise ReauthorizationRejected("reacquire same row lost race")

            # 终端级新 grant_seq（事务内原子递增）
            new_seq = self._next_grant_seq(cur, d["terminal_id"])
            cur.execute(
                "UPDATE position_close_leases SET max_grant_seq=? WHERE terminal_id=? AND position_ticket=?",
                (new_seq, d["terminal_id"], d["position_ticket"]))

            # 建新 batch + ticket（新 batch_id → 新 intent 行，旧证据只追加保留）
            cur.execute(
                "INSERT INTO batch_close_orders"
                "(batch_id, source_id, master_login, source_epoch, trigger_event_key, direction, "
                " batch_state, created_at_ms) VALUES(?, 'REAUTH', 0, 'reauth', ?, 'ALL', ?, ?)",
                (new_batch_id, decision_id, BATCH_PREPARING, now))
            cur.execute(
                "INSERT INTO batch_close_tickets"
                "(batch_id, terminal_id, position_ticket, position_identifier, mapping_id, symbol, side, "
                " target_volume, volume_step, target_volume_units, baseline_remaining_units, "
                " grant_state, submit_state, owner_state, lease_version, grant_seq, updated_at_ms) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?, 'NONE','NONE',?,?,?,?)",
                (new_batch_id, d["terminal_id"], d["position_ticket"], d["position_identifier"],
                 bt["mapping_id"], bt["symbol"], bt["side"], bt["target_volume"], bt["volume_step"],
                 bt["target_volume_units"], bt["baseline_remaining_units"], LS_RESERVED, new_lv, new_seq, now))

            # 租约历史事件（只追加）
            cur.execute(
                "INSERT INTO position_close_lease_events"
                "(event_id, terminal_id, position_ticket, position_identifier, old_batch_id, new_batch_id, "
                " old_lease_version, new_lease_version, old_owner_instance_id, new_owner_instance_id, "
                " old_owner_epoch, new_owner_epoch, old_grant_seq, new_grant_seq, old_client_intent_id, "
                " decision_id, evidence_hash, event_type, created_at_ms) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (new_uuid_local(), d["terminal_id"], d["position_ticket"], d["position_identifier"],
                 d["old_batch_id"], new_batch_id, d["expected_old_lease_version"], new_lv,
                 d["expected_old_owner_instance_id"], new_owner_instance_id,
                 d["expected_old_owner_epoch"], new_owner_epoch, d["expected_old_grant_seq"],
                 new_seq, d["old_client_intent_id"], decision_id, d["evidence_hash"],
                 LEASE_EV_REAUTH, now))
            # EXECUTED 事件与新批次同事务写入；UNIQUE 防止同一 decision 重复执行
            self._insert_decision_event(cur, decision_id, EV_EXECUTED, "reauth-service",
                                        d["evidence_hash"], None, new_batch_id)
            return new_seq


def new_uuid_local() -> str:
    return str(uuid.uuid4())
