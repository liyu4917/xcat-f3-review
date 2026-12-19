"""XCAT-Cross 快车道事件协议.

设计原则:
  1. 事件 ID 用真实 MT5 deal ticket -> 天然幂等, 断线重发不会重复开单
  2. 事件即"动作", 不再传账户快照, 收到即可下单 (快车道核心)
  3. 每条消息带 seq, 接收端检测缺口 -> 暂停跟单 + 告警, 不猜
  4. 改 SLTP 没有 deal ticket, 用 sender 端单调递增的 mod_seq 做 ID

事件类型 (与 v18 app.core.constants.EventType 对齐):
  POSITION_OPEN        开仓
  POSITION_CLOSE_FULL  全平
  POSITION_MODIFY_SLTP 改止损止盈

消息信封 (JSON over WSS):
  {"v":1,"kind":"event"|"hello"|"heartbeat"|"ack"|"resync","seq":N,
   "token":"...","source_id":"...","ts_ms":...,"event":{...}}
"""
from __future__ import annotations

import hashlib
import hmac
import json
import re
import time
from typing import Any, Optional

PROTOCOL_VERSION = 1

# 只做基础动作; 挂单/部分平仓留给二期保真通道
KIND_EVENT = "event"
KIND_HELLO = "hello"
KIND_HEARTBEAT = "heartbeat"
KIND_ACK = "ack"
KIND_RESYNC = "resync"
KIND_SNAPSHOT = "snapshot"   # 低频主账号资金快照 (不占交易 seq, 不进 gap 检测)

EV_OPEN = "POSITION_OPEN"
EV_CLOSE = "POSITION_CLOSE_FULL"
EV_CLOSE_PARTIAL = "POSITION_CLOSE_PARTIAL"
EV_MODIFY = "POSITION_MODIFY_SLTP"
# P1 全平屏障：主账号受管仓位全部归零后 Sender 补发的一条控制事件。
# 携带 expected_count(本轮受管平仓数)/flat_epoch(轮次)，用于本地立即封批，
# 消除静默窗口等待。不是下单事件，bridge 不走 to_v18_event/copy_engine。
EV_MASTER_FLAT = "MASTER_FLAT"

EVENT_TYPES = {EV_OPEN, EV_CLOSE, EV_CLOSE_PARTIAL, EV_MODIFY, EV_MASTER_FLAT}


def now_ms() -> int:
    return int(time.time() * 1000)


def make_event_key(event_type: str, source_id: str, position_id: int,
                   seq: int, deal_ticket: int = 0) -> str:
    """生成幂等键.

    主键用 sender 端全局单调递增 seq (存共享内存, EA 重启不丢), 保证反转单
    一平一开两条事件也有各自唯一 ID。deal ticket 作审计字段随事件携带。
    """
    return f"{event_type.split('_')[-1]}:{source_id}:{position_id}:{seq}"


def sign_token(token: str, seq: int, ts_ms: int) -> str:
    """简单 HMAC 签名, 防止伪造/重放 (配合时间戳)."""
    msg = f"{seq}:{ts_ms}".encode("utf-8")
    return hmac.new(token.encode("utf-8"), msg, hashlib.sha256).hexdigest()


def verify_signature(token: str, seq: int, ts_ms: int, signature: str,
                     max_skew_ms: int = 30_000) -> bool:
    """校验签名 + 时间戳窗口, 防重放."""
    if abs(now_ms() - ts_ms) > max_skew_ms:
        return False
    expected = sign_token(token, seq, ts_ms)
    return hmac.compare_digest(expected, signature or "")


def envelope(kind: str, seq: int, source_id: str, token: str = "",
             event: Optional[dict] = None, payload: Optional[dict] = None,
             snapshot: Optional[dict] = None) -> dict:
    """构造消息信封. token 参与签名但不明文外泄到服务端日志之外."""
    ts = now_ms()
    env: dict[str, Any] = {
        "v": PROTOCOL_VERSION,
        "kind": kind,
        "seq": int(seq),
        "source_id": source_id,
        "ts_ms": ts,
    }
    if token:
        env["sig"] = sign_token(token, int(seq), ts)
    if event is not None:
        env["event"] = event
    if snapshot is not None:
        env["snapshot"] = snapshot
    if payload:
        env["data"] = payload
    return env


def dumps(env: dict) -> str:
    return json.dumps(env, ensure_ascii=False, separators=(",", ":"))


def loads(raw: str) -> Optional[dict]:
    try:
        obj = json.loads(raw)
    except (ValueError, TypeError):
        return None
    if not isinstance(obj, dict) or obj.get("v") != PROTOCOL_VERSION:
        return None
    if obj.get("kind") not in (KIND_EVENT, KIND_HELLO, KIND_HEARTBEAT,
                               KIND_ACK, KIND_RESYNC, KIND_SNAPSHOT):
        return None
    return obj


# ---- 事件字段校验 ----
REQUIRED_BY_TYPE = {
    EV_OPEN: ("event_key", "position_id", "symbol", "side", "volume", "price"),
    EV_CLOSE: ("event_key", "position_id"),
    EV_CLOSE_PARTIAL: ("event_key", "position_id", "volume", "volume_before"),
    EV_MODIFY: ("event_key", "position_id", "sl", "tp"),
    # 屏障复用 struct 字段：deal_ticket=expected_count, position_id=flat_epoch。
    # validate_event 通用尾部会校验 position_id 为整数(flat_epoch)，这里只需必填锚点。
    EV_MASTER_FLAT: ("event_key", "position_id"),
}


def validate_event(ev: dict) -> Optional[str]:
    """返回 None 表示合法, 否则返回错误原因字符串."""
    et = ev.get("type")
    if et not in EVENT_TYPES:
        return f"unsupported event type: {et}"
    for field in REQUIRED_BY_TYPE[et]:
        if field not in ev or ev[field] in (None, ""):
            return f"missing field: {field}"
    if et == EV_OPEN:
        if str(ev.get("side", "")).upper() not in ("BUY", "SELL"):
            return "side must be BUY or SELL"
        try:
            if float(ev.get("volume", 0)) <= 0:
                return "volume must be > 0"
        except (TypeError, ValueError):
            return "volume not numeric"
    try:
        int(ev["position_id"])
    except (TypeError, ValueError):
        return "position_id not integer"
    return None


def extract_master_login(source_id: str) -> Optional[int]:
    """从 EA 的 source_id 中提取真实账号数字.

    EA 默认 source_id 形如 "VPS_40000001" (VPS_<账号>). 远程 MASTER 无法用
    本地 MT5 做账号身份校验, 改由事件携带的 source_id 校验信号来源账号.
    提取不到数字时返回 None (自定义 source_id 场景, 交给调用方决定策略).
    """
    if not source_id:
        return None
    m = re.search(r"(\d{5,})", str(source_id))
    return int(m.group(1)) if m else None


def to_v18_event(ev: dict, master_login: int = 0) -> dict:
    """把 cross 事件翻译成 v18 copy_engine 可直接消费的 dict.

    v18 的 repository.insert_event / copy_engine._plan_single 依赖这些字段:
      type, event_key, master_login, symbol, position_id, order_id, deal_id,
      side, volume, price, sl, tp, payload, detected_at_ms
    平仓/改 SLTP 靠 position_id 查 mapping, 所以 position_id 必须原样保留.
    """
    out = {
        "type": ev["type"],
        "event_key": ev["event_key"],
        "master_login": int(ev.get("master_login") or master_login),
        "master_symbol": ev.get("symbol"),
        "symbol": ev.get("symbol"),
        "position_id": int(ev["position_id"]),
        "order_id": int(ev.get("order_id") or 0),
        "deal_id": int(ev.get("deal_id") or 0),
        "side": str(ev.get("side") or "BUY").upper(),
        "volume": float(ev.get("volume") or 0.0),
        "volume_before": float(ev.get("volume_before") or 0.0),
        "price": float(ev.get("price") or 0.0),
        "sl": float(ev.get("sl") or 0.0),
        "tp": float(ev.get("tp") or 0.0),
        "profit": float(ev.get("profit") or 0.0),
        "detected_at_ms": int(ev.get("created_at_ms") or now_ms()),
        "payload": ev.get("payload") or {},
    }
    out["payload"]["cross_source"] = ev.get("source_id", "")
    out["payload"]["cross_latency_ms"] = ev.get("latency_ms", 0)
    return out
