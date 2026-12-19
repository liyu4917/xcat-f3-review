"""XCAT-Cross VPS relay: 共享内存事件通知 -> WSS 推送.

性能设计:
  - WaitForSingleObject 阻塞等待 EA 的 SetEvent, 零轮询 (旧 sender 是 10ms 轮询)
  - 事件到达立即读环形缓冲, 组 JSON 推给所有已连接的 receiver
  - TLS (wss://) + token 鉴权, 一个信号源一个 token
  - 断线期间的事件保留在内存队列, 重连后按 seq 补发; 队列有上限防止无限增长

运行: python -m cross.relay --config relay.json
"""
from __future__ import annotations

import argparse
import asyncio
import ctypes
import json
import logging
import os
import signal
import ssl
import sys
import time
from collections import deque
from ctypes import wintypes
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from cross.protocol import (
    EV_CLOSE, EV_CLOSE_PARTIAL, EV_MASTER_FLAT, EV_MODIFY, EV_OPEN, KIND_ACK, KIND_EVENT,
    KIND_HEARTBEAT, KIND_HELLO, KIND_SNAPSHOT, dumps, envelope, loads, make_event_key, now_ms,
)

log = logging.getLogger("cross.relay")

MAP_NAME = "Global\\XCATCross_v1"
EVENT_NAME = "Global\\XCATCross_Event_v1"
SNAPSHOT_MAP_NAME = "Global\\XCATCross_Snapshot_v1"  # 独立低频资金快照区
MAX_SLOTS = 256
WAIT_TIMEOUT_MS = 1000
MAX_QUEUE = 2048
HEARTBEAT_SEC = 15


# ---------------- 共享内存结构 (必须与 MQL5 struct 对齐) ----------------
class XCHeader(ctypes.Structure):
    _fields_ = [
        ("seq", ctypes.c_double),
        ("write_pos", ctypes.c_double),
        ("master_balance", ctypes.c_double),
        ("master_equity", ctypes.c_double),
        ("count", ctypes.c_int),
        ("reserved", ctypes.c_int),
    ]


class XCEvent(ctypes.Structure):
    _fields_ = [
        ("seq", ctypes.c_double),
        ("event_type", ctypes.c_double),
        ("deal_ticket", ctypes.c_double),
        ("position_id", ctypes.c_double),
        ("volume", ctypes.c_double),
        ("price", ctypes.c_double),
        ("sl", ctypes.c_double),
        ("tp", ctypes.c_double),
        ("created_at_ms", ctypes.c_double),
        ("volume_before", ctypes.c_double),
        ("side", ctypes.c_int),
        ("reserved", ctypes.c_int),
        ("symbol", ctypes.c_char * 32),
        ("source_id", ctypes.c_char * 32),
    ]


class XCSnapshot(ctypes.Structure):
    """低频资金快照, 由 EA OnTimer 写入独立共享内存 (与事件环隔离)."""
    _fields_ = [
        ("master_login", ctypes.c_double),
        ("balance", ctypes.c_double),
        ("equity", ctypes.c_double),
        ("margin_free", ctypes.c_double),
        ("margin", ctypes.c_double),
        ("profit", ctypes.c_double),
        ("positions_count", ctypes.c_double),
        ("updated_ms", ctypes.c_double),
        ("currency", ctypes.c_char * 16),
        ("server", ctypes.c_char * 64),
    ]


class SnapshotReader:
    """读取 EA 低频写入的资金快照 (只读, 不占事件 seq)."""

    def __init__(self, map_name: str = SNAPSHOT_MAP_NAME):
        if sys.platform != "win32":
            raise RuntimeError("快照读取仅支持 Windows")
        self.k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        self.k32.OpenFileMappingW.restype = wintypes.HANDLE
        self.k32.OpenFileMappingW.argtypes = [wintypes.DWORD, wintypes.BOOL,
                                              wintypes.LPCWSTR]
        self.k32.MapViewOfFile.restype = ctypes.c_void_p
        self.k32.MapViewOfFile.argtypes = [wintypes.HANDLE, wintypes.DWORD,
                                           wintypes.DWORD, wintypes.DWORD,
                                           ctypes.c_size_t]
        self.k32.UnmapViewOfFile.argtypes = [ctypes.c_void_p]
        self.k32.CloseHandle.argtypes = [wintypes.HANDLE]
        self.map_name = map_name
        self.handle = self.k32.OpenFileMappingW(0x04, False, map_name)
        self.ptr = None
        if self.handle:
            self.ptr = self.k32.MapViewOfFile(self.handle, 0x04, 0, 0, 0)

    def read(self) -> Optional[dict]:
        if not self.ptr:
            return None
        try:
            s = ctypes.cast(self.ptr, ctypes.POINTER(XCSnapshot)).contents
            updated = int(s.updated_ms)
            if updated <= 0:
                return None
            return {
                "login": int(s.master_login),
                "balance": float(s.balance),
                "equity": float(s.equity),
                "margin_free": float(s.margin_free),
                "margin": float(s.margin),
                "profit": float(s.profit),
                "positions_count": int(s.positions_count),
                "currency": s.currency.decode("utf-8", "ignore").rstrip("\x00"),
                "server": s.server.decode("utf-8", "ignore").rstrip("\x00"),
                "updated_ms": updated,
            }
        except Exception:
            return None

    def close(self) -> None:
        if self.ptr:
            self.k32.UnmapViewOfFile(self.ptr)
        if self.handle:
            self.k32.CloseHandle(self.handle)


@dataclass
class RelayConfig:
    host: str = "0.0.0.0"
    port: int = 8766
    token: str = "CHANGE_ME"
    cert_file: str = ""
    key_file: str = ""
    map_name: str = MAP_NAME
    event_name: str = EVENT_NAME
    queue_max: int = MAX_QUEUE
    # 黄页上报: 配了 directory_url 才启用, 不配则完全不影响现有链路
    directory_url: str = ""
    directory_token: str = ""   # 黄页 admin_token
    advertise_ip: str = ""      # 对外 IP, 留空则让黄页用请求来源 IP
    master_login: int = 0       # 本主账号登录号 (供本地端账号守卫)
    master_tid: str = ""        # 本主账号 terminal id
    snapshot_interval: int = 5  # 资金快照推送间隔(秒), 0=关闭; 独立于交易快车道
    # 订阅凭证（钥匙）门禁：默认关闭，保持老客户端零影响。
    # 打开后 hello 必须带有效 Ed25519 凭证，relay 本地公钥验签 + 按 uid 数活跃连接，
    # 超凭证 max_accounts 拒绝。不查库不联网，只验签一次，快车道不受影响。
    enforce_subscription: bool = False
    subscription_public_key: str = ""   # 会员站下发的公钥（PEM 文本或文件路径）
    # 订阅令牌门禁（令牌+定时同步方案）：默认关闭，与 Ed25519 门禁互斥，二选一。
    # 打开后 relay 定时从会员站拉有效订阅清单（只存令牌哈希），hello 阶段本地比对放行。
    # 同步失败沿用旧缓存，不误伤跟单；验证那一下只查内存，不联网不查库。
    enforce_token: bool = False
    relay_api_url: str = ""             # 会员站 /api/relay/subscriptions
    relay_api_key: str = ""             # X-API-Key 机器密钥
    relay_source_key: str = ""          # 本 relay 服务的信号源（清单按此过滤）
    relay_sync_interval: float = 120.0  # 清单同步间隔(秒)

    @classmethod
    def load(cls, path: str) -> "RelayConfig":
        p = Path(path)
        if not p.exists():
            return cls()
        try:
            # Transparently decrypt machine-bound ENC: values; plaintext configs
            # still load normally (backward compatible).
            from app.security import load_protected_config
            data = load_protected_config(path)
        except (ValueError, ImportError):
            data = json.loads(p.read_text(encoding="utf-8"))
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


# ---------------- Windows 共享内存读取 ----------------
class ShmReader:
    """用事件对象阻塞等待, 不用轮询."""

    def __init__(self, map_name: str, event_name: str):
        if sys.platform != "win32":
            raise RuntimeError("共享内存读取仅支持 Windows")
        self.k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        self._setup_api()
        self.map_name = map_name
        self.event_name = event_name
        self.handle = None
        self.ptr = None
        self.event = None
        self.last_seq = -1.0
        self._open()

    def _setup_api(self) -> None:
        k = self.k32
        k.CreateFileMappingW.restype = wintypes.HANDLE
        k.CreateFileMappingW.argtypes = [wintypes.HANDLE, ctypes.c_void_p,
                                         wintypes.DWORD, wintypes.DWORD,
                                         wintypes.DWORD, wintypes.LPCWSTR]
        k.OpenFileMappingW.restype = wintypes.HANDLE
        # OpenFileMappingW(dwDesiredAccess, bInheritHandle, lpName) -> 3 参数
        k.OpenFileMappingW.argtypes = [wintypes.DWORD, wintypes.BOOL,
                                       wintypes.LPCWSTR]
        k.MapViewOfFile.restype = ctypes.c_void_p
        k.MapViewOfFile.argtypes = [wintypes.HANDLE, wintypes.DWORD,
                                    wintypes.DWORD, wintypes.DWORD, ctypes.c_size_t]
        k.OpenEventW.restype = wintypes.HANDLE
        k.OpenEventW.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.LPCWSTR]
        k.WaitForSingleObject.restype = wintypes.DWORD
        k.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
        k.UnmapViewOfFile.argtypes = [ctypes.c_void_p]
        k.CloseHandle.argtypes = [wintypes.HANDLE]

    def _open(self) -> None:
        # FILE_MAP_READ = 0x04
        self.handle = self.k32.OpenFileMappingW(0x04, False, self.map_name)
        if not self.handle:
            log.warning("共享内存未就绪: %s (等待 EA 启动)", self.map_name)
            return
        self.ptr = self.k32.MapViewOfFile(self.handle, 0x04, 0, 0, 0)
        if not self.ptr:
            log.error("MapViewOfFile 失败: %d", ctypes.get_last_error())
            return
        # EVENT_MODIFY_STATE=0x0002, SYNCHRONIZE=0x00100000
        self.event = self.k32.OpenEventW(0x0002 | 0x00100000, False, self.event_name)
        if not self.event:
            log.warning("事件对象未就绪: %s, 退化为定时读取", self.event_name)
        hdr = ctypes.cast(self.ptr, ctypes.POINTER(XCHeader)).contents
        self.last_seq = hdr.seq
        log.info("共享内存已连接, 当前 seq=%d", int(hdr.seq))

    def ensure(self) -> bool:
        if self.ptr and self.event:
            return True
        self._open()
        return bool(self.ptr)

    def close(self) -> None:
        if self.ptr:
            self.k32.UnmapViewOfFile(self.ptr)
        if self.handle:
            self.k32.CloseHandle(self.handle)
        if self.event:
            self.k32.CloseHandle(self.event)

    def wait(self, timeout_ms: int = WAIT_TIMEOUT_MS) -> bool:
        """阻塞等待 EA 写事件. 返回 True 表示有新事件. WAIT_OBJECT_0=0."""
        if not self.ensure():
            time.sleep(0.5)
            return False
        if self.event:
            rc = self.k32.WaitForSingleObject(self.event, timeout_ms)
            if rc == 0:  # WAIT_OBJECT_0
                return True
            if rc == 0x102:  # WAIT_TIMEOUT
                return False
            log.warning("WaitForSingleObject 返回 %d", rc)
            return False
        time.sleep(0.05)  # 无事件对象时的兜底
        return True

    def drain(self) -> list[dict]:
        """读取自 last_seq 以来的所有事件.

        不依赖 seq -> 槽位的固定映射: 直接扫描全部槽位, 按事件自带的 seq 筛选并排序.
        这样即使 EA 的 write_pos 与 seq 不同步 (换过 EA 版本/多个 EA 实例写过),
        也能正确读到事件, 不会再出现"槽位 seq 不匹配"误报。
        """
        if not self.ptr:
            return []
        hdr = ctypes.cast(self.ptr, ctypes.POINTER(XCHeader)).contents
        target = int(hdr.seq)
        if target <= self.last_seq:
            return []
        base = ctypes.addressof(hdr) + ctypes.sizeof(XCHeader)
        ev_size = ctypes.sizeof(XCEvent)
        found: dict[int, dict] = {}
        for slot in range(MAX_SLOTS):
            addr = base + slot * ev_size
            ev = ctypes.cast(addr, ctypes.POINTER(XCEvent)).contents
            s = int(ev.seq)
            if self.last_seq < s <= target and s not in found:
                found[s] = self._to_dict(ev)
        out = [found[s] for s in sorted(found)]
        if not out:
            log.warning("未找到 seq %d~%d 的事件 (共享内存可能被重写)",
                        int(self.last_seq) + 1, target)
        self.last_seq = target
        return out

    @staticmethod
    def _to_dict(ev: XCEvent) -> dict:
        et = int(ev.event_type)
        # 5 = MASTER_FLAT 屏障(P1): 主账号受管仓位归零后补发, 必须精确映射,
        # 否则 type_map.get(et, EV_OPEN) 会把屏障事件当 OPEN 误开仓。
        type_map = {1: EV_OPEN, 2: EV_CLOSE, 3: EV_MODIFY, 4: EV_CLOSE_PARTIAL, 5: EV_MASTER_FLAT}
        source = ev.source_id.decode("utf-8", "ignore").strip("\x00") or "VPS"
        symbol = ev.symbol.decode("utf-8", "ignore").strip("\x00")
        seq = int(ev.seq)
        event = {
            "type": type_map.get(et, EV_OPEN),
            "seq": seq,
            "deal_ticket": int(ev.deal_ticket),
            "position_id": int(ev.position_id),
            "volume": float(ev.volume),
            "volume_before": float(ev.volume_before),
            "price": float(ev.price),
            "sl": float(ev.sl),
            "tp": float(ev.tp),
            "side": "BUY" if int(ev.side) == 0 else "SELL",
            "symbol": symbol,
            "source_id": source,
            "created_at_ms": int(ev.created_at_ms),
        }
        event["event_key"] = make_event_key(
            event["type"], source, event["position_id"], seq)
        event["master_login"] = 0
        return event


# ---------------- Relay 服务 ----------------
class RelayServer:
    def __init__(self, cfg: RelayConfig):
        self.cfg = cfg
        self.reader: Optional[ShmReader] = None
        self.clients: set = set()
        self.queue: deque = deque(maxlen=cfg.queue_max)
        self.published_seq = 0
        self.running = True
        self.snapshot_reader: Optional[SnapshotReader] = None
        # 订阅凭证门禁：ws -> SubscriptionInfo。只存内存，不查库。
        self.client_identity: dict = {}
        self._subscription_pubkey = None
        if cfg.enforce_subscription and cfg.enforce_token:
            raise RuntimeError("enforce_subscription 与 enforce_token 不能同时启用")
        if cfg.enforce_subscription:
            from cross.subscription_credential import load_public_key
            try:
                self._subscription_pubkey = load_public_key(cfg.subscription_public_key)
                log.info("订阅凭证门禁已启用（本地公钥验签，不查库不联网）")
            except Exception as exc:
                # fail-closed：配了门禁但公钥无效 -> 启动即失败，绝不降级放行。
                raise RuntimeError(f"订阅凭证公钥无效: {exc}")
        # 令牌门禁：定时拉清单缓存本地，验证只查内存。
        self._token_gate = None
        self.token_identity: dict = {}   # ws -> token_hash（按令牌数活跃连接）
        # 连接地址上报：只要配了 relay_api_url 就建立同步器（即使门禁未开），
        # 用于把本 relay 的 ws 地址告诉会员站，客户端登录后自动获取，零手填。
        if cfg.relay_api_url and cfg.relay_api_key:
            host = cfg.advertise_ip or cfg.host
            scheme = "wss" if (cfg.cert_file and cfg.key_file) else "ws"
            ws_url = f"{scheme}://{host}:{cfg.port}"
            report_url = cfg.relay_api_url.replace(
                "/api/relay/subscriptions", "/api/relay/endpoint/report")
            from cross.subscription_sync import SubscriptionGate
            self._token_gate = SubscriptionGate(
                api_url=cfg.relay_api_url, api_key=cfg.relay_api_key,
                source_key=cfg.relay_source_key,
                sync_interval=cfg.relay_sync_interval,
                endpoint_report_url=report_url, ws_url=ws_url, token=cfg.token or "")
            if cfg.enforce_token:
                log.info("订阅令牌门禁已启用（定时同步清单，本地比对，不查库）")
            else:
                log.info("relay 地址上报已启用: %s（门禁未开，仅上报地址）", ws_url)

    def _active_for_user(self, user_id: str) -> int:
        """当前该 uid 的活跃连接数（每个连接 = 一个跟单账号）。"""
        return sum(1 for info in self.client_identity.values()
                   if info.user_id == user_id)

    def _active_for_hash(self, token_hash: str) -> int:
        """当前该令牌的活跃连接数（令牌门禁，每个连接 = 一个跟单账号）。"""
        return sum(1 for h in self.token_identity.values() if h == token_hash)

    async def _shm_loop(self) -> None:
        """事件通知驱动的采集循环 (放在线程池, 不阻塞事件循环)."""
        loop = asyncio.get_running_loop()
        while self.running:
            try:
                has = await loop.run_in_executor(
                    None, lambda: self.reader.wait(WAIT_TIMEOUT_MS))
                if has:
                    events = await loop.run_in_executor(None, self.reader.drain)
                    for ev in events:
                        self.queue.append(ev)
                        log.info("采集事件 seq=%d type=%s pos=%d",
                                 ev["seq"], ev["type"], ev["position_id"])
            except Exception as exc:
                log.exception("共享内存采集异常: %s", exc)
                await asyncio.sleep(0.5)

    async def _publish_loop(self) -> None:
        """把队列里的事件推给所有客户端."""
        while self.running:
            if self.clients and self.queue:
                ev = self.queue.popleft()
                self.published_seq = ev["seq"]
                env = envelope(KIND_EVENT, ev["seq"], ev["source_id"],
                               token=self.cfg.token, event=ev)
                raw = dumps(env)
                dead = []
                for ws in list(self.clients):
                    try:
                        await ws.send(raw)
                    except Exception:
                        dead.append(ws)
                for ws in dead:
                    self.clients.discard(ws)
                    log.warning("客户端断开, 移除")
            else:
                await asyncio.sleep(0.005)

    async def _snapshot_loop(self) -> None:
        """低频资金快照: 读 EA 独立共享内存 -> 广播给客户端.

        快照消息不占交易 seq, 本地 receiver 收到只更新显示, 不进 gap 检测、
        不下单, 因此不影响快车道延迟。
        """
        interval = max(1, int(self.cfg.snapshot_interval or 5))
        loop = asyncio.get_running_loop()
        while self.running:
            await asyncio.sleep(interval)
            if not self.clients or not self.snapshot_reader:
                continue
            try:
                snap = await loop.run_in_executor(None, self.snapshot_reader.read)
                if not snap:
                    continue
                # 只发有实质数据的快照, 避免 EA 刚启动时空值刷屏
                if not snap.get("balance") and not snap.get("equity"):
                    continue
                env = envelope(KIND_SNAPSHOT, 0, "relay",
                               token=self.cfg.token, snapshot=snap)
                raw = dumps(env)
                dead = []
                for ws in list(self.clients):
                    try:
                        await ws.send(raw)
                    except Exception:
                        dead.append(ws)
                for ws in dead:
                    self.clients.discard(ws)
                log.debug("广播资金快照 balance=%s equity=%s",
                          snap.get("balance"), snap.get("equity"))
            except Exception as exc:
                log.warning("资金快照广播失败: %s", exc)

    async def _heartbeat_loop(self) -> None:
        while self.running:
            await asyncio.sleep(HEARTBEAT_SEC)
            env = envelope(KIND_HEARTBEAT, self.published_seq, "relay",
                           token=self.cfg.token,
                           payload={"clients": len(self.clients),
                                    "queued": len(self.queue)})
            raw = dumps(env)
            for ws in list(self.clients):
                try:
                    await ws.send(raw)
                except Exception:
                    self.clients.discard(ws)

    def _register_directory(self) -> None:
        """向黄页上报本主账号连接信息 (可选, 失败不影响跟单)."""
        if not self.cfg.directory_url:
            return
        from cross.directory import register_master
        item = {
            "login": self.cfg.master_login,
            "master_tid": self.cfg.master_tid,
            "ip": self.cfg.advertise_ip,
            "port": self.cfg.port,
            "token": self.cfg.token,
            "source_id": f"VPS_{self.cfg.master_login}" if self.cfg.master_login else "VPS",
            "tls": bool(self.cfg.cert_file and self.cfg.key_file),
        }
        ok, err = register_master(
            self.cfg.directory_url, item, self.cfg.directory_token)
        if ok:
            log.info("黄页登记成功: %s", self.cfg.directory_url)
        else:
            log.warning("黄页登记失败 (不影响跟单): %s", err)

    async def _directory_loop(self) -> None:
        """定期向黄页续约 (TTL 内重复上报)."""
        interval = 120.0
        while self.running:
            await asyncio.get_running_loop().run_in_executor(
                None, self._register_directory)
            await asyncio.sleep(interval)

    async def handler(self, ws) -> None:
        """客户端连接: 鉴权 -> hello(带当前 seq) -> 保持."""
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=10)
            hello = loads(raw)
            if not hello or hello.get("kind") != KIND_HELLO:
                await ws.close(code=1008, reason="hello required")
                return
            # hello 阶段 token 放在 data 里 (envelope payload -> "data"),
            # 同时兼容顶层 token 字段 (老客户端/基准脚本)
            data = hello.get("data") or {}
            token = str(data.get("token") or hello.get("token") or "")
            if token != self.cfg.token:
                await ws.close(code=1008, reason="bad token")
                log.warning("拒绝鉴权失败的客户端")
                return

            # 订阅凭证门禁（可选）：本地公钥验签 + 按 uid 数活跃连接。
            # 不查库不联网，只在连接建立时验一次；事件推送路径完全不碰。
            if self.cfg.enforce_subscription:
                from cross.subscription_credential import (
                    CredentialError, verify_subscription,
                )
                cred_code = str(data.get("cred") or "")
                try:
                    info = verify_subscription(
                        cred_code, public_key=self._subscription_pubkey)
                except CredentialError as exc:
                    await ws.close(code=1008, reason="bad credential")
                    log.warning("拒绝订阅凭证无效的客户端: %s", exc)
                    return
                # 源匹配：凭证签的是哪个信号源，必须就是本 relay 服务的源。
                if info.source_key and self.cfg.master_login and \
                        info.source_key != str(self.cfg.master_login):
                    await ws.close(code=1008, reason="credential source mismatch")
                    log.warning("拒绝凭证：源不匹配 (cred=%s relay=%s)",
                                info.source_key, self.cfg.master_login)
                    return
                active = self._active_for_user(info.user_id)
                if active >= info.max_accounts:
                    await ws.close(code=1008, reason="account quota exceeded")
                    log.warning("拒绝凭证：uid=%s 账号数 %d >= 上限 %d",
                                info.user_id, active, info.max_accounts)
                    return
                self.client_identity[ws] = info
                log.info("订阅凭证通过: uid=%s 源=%s 账号 %d/%d",
                         info.user_id, info.source_key,
                         active + 1, info.max_accounts)

            # 订阅令牌门禁（可选，与 Ed25519 门禁互斥）：本地清单比对 + 按令牌数连接。
            if self.cfg.enforce_token:
                from cross.subscription_sync import TokenGateError
                raw_token = str(data.get("sub_token") or data.get("tok") or "")
                try:
                    entry = self._token_gate.authorize(
                        raw_token, self._active_for_hash)
                except TokenGateError as exc:
                    await ws.close(code=1008, reason=exc.reason)
                    log.warning("拒绝订阅令牌客户端: %s", exc.reason)
                    return
                th = entry.token_hash
                self.token_identity[ws] = th
                log.info("订阅令牌通过: 账号 %d/%d 源=%s",
                         self._active_for_hash(th), entry.max_accounts,
                         entry.source_key or "*")

            self.clients.add(ws)
            log.info("客户端已连接 (当前 published_seq=%d)", self.published_seq)
            ack = envelope(KIND_ACK, self.published_seq, "relay",
                           token=self.cfg.token,
                           payload={"ok": True, "seq": self.published_seq})
            await ws.send(dumps(ack))
            async for _ in ws:
                pass  # 客户端只收不发
        except asyncio.TimeoutError:
            await ws.close(code=1008, reason="hello timeout")
        except Exception:
            pass
        finally:
            self.clients.discard(ws)
            self.client_identity.pop(ws, None)
            self.token_identity.pop(ws, None)

    async def run(self) -> None:
        # 兼容 websockets 新布局 (asyncio.server) 与旧布局 (顶层 serve)
        try:
            from websockets.asyncio.server import serve
        except ImportError:
            from websockets.server import serve
        try:
            self.reader = ShmReader(self.cfg.map_name, self.cfg.event_name)
        except Exception as exc:
            log.error("共享内存初始化失败: %s", exc)
            return

        # 关键: ACK 基线必须用共享内存当前 seq, 不能用初始的 0。
        # 否则客户端连上后 expected_seq=1, 而实际事件已是 seq=N, 会被误判为
        # 序号缺口并暂停跟单 (重连/relay 重启场景必现)。
        self.published_seq = max(0, int(self.reader.last_seq))
        log.info("ACK 基线 seq=%d", self.published_seq)

        ssl_ctx = None
        if self.cfg.cert_file and self.cfg.key_file:
            ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ssl_ctx.load_cert_chain(self.cfg.cert_file, self.cfg.key_file)
            scheme = "wss"
        else:
            scheme = "ws (未启用TLS, 仅限内网测试)"

        tasks = [
            asyncio.create_task(self._shm_loop()),
            asyncio.create_task(self._publish_loop()),
            asyncio.create_task(self._heartbeat_loop()),
        ]
        if self.cfg.snapshot_interval:
            try:
                self.snapshot_reader = SnapshotReader()
                tasks.append(asyncio.create_task(self._snapshot_loop()))
                log.info("资金快照上报已启用: 每 %ds 一次 (独立通道)",
                         self.cfg.snapshot_interval)
            except Exception as exc:
                log.warning("资金快照不可用 (EA 未写快照区): %s", exc)
        if self.cfg.directory_url:
            tasks.append(asyncio.create_task(self._directory_loop()))
            log.info("黄页上报已启用: %s", self.cfg.directory_url)
        if self._token_gate:
            tasks.append(asyncio.create_task(self._token_gate.sync_loop()))
            log.info("relay 同步循环已启用（清单%s + 地址上报）: %s",
                     "门禁" if self.cfg.enforce_token else "仅上报", self.cfg.relay_api_url)
        async with serve(self.handler, self.cfg.host, self.cfg.port, ssl=ssl_ctx):
            log.info("XCAT-Cross relay 监听 %s://%s:%d",
                     scheme, self.cfg.host, self.cfg.port)
            await asyncio.gather(*tasks)


def main() -> None:
    parser = argparse.ArgumentParser(description="XCAT-Cross VPS relay")
    parser.add_argument("--config", default="relay.json")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = RelayConfig.load(args.config)
    if cfg.token == "CHANGE_ME":
        log.warning("请先在 relay.json 设置 token!")
    relay = RelayServer(cfg)
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(relay.run())
    except KeyboardInterrupt:
        relay.running = False
        log.info("relay 已停止")


if __name__ == "__main__":
    main()
