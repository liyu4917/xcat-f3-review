"""XCAT-Cross 本地网桥: WSS 收事件 -> 直喂 v18 controller 内核.

这是快车道的核心粘合层:
  - 复用 AppController 的 worker 进程 / 品种映射 / 手数计算 / 幂等 / mapping
  - 收到 cross 事件后翻译成 v18 事件 dict, 直接调用 _dispatch_event
  - 跳过 MasterAnalyzer 的快照轮询对比 (省 ~50ms), 这是快车道的速度来源
  - 断线: seq 缺口检测 -> 暂停跟单 + 告警, 重连后请求 resync 由二期对账通道处理
"""
from __future__ import annotations

import asyncio
import json
import logging
import ssl
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Optional

from cross.protocol import (
    EV_CLOSE, EV_MASTER_FLAT, EV_MODIFY, EV_OPEN, KIND_ACK, KIND_EVENT, KIND_HEARTBEAT,
    KIND_RESYNC, KIND_SNAPSHOT, dumps, envelope, extract_master_login, loads, now_ms,
    to_v18_event, validate_event, verify_signature,
)

log = logging.getLogger("cross.bridge")


@dataclass
class ReceiverConfig:
    url: str = "ws://127.0.0.1:8766"
    token: str = "CHANGE_ME"
    source_id: str = "VPS01"
    credential: str = ""            # 订阅凭证（钥匙，Ed25519 方案）：relay 开 Ed25519 门禁时必填
    sub_token: str = ""             # 订阅令牌（令牌+同步方案）：从会员站「订阅令牌」复制；relay 开令牌门禁时必填
    member_api_url: str = "https://xcatfx.com"  # 会员站地址（锁2：填从账号时查令牌绑定账号用）
    enforce_account_binding: bool = True  # 锁2 开关：填从账号时校验是否命中令牌绑定账号

    master_login: int = 0
    master_tid: str = ""       # 绑定的主账号 terminal id (精确路由从账号)
    ca_file: str = ""          # wss 自签证书时的 CA
    reconnect_sec: float = 2.0
    ping_interval: float = 20.0
    pause_on_gap: bool = True
    verify_master_login: bool = True   # 远程账号身份守卫 (安全默认开启)
    verify_signature: bool = True      # HMAC 签名校验 (防伪造/防重放, 默认开启)
    directory_url: str = ""            # 黄页地址 (可选), 启动时拉取可发现的主账号
    directory_token: str = ""          # 黄页 client_token (/list 鉴权)
    auto_connect_directory: bool = True  # 拉到主账号后自动建连 (免填 IP)

    @classmethod
    def load(cls, path: str) -> "ReceiverConfig":
        p = Path(path)
        if not p.exists():
            return cls()
        try:
            # Transparently decrypt ENC: values bound to this machine; plaintext
            # configs still load normally (backward compatible).
            from app.security import load_protected_config
            data = load_protected_config(path)
        except (ValueError, ImportError):
            data = json.loads(p.read_text(encoding="utf-8"))
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


class EventSink:
    """事件下游接口. controller 适配器实现它, 测试可用 MockSink."""

    def on_event(self, v18_event: dict) -> None:
        raise NotImplementedError

    def on_gap(self, expected: int, got: int) -> None:
        """序号缺口, 应暂停跟单."""
        raise NotImplementedError

    def on_connection(self, connected: bool, info: str = "") -> None:
        raise NotImplementedError

    def on_identity_mismatch(self, expected_login: int, actual_login: int,
                             source_id: str) -> None:
        """事件来源账号与配置不符 (远程账号身份守卫). 默认忽略, 由实现方处理."""
        pass

    def on_security_alert(self, reason: str) -> None:
        """签名校验失败等安全事件. 默认忽略, 由实现方处理."""
        pass

    def on_snapshot(self, snap: dict) -> None:
        """主账号资金快照 (低频, 只更新显示). 默认忽略."""
        pass

    def on_master_flat(self, barrier: dict) -> None:
        """P1 全平屏障 (MASTER_FLAT). 不是下单事件, 默认忽略.
        barrier: {type,seq,expected_count,flat_epoch,source_id,master_login,
                  detected_at_ms, terminal_hint}
        """
        pass


class ControllerSink(EventSink):
    """把事件直接送进 AppController 的现成内核."""

    def __init__(self, controller, master_tid: Optional[str] = None):
        self.ctrl = controller
        self.master_tid = master_tid

    def on_event(self, v18_event: dict) -> None:
        # 找主账号对应的 signal source; master_tid=None 时广播给所有从账号
        c = self.ctrl
        login = int(v18_event.get("master_login") or 0)
        slave_rts = c._active_slave_runtimes(self.master_tid)
        # 主账号快照: 优先用资金快照通道上报的最新余额/权益; 没有则占位 0.
        cached = getattr(c, "_remote_master_snapshots", {}).get(login)
        if cached:
            master_snap = dict(cached)
        else:
            master_snap = {"login": login, "balance": 0.0, "equity": 0.0}
        c._dispatch_event(v18_event, login, slave_rts, master_snap, self.master_tid)

    def on_gap(self, expected: int, got: int) -> None:
        c = self.ctrl
        c.store.add_alert(
            f"XCAT-Cross 信号缺口: 期望 seq={expected}, 收到 {got}; 已暂停跟单等待对账")
        try:
            c.pause_copying()
        except Exception:
            log.exception("暂停引擎失败")

    def on_identity_mismatch(self, expected_login: int, actual_login: int,
                             source_id: str) -> None:
        """远程账号不符: 紧急停止锁存 + 告警, 必须人工核对后重启."""
        c = self.ctrl
        msg = (f"XCAT-Cross 账号身份不符! 配置主账号 {expected_login}, "
               f"但信号来源 {source_id} 的账号是 {actual_login}。"
               f"已紧急停止跟单, 请核对 VPS 账号后手动清除并重新启动。")
        c.store.add_alert(msg)
        c.store.add_activity(now_ms(), msg, "error")
        try:
            c.emergency_stop()
        except Exception:
            log.exception("账号不符紧急停止失败")

    def on_security_alert(self, reason: str) -> None:
        """签名失败等安全告警: 写入活动/告警, 但不误报链路断开、不停机."""
        c = self.ctrl
        msg = f"XCAT-Cross 安全告警: {reason}"
        c.store.add_alert(msg)
        c.store.add_activity(now_ms(), msg, "error")
        log.error(msg)

    def on_master_flat(self, barrier: dict) -> None:
        """P1 全平屏障: 交给 controller 的屏障处理器, 不进 copy_engine."""
        c = self.ctrl
        handler = getattr(c, "on_master_flat_barrier", None)
        if handler is None:
            log.warning("controller 无 on_master_flat_barrier, 屏障忽略(回退静默窗口)")
            return
        try:
            handler(barrier)
        except Exception:
            log.exception("处理 MASTER_FLAT 屏障失败 (安全回退静默窗口)")

    def on_snapshot(self, snap: dict) -> None:
        """主账号资金快照: 只写入显示缓存, 不碰交易/seq/gap."""
        c = self.ctrl
        try:
            login = int(snap.get("login") or 0)
        except (TypeError, ValueError):
            login = 0
        if not login:
            return
        clean = {
            "login": login,
            "balance": snap.get("balance"),
            "equity": snap.get("equity"),
            "margin_free": snap.get("margin_free"),
            "margin": snap.get("margin"),
            "profit": snap.get("profit"),
            "positions": snap.get("positions") or [],
            # 远程 EA 只发数量(positions_count), 本地 MT5 快照才是列表;
            # 两者都保留, UI 优先用数量显示主账户持仓。
            "positions_count": snap.get("positions_count") or 0,
            "currency": snap.get("currency") or "",
            "server": snap.get("server") or "",
        }
        getattr(c, "_remote_master_snapshots", {})[login] = clean
        log.debug("主账号资金快照 login=%s balance=%s equity=%s",
                  login, clean["balance"], clean["equity"])

    def on_connection(self, connected: bool, info: str = "") -> None:
        c = self.ctrl
        # 让 UI 的“主账户”chip 反映 relay 链路状态, 而非本地 MT5 worker
        c.cross_link_up = connected
        c.store.add_activity(
            now_ms(), f"XCAT-Cross 链路 {'已连接' if connected else '断开'} {info}",
            "info" if connected else "warn")


class CrossReceiver:
    """异步 WSS 客户端, 把事件推给 sink."""

    def __init__(self, cfg: ReceiverConfig, sink: EventSink):
        self.cfg = cfg
        self.sink = sink
        self.expected_seq: Optional[int] = None
        self.recv_count = 0
        self.last_event_ms = 0
        self.latencies: list[float] = []
        self._running = True
        self._ws = None

    def stats(self) -> dict:
        avg = sum(self.latencies) / len(self.latencies) if self.latencies else 0.0
        return {
            "received": self.recv_count,
            "avg_latency_ms": round(avg, 2),
            "last_event_ms": self.last_event_ms,
            "connected": self._ws is not None,
        }

    async def _handle(self, env: dict) -> None:
        # ---- HMAC 签名校验 (防伪造/防重放) ----
        # relay 发出的每条消息都用 token 签了 sig。这里验证签名 + 时间窗,
        # 防止有人伪造信号或在公网重放旧包。渐进兼容: 消息没带 sig (老版本
        # relay) 时放行并告警一次, 不破坏已有链路; 带 sig 但校验失败则丢弃。
        if self.cfg.verify_signature:
            sig = str(env.get("sig") or "")
            env_seq = int(env.get("seq") or 0)
            env_ts = int(env.get("ts_ms") or 0)
            if sig:
                if not verify_signature(self.cfg.token, env_seq, env_ts, sig):
                    log.error("签名校验失败: kind=%s seq=%d ts=%d, 丢弃消息",
                              env.get("kind"), env_seq, env_ts)
                    self.sink.on_security_alert(
                        f"签名校验失败, 已丢弃可疑消息 (kind={env.get('kind')} seq={env_seq})")
                    return
            elif not getattr(self, "_sig_warned", False):
                log.warning("消息未签名 (老版本 relay), 兼容放行; 建议升级 relay 启用签名")
                self._sig_warned = True

        kind = env.get("kind")
        if kind == KIND_ACK:
            seq = int(env.get("seq") or 0)
            self.expected_seq = seq + 1
            log.info("收到 ACK, 起始 seq=%d", self.expected_seq)
            return
        if kind == KIND_HEARTBEAT:
            return
        if kind == KIND_RESYNC:
            # 二期对账通道处理
            log.info("收到 resync 请求 (二期处理)")
            return
        if kind == KIND_SNAPSHOT:
            # 低频资金快照: 只更新主账号显示, 不进交易队列/seq/gap 检测.
            snap = env.get("snapshot")
            if isinstance(snap, dict):
                self.sink.on_snapshot(snap)
            return
        if kind != KIND_EVENT:
            return

        ev = env.get("event")
        if not isinstance(ev, dict):
            return
        err = validate_event(ev)
        if err:
            log.warning("丢弃非法事件: %s", err)
            return

        # ---- 远程账号身份守卫 ----
        # 本地无法用 MT5 校验远程 MASTER 账号, 改由事件携带的 source_id
        # (EA 写的是 VPS_<账号>) 校验信号来源。账号不符 -> 紧急停止 + 丢弃事件,
        # 绝不自动恢复, 必须用户核对 VPS 账号后手动清除 EMERGENCY 再启动。
        if self.cfg.verify_master_login and self.cfg.master_login:
            source = str(ev.get("source_id") or "")
            actual = extract_master_login(source)
            if actual is not None and actual != self.cfg.master_login:
                log.error("账号身份不符: 配置主账号 %d, 信号来源 %s(账号 %d)",
                          self.cfg.master_login, source, actual)
                self.sink.on_identity_mismatch(
                    self.cfg.master_login, actual, source)
                return  # 丢弃事件, 不下发

        seq = int(ev.get("seq") or 0)
        if self.expected_seq is not None and seq != self.expected_seq:
            if seq > self.expected_seq:
                log.error("序号缺口: 期望 %d 收到 %d", self.expected_seq, seq)
                if self.cfg.pause_on_gap:
                    self.sink.on_gap(self.expected_seq, seq)
                self.expected_seq = seq + 1
            else:
                log.debug("重复事件 seq=%d, 已忽略", seq)
                return
        else:
            self.expected_seq = seq + 1

        # 端到端延迟: created_at_ms 是 Windows GetTickCount64 (开机毫秒)
        # 本地无法直接对齐, 用 ts_ms(发信封装时间) 到现在的差
        sent_ms = int(env.get("ts_ms") or 0)
        if sent_ms > 0:
            self.latencies.append(max(0.0, now_ms() - sent_ms))
            if len(self.latencies) > 200:
                self.latencies.pop(0)

        created = int(ev.get("created_at_ms") or 0)
        self.recv_count += 1
        self.last_event_ms = now_ms()

        # ---- P1 MASTER_FLAT 屏障：不进 copy_engine，走独立 sink 方法 ----
        # 屏障已通过 validate_event / 身份守卫 / seq 缺口检测；只把控制字段
        # 传给 controller 的屏障处理器，绝不构造 v18 下单事件。
        if ev.get("type") == EV_MASTER_FLAT:
            barrier = {
                "type": EV_MASTER_FLAT,
                "seq": seq,
                # struct 复用：deal_ticket=expected_count, position_id=flat_epoch
                "expected_count": int(ev.get("deal_ticket") or 0),
                "flat_epoch": int(ev.get("position_id") or 0),
                "source_id": str(ev.get("source_id") or ""),
                "master_login": int(self.cfg.master_login or ev.get("master_login") or 0),
                "detected_at_ms": now_ms(),
            }
            log.info("收到 MASTER_FLAT 屏障 seq=%d expected=%d epoch=%d",
                     seq, barrier["expected_count"], barrier["flat_epoch"])
            self.sink.on_master_flat(barrier)
            return

        v18ev = to_v18_event(ev, master_login=self.cfg.master_login)
        v18ev["detected_at_ms"] = now_ms()
        v18ev["payload"]["cross_created_tick"] = created
        log.info("收到事件 seq=%d type=%s pos=%d symbol=%s",
                 seq, ev["type"], ev["position_id"], ev.get("symbol"))
        self.sink.on_event(v18ev)

    async def run(self) -> None:
        try:
            from websockets.asyncio.client import connect
        except ImportError:
            from websockets.client import connect

        ssl_ctx = None
        if self.cfg.ca_file:
            ssl_ctx = ssl.create_default_context(cafile=self.cfg.ca_file)

        while self._running:
            try:
                async with connect(
                    self.cfg.url,
                    ssl=ssl_ctx,
                    ping_interval=self.cfg.ping_interval,
                    open_timeout=10,
                ) as ws:
                    self._ws = ws
                    payload = {"token": self.cfg.token}
                    if self.cfg.credential:
                        payload["cred"] = self.cfg.credential
                    if self.cfg.sub_token:
                        payload["sub_token"] = self.cfg.sub_token
                    hello = envelope("hello", 0, self.cfg.source_id,
                                     payload=payload)
                    await ws.send(dumps(hello))
                    self.sink.on_connection(True, self.cfg.url)
                    log.info("已连接 relay: %s", self.cfg.url)
                    async for raw in ws:
                        env = loads(raw)
                        if env:
                            await self._handle(env)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                log.warning("连接断开: %s; %.1fs 后重连", exc, self.cfg.reconnect_sec)
                self._ws = None
                self.sink.on_connection(False, str(exc))
                await asyncio.sleep(self.cfg.reconnect_sec)

    def stop(self) -> None:
        self._running = False


def run_bridge(controller, cfg: ReceiverConfig,
               master_tid: Optional[str] = None) -> CrossReceiver:
    """在独立线程里跑 receiver, 与 controller 主循环并行. 返回 receiver 供查询统计."""
    sink = ControllerSink(controller, master_tid)
    receiver = CrossReceiver(cfg, sink)
    loop = asyncio.new_event_loop()

    def _thread():
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(receiver.run())
        finally:
            loop.close()

    t = threading.Thread(target=_thread, name="cross-receiver", daemon=True)
    t.start()
    return receiver
