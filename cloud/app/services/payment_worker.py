# -*- coding: utf-8 -*-
"""第四刀：BSC 支付后台 worker 调度器。

在 lifespan 里启动，负责把链上到账 → 确认 → 结算发权益 → 门禁同步 全自动跑起来。

设计要点：
- 只在「配置齐全 + PostgreSQL」时启动；本地 SQLite / 配置缺失时静默跳过（fail-closed，
  不会用假配置扫描链、也不会发权益）。
- 四个链上 worker 是同步 psycopg2 代码，用 asyncio.to_thread 跑，绝不堵事件循环。
- 权益同步（settlement subscriptions → signal_entitlements）用 AsyncSession。
- 单个循环的任何异常都被捕获并记录，不会打挂主服务；用 asyncio.Event 优雅停止。
- 私钥/助记词/xprv 全程不出现；这里只读链 + 写账，不做任何签名/广播。
"""
from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass

import psycopg2
from sqlalchemy.engine import make_url

from ..config import settings
from ..database import SessionLocal
from .bsc_scanner import BscTransferScanner, ScannerConfig
from .payment_confirmation import BscPaymentConfirmationProcessor, ConfirmationConfig
from .payment_settlement import BscPaymentSettlementProcessor, SettlementConfig
from .payment_reorg_recovery import BscPaidOrderReorgRecovery, ReorgRecoveryConfig
from .entitlement_sync import sync_all_paid_orders
from .rpc_config import build_default_rpc, load_endpoints
from .poll_schedule import current_interval

log = logging.getLogger("xcat.payment_worker")


@dataclass
class WorkerState:
    started: bool = False
    reason: str = ""


_worker_state = WorkerState()


def worker_state() -> dict:
    state = {"started": _worker_state.started, "reason": _worker_state.reason}
    try:
        state["poll"] = current_interval()
    except Exception:
        pass
    return state


def _psycopg2_dsn() -> str:
    """把 asyncpg DATABASE_URL 转成 psycopg2 DSN；保留主机/账号/库，去驱动名。"""
    url = make_url(settings.DATABASE_URL)
    drv = url.drivername
    if drv.startswith("postgresql"):
        drv = "postgresql"
    else:
        raise ValueError("not postgres")
    return url.set(drivername=drv).render_as_string(hide_password=False)


def _config_ready() -> tuple[bool, str]:
    if not str(settings.DATABASE_URL).startswith("postgresql"):
        return False, "not_postgres"
    # RPC 全部配置化：支持 BSC_RPC_ENDPOINTS 多节点或旧的单 URL
    if not load_endpoints():
        return False, "rpc_not_configured"
    xpub = getattr(settings, "BSC_WALLET_XPUB", None)
    if xpub is None or (hasattr(xpub, "get_secret_value") and not xpub.get_secret_value()):
        return False, "wallet_xpub_not_configured"
    if not settings.BSC_WALLET_KEY_ID.strip():
        return False, "wallet_key_not_configured"
    if not settings.BSC_PAYMENT_INTENT_TTL_SECONDS:
        return False, "payment_ttl_not_configured"
    if not settings.BSC_REQUIRED_CONFIRMATIONS:
        return False, "confirmations_not_configured"
    return True, ""


class PaymentWorkerSupervisor:
    def __init__(self):
        self._stop = asyncio.Event()
        self._tasks: list[asyncio.Task] = []

    async def start(self):
        ready, reason = _config_ready()
        _worker_state.reason = reason
        if not ready:
            log.info("payment worker not started: %s", reason)
            return
        dsn = _psycopg2_dsn()
        # 第四刀：标准 EVM JSON-RPC + 主备故障切换（不绑定任何服务商）
        rpc = build_default_rpc()
        scanner = BscTransferScanner(rpc, ScannerConfig(
            max_block_range=settings.BSC_SCAN_MAX_BLOCK_RANGE,
            address_batch_size=settings.BSC_SCAN_ADDRESS_BATCH_SIZE,
            checkpoint_interval=settings.BSC_SCAN_CHECKPOINT_INTERVAL,
            max_checkpoints=settings.BSC_SCAN_MAX_CHECKPOINTS,
        ))
        confirmation = BscPaymentConfirmationProcessor(rpc, ConfirmationConfig(
            batch_size=settings.BSC_CONFIRMATION_BATCH_SIZE,
        ))
        settlement = BscPaymentSettlementProcessor(SettlementConfig(
            batch_size=settings.BSC_SETTLEMENT_BATCH_SIZE,
        ))
        reorg = BscPaidOrderReorgRecovery(ReorgRecoveryConfig(
            batch_size=settings.BSC_REORG_RECOVERY_BATCH_SIZE,
        ))

        # 只有走链上的两个循环用分时段间隔；结算/reorg/权益同步是纯数据库操作，
        # 不发 RPC，保持各自的固定短间隔，不影响到账后开通速度。
        self._tasks = [
            asyncio.create_task(self._chain_loop("scanner", scanner.run_once, dsn,
                                                 self._chain_interval)),
            asyncio.create_task(self._chain_loop("confirmation", confirmation.run_once, dsn,
                                                 self._chain_interval)),
            asyncio.create_task(self._chain_loop("settlement", settlement.run_once, dsn,
                                                 settings.BSC_SETTLEMENT_INTERVAL_SECONDS)),
            asyncio.create_task(self._chain_loop("reorg", reorg.run_once, dsn,
                                                 settings.BSC_REORG_RECOVERY_INTERVAL_SECONDS)),
            asyncio.create_task(self._entitlement_loop()),
        ]
        _worker_state.started = True
        _worker_state.reason = ""
        log.info("payment worker started (%d loops)", len(self._tasks))

    def _run_sync_worker(self, fn, dsn: str) -> dict:
        conn = None
        try:
            conn = psycopg2.connect(dsn)
            result = fn(conn)
            conn.commit()
            return result
        except Exception:
            if conn is not None:
                conn.rollback()
            log.exception("payment worker cycle failed")
            return {}
        finally:
            if conn is not None:
                conn.close()

    @staticmethod
    def _chain_interval() -> float:
        """链上循环的间隔：每次循环重新计算，跨时段平滑切换，无需重启。"""
        try:
            return current_interval()["interval_seconds"]
        except Exception:
            log.exception("poll schedule failed; falling back to configured interval")
            return max(settings.BSC_SCAN_INTERVAL_SECONDS, 3.0)

    async def _chain_loop(self, name: str, fn, dsn: str, interval):
        while not self._stop.is_set():
            try:
                await asyncio.to_thread(self._run_sync_worker, fn, dsn)
            except Exception:
                log.exception("payment worker [%s] unexpected error", name)
            # interval 可为 float 或可调用对象（分时段）
            wait_for = interval() if callable(interval) else interval
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=wait_for)
            except asyncio.TimeoutError:
                pass

    async def _entitlement_loop(self):
        interval = max(settings.BSC_SETTLEMENT_INTERVAL_SECONDS, 3.0)
        while not self._stop.is_set():
            try:
                async with SessionLocal() as db:
                    results = await sync_all_paid_orders(db, limit=100)
                    await db.commit()
                    synced = [r for r in results if r.action == "synced"]
                    if synced:
                        log.info("entitlement sync: %d order(s)", len(synced))
            except Exception:
                log.exception("entitlement sync cycle failed")
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=interval)
            except asyncio.TimeoutError:
                pass

    async def stop(self):
        self._stop.set()
        for t in self._tasks:
            t.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        _worker_state.started = False
