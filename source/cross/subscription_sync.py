# -*- coding: utf-8 -*-
"""relay 订阅门禁：定时拉会员站清单 + 本地令牌鉴权（令牌+同步方案）。

设计红线：
  - 只做「有没有订阅 / 几个账号 / 过没过期」的门禁，不碰信号快车道。
  - 定时同步在独立后台任务里做，HTTP 请求丢线程池，不阻塞事件循环。
  - 验证那一下只查本地内存（字典），不查库、不联网。
  - 拉取失败沿用旧缓存（fail-open 保连接），避免会员站抖动误伤跟单。

清单条目（来自会员站 /api/relay/subscriptions，X-API-Key 鉴权）：
  {token_hash, source_key, max_accounts, expires_at, bound_accounts}
  bound_accounts: [{login, server}]，券商优惠审批通过后绑定的账号；空=普通令牌。
  注意：账号核验（锁2）在客户端填从账号时做（见 subscription_binding.py）；
  relay 这里只随清单缓存该字段，供后续 relay 端校验扩展，不碰快车道。

relay 内存只存 token_hash；bridge 上报明文 token，本地算 sha256 比对。
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Dict, Optional

log = logging.getLogger("cross.subscription_sync")


class TokenGateError(Exception):
    """令牌门禁拒绝原因（供 handler 关闭连接时带 reason）。"""
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def hash_token(raw: str) -> str:
    return hashlib.sha256((raw or "").strip().encode("utf-8")).hexdigest()


@dataclass
class AllowEntry:
    token_hash: str
    source_key: str
    max_accounts: int
    expires_at: int
    bound_accounts: list = None  # type: ignore[assignment]


class SubscriptionGate:
    """本地订阅清单缓存 + 鉴权。线程安全由 asyncio 单事件循环保证。"""

    def __init__(self, *, api_url: str, api_key: str, source_key: str,
                 sync_interval: float = 120.0, clock=None,
                 endpoint_report_url: str = "", ws_url: str = "", token: str = ""):
        self.api_url = api_url.strip()
        self.api_key = api_key
        self.source_key = source_key.strip()
        self.sync_interval = sync_interval
        self._clock = clock or time.time
        # 连接地址上报：把本 relay 的 ws 地址告诉会员站，供客户端登录后自动获取。
        # 未配置则不上报（不影响门禁主链）。
        self.endpoint_report_url = endpoint_report_url.strip()
        self.ws_url = ws_url.strip()
        self.token = token
        # token_hash -> AllowEntry（只存哈希）
        self._allow: Dict[str, AllowEntry] = {}
        self.last_sync_ok: bool = False
        self.last_sync_at: int = 0

    def _fetch_sync(self) -> list[dict]:
        """阻塞式拉取，供线程池调用。返回 items 列表。"""
        req = urllib.request.Request(
            self.api_url,
            headers={"X-API-Key": self.api_key, "Accept": "application/json"},
            method="GET",
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            body = resp.read().decode("utf-8")
        data = json.loads(body)
        items = data.get("items") if isinstance(data, dict) else None
        return items if isinstance(items, list) else []

    async def sync_once(self) -> bool:
        """拉一次并替换缓存；失败沿用旧缓存返回 False。"""
        if not self.api_url or not self.api_key:
            return False
        try:
            items = await asyncio.get_running_loop().run_in_executor(
                None, self._fetch_sync)
        except (urllib.error.URLError, OSError, ValueError,
                json.JSONDecodeError) as exc:
            log.warning("订阅清单拉取失败，沿用旧缓存 (%d 条): %s",
                        len(self._allow), exc)
            self.last_sync_ok = False
            return False

        fresh: Dict[str, AllowEntry] = {}
        now = int(self._clock())
        for it in items:
            try:
                th = str(it["token_hash"]).strip().lower()
                src = str(it.get("source_key") or "").strip()
                # 只保留本 relay 服务的源；源留空视为通用条目。
                if self.source_key and src and src != self.source_key:
                    continue
                # 注意不能用 `or 1`：max_accounts=0 是 falsy，会被误当成 1 放行。
                try:
                    max_acc = int(it.get("max_accounts", 1))
                except (TypeError, ValueError):
                    max_acc = 0
                exp = int(it.get("expires_at") or 0)
                if not th or max_acc < 1 or exp <= now:
                    continue
                ba = it.get("bound_accounts")
                if not isinstance(ba, list):
                    ba = []
                fresh[th] = AllowEntry(th, src, max_acc, exp, ba)
            except (KeyError, TypeError, ValueError):
                continue
        self._allow = fresh
        self.last_sync_ok = True
        self.last_sync_at = now
        log.info("订阅清单已同步: %d 条 (源=%s)", len(fresh), self.source_key or "*")
        return True

    def _report_endpoint_sync(self) -> None:
        """阻塞式上报本 relay 连接地址，供线程池调用。"""
        payload = json.dumps({
            "source_key": self.source_key,
            "ws_url": self.ws_url,
            "token": self.token,
        }).encode("utf-8")
        req = urllib.request.Request(
            self.endpoint_report_url, data=payload,
            headers={"X-API-Key": self.api_key, "Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            resp.read()

    async def report_endpoint_once(self) -> bool:
        if not self.endpoint_report_url or not self.ws_url or not self.api_key:
            return False
        try:
            await asyncio.get_running_loop().run_in_executor(None, self._report_endpoint_sync)
            log.info("relay 连接地址已上报: %s (源=%s)", self.ws_url, self.source_key)
            return True
        except (urllib.error.URLError, OSError, ValueError) as exc:
            log.warning("relay 地址上报失败（不影响跟单）: %s", exc)
            return False

    async def sync_loop(self) -> None:
        """后台循环：启动即拉一次，之后每 sync_interval 秒拉一次。"""
        first = True
        while True:
            try:
                await self.sync_once()
                # 地址上报与拉清单同步进行；失败不影响门禁缓存。
                if first or self.last_sync_ok:
                    await self.report_endpoint_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("订阅同步异常: %s", exc)
            first = False
            await asyncio.sleep(self.sync_interval)

    def authorize(self, raw_token: str, active_for_hash) -> AllowEntry:
        """鉴权：令牌哈希命中清单 + 未过期 + 未超账号数。

        active_for_hash(token_hash) -> 当前该令牌的活跃连接数。
        失败抛 TokenGateError(reason)。
        """
        th = hash_token(raw_token)
        entry = self._allow.get(th)
        if entry is None:
            raise TokenGateError("bad subscription token")
        if entry.expires_at <= int(self._clock()):
            raise TokenGateError("subscription expired")
        active = active_for_hash(th)
        if active >= entry.max_accounts:
            raise TokenGateError("account quota exceeded")
        return entry
