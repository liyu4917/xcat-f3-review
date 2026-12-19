# -*- coding: utf-8 -*-
"""锁2：填从账号时校验账号是否命中订阅令牌的绑定账号。

数据源：会员站 /api/sub-token/bound-accounts?token=<sub_token>（令牌即凭证）。
- 令牌无绑定（普通令牌）→ items 为空 → 不校验，直接放行。
- 令牌有绑定（券商优惠审批通过）→ 填的账号号必须命中其中一条；server 不参与校验。
- 只在"添加从账号"时查一次（非快车道），带 60 秒缓存。
- 会员站不可用时：有旧缓存用旧缓存；无缓存则放行（fail-open，避免加不了账号
  影响跟单；与 relay 令牌门禁"沿用旧缓存"口径一致）。

不碰 relay/bridge 快车道，不影响 _shm_loop / _publish_loop。
"""
from __future__ import annotations

import json
import logging
import time
import urllib.parse
import urllib.request
from typing import Optional

log = logging.getLogger("cross.subscription_binding")


class AccountBindingGate:
    def __init__(self, *, member_api_url: str, sub_token: str,
                 ttl_seconds: float = 60.0, timeout: float = 6.0):
        self.base = (member_api_url or "").strip().rstrip("/")
        self.token = (sub_token or "").strip()
        self.ttl = ttl_seconds
        self.timeout = timeout
        self._cached_items: Optional[list] = None
        self._cached_at = 0.0

    def enabled(self) -> bool:
        return bool(self.base and self.token)

    def _fetch(self) -> list:
        url = self.base + "/api/sub-token/bound-accounts?" + urllib.parse.urlencode(
            {"token": self.token})
        req = urllib.request.Request(url, headers={"Accept": "application/json"}, method="GET")
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        items = data.get("items") if isinstance(data, dict) else None
        return items if isinstance(items, list) else []

    def bound_accounts(self) -> list:
        now = time.time()
        if self._cached_items is not None and now - self._cached_at < self.ttl:
            return self._cached_items
        try:
            items = self._fetch()
            self._cached_items = items
            self._cached_at = now
            return items
        except Exception as exc:
            log.warning("券商绑定账号查询失败，沿用缓存: %s", exc)
            return self._cached_items if self._cached_items is not None else []

    def invalidate(self) -> None:
        """令牌重置/账号修正后强制刷新。"""
        self._cached_items = None
        self._cached_at = 0.0

    def verify(self, login, server=None) -> tuple[bool, str]:
        """校验填的账号号是否命中绑定（只验账号，server 不参与）。

        server 参数保留仅为兼容调用方签名，传入值被忽略——无论客户填不填
        server、填什么 server，都不影响核验结果。一个券商常有几十个 server，
        账号号才是唯一稳定的锁定依据。

        返回 (放行?, 原因)。
        """
        if not self.enabled():
            return True, "未启用令牌账号校验"
        try:
            login_i = int(login)
        except (TypeError, ValueError):
            return False, "账号号必须为数字"
        items = self.bound_accounts()
        if not items:
            # 普通令牌：无绑定账号，不锁账号
            return True, "普通令牌不校验账号"
        for it in items:
            if str(it.get("login") or "").strip() != str(login_i):
                continue
            return True, "账号命中绑定"
        return False, (
            f"账号 {login_i} 与订阅令牌绑定的券商账号不符；"
            f"请填审核通过的账号，或联系平台修正绑定"
        )
