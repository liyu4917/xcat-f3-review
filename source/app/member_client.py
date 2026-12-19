# -*- coding: utf-8 -*-
"""会员站 API 客户端（仅登录/引导，不碰信号快车道）。

- login(email, password) -> JWT
- bootstrap(jwt) -> {token, need_subscribe, connections, email, member_site_url}
- 全部用标准库 urllib，无第三方依赖；超时短，失败不影响软件主流程。
"""
from __future__ import annotations

import json
import urllib.error
import urllib.request

DEFAULT_SITE = "https://xcatfx.com"


class MemberApiError(Exception):
    """会员接口错误（带可读消息）。"""


def _post(url: str, payload: dict, token: str = "", timeout: int = 12) -> dict:
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode("utf-8"), headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _get(url: str, token: str, timeout: int = 12) -> dict:
    req = urllib.request.Request(
        url, headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
        method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _err_msg(exc: Exception) -> str:
    if isinstance(exc, urllib.error.HTTPError):
        try:
            body = json.loads(exc.read().decode("utf-8"))
            detail = body.get("detail") if isinstance(body, dict) else None
            if detail:
                return str(detail)
        except Exception:
            pass
        return f"HTTP {exc.code}"
    if isinstance(exc, urllib.error.URLError):
        return f"无法连接会员站: {exc.reason}"
    return str(exc)


def login(site_url: str, email: str, password: str) -> str:
    """返回 access_token；失败抛 MemberApiError。"""
    url = site_url.rstrip("/") + "/api/auth/login"
    try:
        data = _post(url, {"email": email.strip(), "password": password})
    except Exception as exc:
        raise MemberApiError(_err_msg(exc)) from exc
    tok = data.get("access_token") if isinstance(data, dict) else None
    if not tok:
        raise MemberApiError("登录失败：未返回凭证")
    return str(tok)


def bootstrap(site_url: str, token: str) -> dict:
    """登录后一次拿全：令牌 + 订阅状态 + 已订阅源的连接地址。"""
    url = site_url.rstrip("/") + "/api/client/bootstrap"
    try:
        return _get(url, token)
    except Exception as exc:
        raise MemberApiError(_err_msg(exc)) from exc


def restore(site_url: str, jwt: str) -> dict:
    """用本地缓存的 JWT 静默续期；失败抛 MemberApiError（调用方改弹登录框）。"""
    return bootstrap(site_url, jwt)
