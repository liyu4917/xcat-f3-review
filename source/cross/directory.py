"""XCAT-Cross 黄页 (Directory): 主账号地址登记与发现服务.

定位: 只存"地址+token"这类连接信息, 不中转任何交易信号.
信号仍是 VPS relay 直连本地 bridge, 延迟/隐私不受影响.

拓扑:
  relay 启动 -> POST /register {login, ip, port, token, source_id, master_tid}
  本地端启动 -> GET  /list     -> 得到所有主账号连接信息 -> 界面显示/勾选

特点:
  - 纯标准库 http.server, 零第三方依赖, 占用极小
  - 条目带 TTL (默认 5 分钟), relay 定期续约; 超时自动过期, 避免僵尸地址
  - 可选 admin_token 保护写入 (防止任何人往黄页塞假地址)
  - 数据落 JSON 文件, 服务重启不丢

运行: python -m cross.directory --config directory.json
"""
from __future__ import annotations

import argparse
import json
import logging
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Optional

log = logging.getLogger("cross.directory")

DEFAULT_TTL_SEC = 300


class DirectoryStore:
    """线程安全的黄页存储 (内存 + 文件持久化)."""

    def __init__(self, path: str, ttl_sec: int = DEFAULT_TTL_SEC):
        self.path = Path(path)
        self.ttl = ttl_sec
        self._lock = threading.RLock()
        self._items: dict[str, dict] = {}
        self._load()

    def _load(self) -> None:
        try:
            if self.path.exists():
                data = json.loads(self.path.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    self._items = data
        except Exception as exc:
            log.warning("读取黄页数据失败: %s", exc)

    def _save(self) -> None:
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.path.write_text(
                json.dumps(self._items, ensure_ascii=False, indent=2),
                encoding="utf-8")
        except Exception as exc:
            log.warning("保存黄页数据失败: %s", exc)

    def register(self, item: dict) -> dict:
        """登记/续约一个主账号. key 用 master_tid 或 login."""
        with self._lock:
            key = str(item.get("master_tid") or item.get("login") or "").strip()
            if not key:
                return {"ok": False, "error": "missing login/master_tid"}
            rec = dict(item)
            rec["updated_at"] = int(time.time())
            self._items[key] = rec
            self._prune()
            self._save()
            log.info("登记主账号: %s ip=%s port=%s", key,
                     rec.get("ip"), rec.get("port"))
            return {"ok": True, "key": key}

    def _prune(self) -> None:
        now = int(time.time())
        expired = [k for k, v in self._items.items()
                   if now - int(v.get("updated_at", 0)) >= self.ttl]
        for k in expired:
            del self._items[k]
            log.info("清除过期条目: %s", k)

    def list(self) -> list[dict]:
        with self._lock:
            self._prune()
            return [dict(v) for v in self._items.values()]


def make_handler(store: DirectoryStore, admin_token: str,
                 client_token: str = ""):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            log.debug("http: " + fmt, *args)

        def _send(self, code: int, payload: dict) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _read_json(self) -> Optional[dict]:
            try:
                n = int(self.headers.get("Content-Length", 0))
                return json.loads(self.rfile.read(n).decode("utf-8"))
            except Exception:
                return None

        def do_GET(self) -> None:
            if self.path.startswith("/health"):
                self._send(200, {"ok": True, "ts": int(time.time())})
                return
            if self.path.startswith("/list") or self.path == "/":
                # /list 鉴权: 防止任何人知道黄页地址就拉走全部 IP+token.
                # client_token 为空时保持旧行为 (向后兼容已有部署).
                if client_token:
                    supplied = (self.headers.get("X-Client-Token", "")
                                or self.headers.get("Authorization", ""))
                    if supplied.startswith("Bearer "):
                        supplied = supplied[7:]
                    if supplied != client_token:
                        self._send(403, {"ok": False,
                                         "error": "bad client_token"})
                        return
                self._send(200, {"ok": True, "masters": store.list()})
            else:
                self._send(404, {"ok": False, "error": "not found"})

        def do_POST(self) -> None:
            if not self.path.startswith("/register"):
                self._send(404, {"ok": False, "error": "not found"})
                return
            data = self._read_json() or {}
            if admin_token and str(data.get("admin_token", "")) != admin_token:
                self._send(403, {"ok": False, "error": "bad admin_token"})
                return
            # 校验通过后立即剔除 admin_token, 绝不存入/下发 (防泄露)
            data.pop("admin_token", None)
            # 用请求来源 IP 作为默认 ip (relay 可不填 ip, 黄页自动记录)
            if not data.get("ip"):
                data["ip"] = self.client_address[0]
            result = store.register(data)
            self._send(200 if result.get("ok") else 400, result)
    return Handler


def run_directory(host: str, port: int, data_file: str,
                  admin_token: str = "", ttl_sec: int = DEFAULT_TTL_SEC,
                  client_token: str = "") -> None:
    store = DirectoryStore(data_file, ttl_sec)
    handler = make_handler(store, admin_token, client_token)
    srv = ThreadingHTTPServer((host, port), handler)
    log.info("XCAT-Cross 黄页监听 http://%s:%d  (ttl=%ds)", host, port, ttl_sec)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.shutdown()


# ---- 客户端 (relay 上报 / 本地端拉取) ----
def register_master(url: str, item: dict, admin_token: str = "",
                    timeout: float = 3.0) -> tuple[bool, str]:
    """relay 调用: 上报自己的连接信息."""
    import urllib.request
    payload = dict(item)
    if admin_token:
        payload["admin_token"] = admin_token
    try:
        req = urllib.request.Request(
            url.rstrip("/") + "/register",
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            result = json.loads(resp.read().decode("utf-8"))
            return bool(result.get("ok")), str(result.get("error", ""))
    except Exception as exc:
        return False, str(exc)


def fetch_masters(url: str, timeout: float = 3.0,
                  client_token: str = "") -> list[dict]:
    """本地端调用: 拉取所有可用主账号连接信息 (可选 client_token 鉴权)."""
    import urllib.request
    try:
        req = urllib.request.Request(
            url.rstrip("/") + "/list",
            headers={"X-Client-Token": client_token} if client_token else {})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return list(data.get("masters", [])) if data.get("ok") else []
    except Exception as exc:
        log.debug("拉取黄页失败: %s", exc)
        return []


def build_connection_url(master: dict) -> str:
    """把黄页条目拼成 receiver.json 可用的 ws URL."""
    ip = master.get("ip") or "127.0.0.1"
    port = int(master.get("port") or 8766)
    scheme = "wss" if master.get("tls") else "ws"
    return f"{scheme}://{ip}:{port}"


def main() -> None:
    parser = argparse.ArgumentParser(description="XCAT-Cross Directory (yellow pages)")
    parser.add_argument("--config", default="directory.json")
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = {}
    p = Path(args.config)
    if p.exists():
        cfg = json.loads(p.read_text(encoding="utf-8"))
    run_directory(
        host=cfg.get("host", "0.0.0.0"),
        port=int(cfg.get("port", 8790)),
        data_file=cfg.get("data_file", "directory_data.json"),
        admin_token=cfg.get("admin_token", ""),
        ttl_sec=int(cfg.get("ttl_sec", DEFAULT_TTL_SEC)),
        client_token=cfg.get("client_token", ""),
    )


if __name__ == "__main__":
    main()
