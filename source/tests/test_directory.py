"""黄页服务单元测试: 登记/发现/过期/连接串拼接."""
import os
import tempfile
import time

from cross.directory import (
    DirectoryStore, build_connection_url, fetch_masters, make_handler,
    register_master, run_directory,
)
import threading


def test_register_and_list():
    with tempfile.TemporaryDirectory() as d:
        store = DirectoryStore(os.path.join(d, "dir.json"))
        r = store.register({
            "login": 40000001, "master_tid": "vps_master_40000001",
            "ip": "203.0.113.10", "port": 8766, "token": "abc",
            "source_id": "VPS_40000001",
        })
        assert r["ok"] is True and r["key"] == "vps_master_40000001"
        lst = store.list()
        assert len(lst) == 1
        assert lst[0]["login"] == 40000001
        assert lst[0]["ip"] == "203.0.113.10"


def test_expiry():
    with tempfile.TemporaryDirectory() as d:
        store = DirectoryStore(os.path.join(d, "dir.json"), ttl_sec=1)
        store.register({"login": 111, "master_tid": "m1", "ip": "1.2.3.4",
                        "port": 8766})
        assert len(store.list()) == 1
        time.sleep(1.2)
        assert len(store.list()) == 0


def test_build_url():
    assert build_connection_url({"ip": "1.2.3.4", "port": 8766}) == \
        "ws://1.2.3.4:8766"
    assert build_connection_url({"ip": "5.6.7.8", "port": 8766,
                                 "tls": True}) == "wss://5.6.7.8:8766"


def test_http_roundtrip():
    """真实起一个黄页 HTTP 服务, 验证上报+拉取往返."""
    import socket
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    with tempfile.TemporaryDirectory() as d:
        t = threading.Thread(
            target=run_directory,
            args=("127.0.0.1", port, os.path.join(d, "dir.json"), "admintok", 300),
            daemon=True)
        t.start()
        time.sleep(0.4)
        url = f"http://127.0.0.1:{port}"
        ok, err = register_master(url, {
            "login": 40000001, "master_tid": "vps_master_40000001",
            "ip": "203.0.113.10", "port": 8766, "token": "tk",
        }, admin_token="admintok")
        assert ok is True, err
        masters = fetch_masters(url)
        assert len(masters) == 1
        assert masters[0]["login"] == 40000001
        bad, _ = register_master(url, {"login": 1, "master_tid": "x"},
                                 admin_token="wrong")
        assert bad is False


def test_list_client_token_auth():
    """/list 加 client_token 后, 无 token 拉不到, 有 token 才能拉."""
    import socket
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    with tempfile.TemporaryDirectory() as d:
        t = threading.Thread(
            target=run_directory,
            args=("127.0.0.1", port, os.path.join(d, "dir.json"),
                  "admintok", 300, "clienttok"),
            daemon=True)
        t.start()
        time.sleep(0.4)
        url = f"http://127.0.0.1:{port}"
        register_master(url, {
            "login": 40000001, "master_tid": "vps1", "ip": "1.2.3.4",
            "port": 8766, "token": "tk",
        }, admin_token="admintok")
        # 无 token -> 空列表 (403 被 fetch 吞掉)
        assert fetch_masters(url) == []
        # 错误 token -> 空
        assert fetch_masters(url, client_token="wrong") == []
        # 正确 token -> 拿到
        got = fetch_masters(url, client_token="clienttok")
        assert len(got) == 1 and got[0]["master_tid"] == "vps1"
