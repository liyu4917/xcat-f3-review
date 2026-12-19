"""回归测试: relay 快车道 _dispatch_event 必须把 request_specs 发给 worker.

根因: 快车道 _dispatch_event 未处理 copy_engine 登记的 request_specs,
导致 specs_cache 永远为空, 所有开仓被静默跳过 (specs pending)。
此测试锁定修复, 防止再次回归。
"""
from types import SimpleNamespace
from unittest.mock import Mock

from app.controller import AppController
from app.ipc import protocol as P


def test_dispatch_event_sends_specs_request_on_missing_specs():
    """copy_engine 登记 request_specs 后, _dispatch_event 应发出 get_symbol_specs。"""
    sent = []

    fake_self = SimpleNamespace(
        copy_engine=SimpleNamespace(
            plan_and_dispatch=Mock(
                side_effect=lambda ev, snap, rts, send_fn, state, **kw: rts[0].setdefault(
                    "request_specs", []).append("XAUUSD") or "VERIFIED"
            )
        ),
        _send_action=Mock(
            side_effect=lambda tid, aid, atype, params: sent.append((atype, params)) or True
        ),
        store=SimpleNamespace(add_activity=Mock()),
        engine_state="RUNNING",
    )

    slave_rt = {"terminal_id": "slave1", "settings": {}, "snapshot": {}}
    ev = {"type": "POSITION_OPEN", "detected_at_ms": 1, "event_key": "K1"}

    AppController._dispatch_event(
        fake_self, ev, 111, [slave_rt], {"balance": 0.0, "equity": 0.0}
    )

    specs_reqs = [p for a, p in sent if a == P.ACT_GET_SYMBOL_SPECS]
    assert len(specs_reqs) == 1, f"期望发出 1 个 specs 请求, 实际 {sent}"
    assert "XAUUSD" in specs_reqs[0]["symbols"], f"请求未含 XAUUSD: {specs_reqs}"
    assert "request_specs" not in slave_rt, "request_specs 应被 pop 清空(避免重复发送)"
    print("  PASS: 快车道缺 specs 时正确发出 get_symbol_specs 请求")


def test_dispatch_event_no_specs_request_when_nothing_missing():
    """没有缺 specs 时不应发出多余请求。"""
    sent = []
    fake_self = SimpleNamespace(
        copy_engine=SimpleNamespace(plan_and_dispatch=Mock(return_value="QUEUED")),
        _send_action=Mock(
            side_effect=lambda tid, aid, atype, params: sent.append((atype, params)) or True
        ),
        store=SimpleNamespace(add_activity=Mock()),
        engine_state="RUNNING",
    )
    slave_rt = {"terminal_id": "slave1", "settings": {}, "snapshot": {}}
    ev = {"type": "POSITION_OPEN", "detected_at_ms": 1, "event_key": "K2"}

    AppController._dispatch_event(
        fake_self, ev, 111, [slave_rt], {"balance": 0.0, "equity": 0.0}
    )
    assert sent == [], f"不应有 specs 请求, 实际 {sent}"
    print("  PASS: 无缺失时不发多余请求")
