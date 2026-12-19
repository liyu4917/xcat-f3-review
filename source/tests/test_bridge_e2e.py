"""本地端到端: 快车道事件 -> 真实 controller 内核 -> 生成下单动作.

用真实 AppController + 真实数据库, 但拦截 send_fn 不真下单.
验证: 开仓事件能按从账号配置生成正确的 ACTION.
"""
import tempfile

from app.controller import AppController, TerminalRuntime
from cross.protocol import EV_OPEN, to_v18_event


def test_bridge_open_generates_action():
    d = tempfile.mkdtemp(prefix="xc_bridge_")
    c = AppController(data_dir=d)
    c.initialize()

    c.repo.add_terminal("master1", "Master", "", 111,
                        server="Demo", role="MASTER")
    c.repo.add_terminal("slave1", "Slave", "", 222,
                        server="Demo", role="SLAVE")
    c.repo.update_slave_settings("slave1", copy_enabled=1,
                                 lot_mode="FIXED", fixed_lot=0.01)
    c.repo.update_slave_master_settings("slave1", "master1", copy_enabled=1)
    c.repo.set_signal_sources("slave1", ["master1"])

    # 重建运行时(和 initialize 一样)
    c.runtimes.clear()
    for row in c.repo.get_terminals():
        rt = TerminalRuntime(row)
        rt.row["settings"] = c.repo.get_slave_settings(rt.terminal_id)
        c.runtimes[rt.terminal_id] = rt

    rt = c.runtimes["slave1"]
    rt.specs_cache["XAUUSD"] = {
        "symbol": "XAUUSD", "trade_tick_size": 0.01,
        "trade_tick_value": 1.0, "volume_min": 0.01,
        "volume_max": 100.0, "volume_step": 0.01,
    }
    rt.snapshot = {
        "login": 222, "positions": [], "balance": 10000.0,
        "connected_to_broker": True, "terminal_trade_allowed": True,
    }
    rt.snapshot_ms = __import__("time").time() * 1000  # 新鲜快照
    rt.symbols = ["XAUUSD"]
    rt.row["account_currency"] = "USD"

    actions = []
    def fake_send(tid, aid, atype, params):
        actions.append((tid, atype, params))
        return True

    ev = to_v18_event({
        "type": EV_OPEN, "event_key": "OPEN:VPS01:1:900001",
        "position_id": 700001, "deal_ticket": 900001,
        "volume": 0.1, "price": 2000.0, "sl": 0.0, "tp": 0.0,
        "side": "BUY", "symbol": "XAUUSD", "source_id": "VPS01",
        "master_login": 111,
    }, master_login=111)

    slave_rts = c._active_slave_runtimes("master1")
    assert len(slave_rts) == 1, f"期望1个从账号, 得到 {len(slave_rts)}"
    slave_rts[0]["snapshot_age_ms"] = 0  # 新鲜

    state = c.copy_engine.plan_and_dispatch(
        ev, {"login": 111, "balance": 10000.0, "equity": 10000.0},
        slave_rts, fake_send, "RUNNING",
        master_balance=10000.0, master_equity=10000.0)

    print("  event state:", state)
    print("  actions:", [(t, a) for t, a, _ in actions])
    assert len(actions) >= 1, f"未生成下单动作 (state={state})"
    print(f"  PASS: 生成 {len(actions)} 个动作, 首个类型={actions[0][1]}")
