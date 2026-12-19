"""验证快车道的核心时序: 开仓建 mapping -> 平仓/改SLTP 找到 mapping.

这是快车道唯一依赖内核状态的地方, 必须确保:
  1. 开仓事件的 position_id 会写进 mapping
  2. 平仓事件用同一个 position_id 能查到 mapping
  3. 幂等: 重复 open 事件不会建两个 mapping
"""
from __future__ import annotations

import sys
import tempfile
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.core import constants as C  # noqa: E402
from app.database.db import Database  # noqa: E402
from app.database.repository import Repository  # noqa: E402


@pytest.fixture
def repo():
    d = tempfile.mkdtemp(prefix="xcross_map_")
    db = Database(str(Path(d) / "data" / "copier.db"))
    r = Repository(db)
    # mapping 表有外键指向 terminals; 先建依赖行
    db.execute(
        "INSERT OR IGNORE INTO terminals(id,name,role,terminal_path,enabled) "
        "VALUES(?,?,?,?,?)",
        ("slave_1", "测试从账号", "SLAVE", "C:\\fake\\terminal.exe", 1))
    return r


def test_mapping_lifecycle(repo):
    tid = "slave_1"
    pos = 123456
    login = 555

    # 开仓成功后 on_action_result 建立 mapping
    repo.insert_mapping(
        master_login=login, master_position_id=pos, master_order_id=0,
        master_deal_id=9001, master_symbol="XAUUSD",
        slave_terminal_id=tid, slave_symbol="XAUUSDm",
        slave_position_id=777, slave_order_id=888,
        slave_volume_initial=0.1, slave_volume_current=0.1,
        status=C.MappingStatus.OPEN.value,
        open_price_master=2000.0, open_price_slave=2000.5,
        created_at_ms=1000,
    )

    # 平仓/改SLTP 用同一个 position_id + login 能查到
    m = repo.get_mapping(pos, tid, master_login=login)
    assert m is not None
    assert m["slave_position_id"] == 777
    assert m["status"] == C.MappingStatus.OPEN.value

    # 多主账号隔离: 不同 login 查不到
    m2 = repo.get_mapping(pos, tid, master_login=999)
    assert m2 is None

    # 平仓后状态更新
    repo.update_mapping(m["id"], status=C.MappingStatus.CLOSED.value,
                        slave_volume_current=0.0)
    m3 = repo.get_mapping(pos, tid, master_login=login)
    assert m3["status"] == C.MappingStatus.CLOSED.value


def test_event_idempotency(repo):
    ev = {
        "id": "evt1", "event_key": "OPEN:VPS01:123456:1",
        "type": C.EventType.POSITION_OPEN.value, "master_login": 555,
        "symbol": "XAUUSD", "position_id": 123456, "side": "BUY",
        "volume": 0.1, "price": 2000.0, "detected_at_ms": 1000,
    }
    assert repo.insert_event(ev) is True
    ev2 = dict(ev)
    ev2["id"] = "evt2"
    assert repo.insert_event(ev2) is False  # 重复 event_key 被拒


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
