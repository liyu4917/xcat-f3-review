"""P2 reconciler race-fix regression tests.

Root cause: reconciler marked a freshly opened slave copy as RECONCILE
("slave position missing") because the slave snapshot had not yet reflected
the new position during a fast open-then-flat burst. That dropped the copy
from the close batch, leaving a naked position.

Fix guards:
  1) freshness  - a stale snapshot is not proof of absence -> skip judgement
  2) grace      - a mapping younger than the grace window is not judged

Run: python -m pytest tests/test_reconciler_race_fix.py -v
"""
from __future__ import annotations

import sys
import tempfile
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.core import constants as C  # noqa: E402
from app.core.utils import now_ms  # noqa: E402
from app.database.db import Database  # noqa: E402
from app.database.repository import Repository  # noqa: E402
from app.engine.reconciler import Reconciler  # noqa: E402


@pytest.fixture
def repo():
    d = tempfile.mkdtemp(prefix="xcross_reconrace_")
    db = Database(str(Path(d) / "data" / "copier.db"))
    r = Repository(db)
    db.execute(
        "INSERT OR IGNORE INTO terminals(id,name,role,terminal_path,enabled) "
        "VALUES(?,?,?,?,?)",
        ("slave_1", "测试从账号", "SLAVE", "C:\\fake\\terminal.exe", 1))
    return r


def _mapping(repo, created_ms, spid=777, mid=1):
    repo.insert_mapping(
        master_login=100, master_position_id=555, master_order_id=None,
        master_deal_id=None, master_symbol="XAUUSD",
        slave_terminal_id="slave_1", slave_symbol="XAUUSD",
        slave_position_id=spid, slave_order_id=0,
        slave_volume_initial=0.1, slave_volume_current=0.1,
        status=C.MappingStatus.OPEN.value, created_at_ms=created_ms)


def _status(repo):
    return repo.db.query(
        "SELECT status,error_message FROM copy_mappings WHERE id=1")[0]


def test_fresh_mapping_absent_from_snapshot_stays_open(repo):
    """刚开的仓(宽限期内)即使快照里没有,也不得判 RECONCILE。"""
    _mapping(repo, created_ms=now_ms() - 5_000)  # 5s old, inside 60s grace
    rec = Reconciler(repo, lambda *a, **k: True)
    rec.cross_mode = True  # cross: skip master_gone branch
    # snapshot fresh now, but position 777 absent
    rt = {"slave_1": {"snapshot": {"positions": []}, "snapshot_ms": now_ms()}}
    findings = rec.run(100, {}, rt)
    assert _status(repo)["status"] == C.MappingStatus.OPEN.value, (
        f"fresh mapping must stay OPEN, got {_status(repo)}")
    assert any("RECONCILE-SKIP" in f for f in findings), findings


def test_old_mapping_absent_from_snapshot_goes_reconcile(repo):
    """老仓(超宽限期)快照里没有 -> 仍按原逻辑判 RECONCILE。"""
    _mapping(repo, created_ms=now_ms() - 600_000)  # 10min old
    rec = Reconciler(repo, lambda *a, **k: True)
    rec.cross_mode = True
    rt = {"slave_1": {"snapshot": {"positions": []}, "snapshot_ms": now_ms()}}
    rec.run(100, {}, rt)
    assert _status(repo)["status"] == C.MappingStatus.RECONCILE.value
    assert "slave position missing" in (_status(repo)["error_message"] or "")


def test_stale_snapshot_never_judges(repo):
    """过期快照(超新鲜度阈值)不可信 -> 老仓也不得判 RECONCILE。"""
    _mapping(repo, created_ms=now_ms() - 600_000)  # old enough to normally judge
    rec = Reconciler(repo, lambda *a, **k: True)
    rec.cross_mode = True
    stale_ms = now_ms() - 60_000  # 60s old snapshot > 10s threshold
    rt = {"slave_1": {"snapshot": {"positions": []}, "snapshot_ms": stale_ms}}
    rec.run(100, {}, rt)
    assert _status(repo)["status"] == C.MappingStatus.OPEN.value, (
        "stale snapshot must not drive a RECONCILE judgement")


def test_no_snapshot_ms_legacy_behaviour(repo):
    """未传 snapshot_ms 的老调用方: 新鲜度检查跳过, 宽限期仍生效。"""
    _mapping(repo, created_ms=now_ms() - 600_000)
    rec = Reconciler(repo, lambda *a, **k: True)
    rec.cross_mode = True
    rt = {"slave_1": {"snapshot": {"positions": []}}}  # no snapshot_ms
    rec.run(100, {}, rt)
    assert _status(repo)["status"] == C.MappingStatus.RECONCILE.value, (
        "legacy caller (no snapshot_ms) with old mapping -> legacy RECONCILE")
