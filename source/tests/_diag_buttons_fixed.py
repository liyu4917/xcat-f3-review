"""Verify action-cell widgets survive repeated refreshes and stay clickable."""
import os
import sys
from unittest.mock import MagicMock

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from PySide6.QtWidgets import QApplication, QPushButton
from PySide6.QtTest import QTest
from PySide6.QtCore import Qt

from app.ui.main_window import MainWindow


class AutoDict(dict):
    def __getitem__(self, key):
        return self.get(key, 0)


class FakeStore:
    def get(self):
        s = AutoDict({
            "engine_state": "STOPPED", "master": None,
            "cross_link_up": False, "masters": [], "slaves": [], "alerts": [],
        })
        s["stats"] = AutoDict()
        return s

    def get_activity(self):
        return []


class FakeRepo:
    def get_master(self):
        return None

    def get_terminal(self, tid):
        return None

    def get_slave_settings(self, tid):
        return {}


ctrl = MagicMock()
ctrl.store = FakeStore()
ctrl.repo = FakeRepo()
ctrl.get_positions_view.return_value = []
ctrl.engine_state = "STOPPED"
ctrl.cross_mode = True

app = QApplication.instance() or QApplication(sys.argv)
w = MainWindow(ctrl)
# Stub dialogs so a real click doesn't open a modal dialog offscreen.
w._open_slave_settings = lambda tid: None
w._open_symbol_map = lambda tid: None
w._on_close_account = lambda tid, name: None
w._on_set_master = lambda tid: None
w._on_remove_terminal = lambda tid: None
w.controller.set_slave = lambda tid: None

tbl = w.tbl_slaves
col = w._slave_cols.index("col_actions")


def slave_rows(role="SLAVE"):
    return [
        {"terminal_id": "t1", "name": "A", "role": role, "connected": True,
         "copy_enabled": True, "login": 1},
        {"terminal_id": "t2", "name": "B", "role": "SLAVE", "connected": True,
         "copy_enabled": True, "login": 2},
    ]


w._refresh_slaves(slave_rows())
cell0 = tbl.cellWidget(0, col)
assert cell0 is not None
key0 = getattr(cell0, "_xcat_tid", None)
print("initial key:", key0)

for _ in range(10):
    w._refresh_slaves(slave_rows())
assert tbl.cellWidget(0, col) is cell0, "widget rebuilt on identical refresh"
print("widget reused across 10 refreshes: True")

btn = cell0.findChildren(QPushButton)[0]
hits = {"n": 0}
btn.clicked.connect(lambda: hits.__setitem__("n", hits["n"] + 1))
QTest.mousePress(btn, Qt.LeftButton)
for _ in range(5):
    w._refresh_slaves(slave_rows())
QTest.mouseRelease(btn, Qt.LeftButton)
print("click hits across refresh:", hits["n"])
assert hits["n"] == 1, "click lost during refresh"

w._refresh_slaves(slave_rows(role="MASTER"))
cell1 = tbl.cellWidget(0, col)
print("key after role change:", getattr(cell1, "_xcat_tid", None))
assert cell1 is not cell0, "widget not rebuilt on role change"
print("role change rebuilds widget: True")
print("ALL OK")
