"""离屏诊断: 验证 200ms 刷新是否导致表格按钮点击丢失."""
import os
import sys
from unittest.mock import MagicMock

os.environ["QT_QPA_PLATFORM"] = "offscreen"
from PySide6.QtWidgets import QApplication, QPushButton

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.ui import theme
from app.ui.main_window import MainWindow


class AutoDict(dict):
    def __getitem__(self, key):
        return self.get(key, 0)


class FakeStore:
    def __init__(self):
        self.slaves = []
        self.masters = []

    def get(self):
        s = AutoDict({
            "engine_state": "RUNNING",
            "master": None,
            "masters": self.masters,
            "slaves": self.slaves,
            "alerts": [],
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


app = QApplication.instance() or QApplication(sys.argv)
app.setStyleSheet(theme.QSS)

store = FakeStore()
ctrl = MagicMock()
ctrl.store = store
ctrl.repo = FakeRepo()
ctrl.get_positions_view.return_value = []
ctrl.engine_state = "RUNNING"
ctrl.cross_mode = True

win = MainWindow(ctrl)
win.resize(1280, 800)
win.show()

store.slaves = [{
    "terminal_id": "S1", "name": "slave1", "login": 40021868,
    "server": "VPS", "connected": True, "copy_enabled": True,
    "role": "slave", "snapshot": {}, "signal_sources": [],
}]
store.masters = [{
    "terminal_id": "M1", "name": "VPS主", "login": 40035931,
    "connected": True, "signal_paused": False, "snapshot": {},
}]

# 手动刷新一次，找到按钮对象
win.refresh()
app.processEvents()

tbl = win.tbl_slaves
btn = None
for c in range(tbl.columnCount()):
    w = tbl.cellWidget(0, c)
    if w is None:
        continue
    for b in w.findChildren(QPushButton):
        if "全平" in b.text() or "CLOSE" in b.text():
            btn = b
            break
    if btn:
        break

print("btn found:", btn is not None, btn.text() if btn else "")
if btn is None:
    sys.exit(2)

# 记录旧按钮对象，触发一次 refresh（模拟 200ms 定时器）
old = btn
clicked = {"n": 0}
old.clicked.connect(lambda: clicked.__setitem__("n", clicked["n"] + 1))

win.refresh()
app.processEvents()

new = None
for c in range(tbl.columnCount()):
    w = tbl.cellWidget(0, c)
    if w is None:
        continue
    for b in w.findChildren(QPushButton):
        if "全平" in b.text() or "CLOSE" in b.text():
            new = b
            break
    if new:
        break

print("old is new:", old is new)
print("old still in widget tree:", old.parent() is not None)

# 模拟点击"旧按钮"（用户在刷新前按下，刷新后抬起）
old.click()
print("old.click() -> clicked:", clicked["n"])

if new is not None:
    new.connect(lambda: None)
    new.click()
    print("new.click() -> clicked:", clicked["n"])
