"""离屏 UI 冒烟: 验证深空蓝主题/标题/免责声明栏/挂单禁用渲染无异常."""
import os
import sys
from unittest.mock import MagicMock

os.environ["QT_QPA_PLATFORM"] = "offscreen"
from PySide6.QtWidgets import QApplication

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.ui import theme, i18n
from app.ui.main_window import MainWindow, DISCLAIMER_BRIEF, DISCLAIMER_FULL

app = QApplication.instance() or QApplication(sys.argv)
app.setStyleSheet(theme.QSS)


class AutoDict(dict):
    def __getitem__(self, key):
        return self.get(key, 0)


class FakeStore:
    def get(self):
        s = AutoDict({
            "engine_state": "STOPPED", "master": None,
            "cross_link_up": False, "masters": [], "slaves": [],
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


ctrl = MagicMock()
ctrl.store = FakeStore()
ctrl.repo = FakeRepo()
ctrl.get_positions_view.return_value = []
ctrl.engine_state = "STOPPED"
ctrl.cross_mode = True

win = MainWindow(ctrl)
win.resize(1280, 800)
win.show()
app.processEvents()

assert win.windowTitle() == "XCAT-Cross Copy", win.windowTitle()
assert theme.ACCENT == "#3b82f6", theme.ACCENT
assert "QQ:158324917" in DISCLAIMER_BRIEF
assert "软件联系：QQ:158324917" in DISCLAIMER_FULL
assert "XCAT 仅提供交易信号传输" in DISCLAIMER_FULL
assert "（CROSS 快车道暂不支持挂单跟单）" in i18n.tr("pending_cross_unsupported")

shot = os.path.join(os.path.dirname(__file__), "_ui_smoke.png")
win.grab().save(shot)
print("UI SMOKE OK, title=", win.windowTitle())
print("screenshot:", shot)
