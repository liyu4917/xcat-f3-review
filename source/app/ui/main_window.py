"""Main dashboard window: minimal, dark, fast. UI never blocks: a QTimer
pulls precomputed state from StateStore every 200ms."""
from __future__ import annotations

import os
import time
from typing import Optional

from PySide6.QtCore import Qt, QTimer
from PySide6.QtGui import QColor, QIcon, QPixmap
from PySide6.QtWidgets import (
    QAbstractItemView, QComboBox, QFileDialog, QGridLayout,
    QFrame, QHBoxLayout, QHeaderView, QLabel,
    QListWidget, QListWidgetItem, QMainWindow, QMenu, QMessageBox, QPushButton,
    QSplitter, QTableWidget, QTableWidgetItem, QVBoxLayout, QWidget,
)

from app.core import constants as C
from app.core.utils import resource_path
from app.ui import i18n
from app.ui import theme
# 免责声明: 底部一行精简版 + 点击弹出全文
DISCLAIMER_BRIEF = (
    "免责声明：XCAT 仅提供信号传输与技术服务，不提供投资建议或收益保证 · "
    "交易有风险，盈亏自负 · 软件联系：QQ:158324917  （点击看全文）"
)
# 控制栏右侧绿亮标语
MOTTO_TEXT = "华尔街没有新鲜事，交易不一定适合你，但要学会跟对优秀交易者"
DISCLAIMER_FULL = (
    "XCAT 仅提供交易信号传输、账户跟单及相关软件技术服务，不提供投资建议、"
    "交易指导或收益保证。用户应独立判断、自主决策并承担盈亏及风险。"
    "跟单执行可能受市场波动、流动性、交易商规则、网络环境、终端运行状态及"
    "软件技术因素影响，实际成交价格、手数和结果可能与信号源存在差异。\n\n"
    "本软件免费提供，不收取任何费用。\n\n"
    "软件联系：QQ:158324917"
)

from app.ui.dialogs import (AppSettingsDialog, AddTerminalDialog,
                            MasterStrategyDialog, SlaveSettingsDialog,
                            SymbolMapDialog)


def _fmt(v, digits=2):
    if v is None:
        return i18n.tr("no_data")
    try:
        return f"{float(v):,.{digits}f}"
    except (TypeError, ValueError):
        return str(v)


class MainWindow(QMainWindow):
    REFRESH_MS = 200

    def __init__(self, controller):
        super().__init__()
        self.controller = controller
        self.setWindowTitle(i18n.tr("app_title"))
        ico_path = resource_path(
            os.path.join("app", "ui", "assets", "xcat.ico"))
        if os.path.exists(ico_path):
            self.setWindowIcon(QIcon(ico_path))
        self.resize(1280, 800)
        self.setMinimumSize(1000, 640)
        self._positions_filter_tid: Optional[str] = None

        root = QWidget(objectName="root")
        self.setCentralWidget(root)
        layout = QVBoxLayout(root)
        layout.setContentsMargins(12, 10, 12, 10)
        layout.setSpacing(10)

        layout.addLayout(self._build_top_bar())
        layout.addLayout(self._build_control_bar())
        layout.addWidget(self._build_alerts())
        layout.addWidget(self._build_master_card())
        layout.addWidget(self._build_slave_section(), stretch=5)
        bottom = QSplitter(Qt.Horizontal)
        bottom.addWidget(self._build_positions_section())
        bottom.addWidget(self._build_activity_section())
        bottom.setSizes([820, 420])
        layout.addWidget(bottom, stretch=6)
        layout.addLayout(self._build_disclaimer_bar())

        self._timer = QTimer(self)
        self._timer.setInterval(self.REFRESH_MS)
        self._timer.timeout.connect(self.refresh)
        self._timer.start()
        self.refresh()

    # ------------------------------------------------------------------
    # UI construction
    # ------------------------------------------------------------------

    def _build_disclaimer_bar(self) -> QHBoxLayout:
        """底部一行免责声明, 点击弹出全文."""
        bar = QHBoxLayout()
        bar.setContentsMargins(2, 0, 2, 0)
        lbl = QLabel(DISCLAIMER_BRIEF)
        lbl.setStyleSheet(
            "color: #6b7d99; font-size: 11px; background: transparent;")
        lbl.setCursor(Qt.PointingHandCursor)
        lbl.setToolTip("点击查看完整免责声明")
        lbl.mousePressEvent = lambda _e: self._show_disclaimer()
        bar.addWidget(lbl)
        return bar

    def _show_disclaimer(self) -> None:
        QMessageBox.information(self, "免责声明 / Disclaimer", DISCLAIMER_FULL)

    def _chip(self, text: str, kind: str = "chip") -> QLabel:
        lbl = QLabel(text, objectName=kind)
        return lbl

    def _build_top_bar(self) -> QHBoxLayout:
        bar = QHBoxLayout()
        # XCAT brand logo + product name
        logo = QLabel()
        pm = QPixmap(resource_path(
            os.path.join("app", "ui", "assets", "xcat_logo.png")))
        if not pm.isNull():
            logo.setPixmap(pm.scaledToHeight(34, Qt.SmoothTransformation))
        logo.setToolTip("XCAT-Cross Copy")
        bar.addWidget(logo)
        bar.addSpacing(6)
        title = QLabel("XCAT-Cross Copy", objectName="title")
        bar.addWidget(title)
        bar.addSpacing(12)
        self.chip_engine = self._chip("")
        bar.addWidget(self.chip_engine)
        self.chip_master = self._chip("")
        bar.addWidget(self.chip_master)
        bar.addSpacing(8)
        self.lbl_lang = QLabel(i18n.tr("language") + ":")
        self.combo_lang = QComboBox()
        self.combo_lang.addItem("中文", "zh")
        self.combo_lang.addItem("فارسی", "fa")
        self.combo_lang.addItem("English", "en")
        self.combo_lang.setCurrentIndex({"zh": 0, "fa": 1, "en": 2}.get(i18n.LANG, 0))
        self.combo_lang.currentIndexChanged.connect(self._on_lang_change)
        bar.addWidget(self.lbl_lang)
        bar.addWidget(self.combo_lang)
        # 会员状态：邮箱 + 徽章（登录后自动展示，客户无感）
        self.lbl_member_email = QLabel("")
        self.lbl_member_email.setStyleSheet(f"color: {theme.TEXT_DIM};")
        bar.addWidget(self.lbl_member_email)
        self.chip_member = QLabel("")
        self.chip_member.setObjectName("chipGreen")
        bar.addWidget(self.chip_member)
        self._apply_member_info()
        btn_settings = QPushButton(i18n.tr("app_settings"), objectName="flat")
        btn_settings.clicked.connect(self._open_app_settings)
        bar.addWidget(btn_settings)
        btn_logs = QPushButton(i18n.tr("export_logs"), objectName="flat")
        btn_logs.clicked.connect(self._export_logs)
        bar.addWidget(btn_logs)
        # 统计条紧跟按钮区, 剩余空白推到最右, 不再贴标语右边缘
        self.chip_stats = self._chip("")
        bar.addWidget(self.chip_stats)
        bar.addStretch(1)
        return bar

    def _build_control_bar(self) -> QHBoxLayout:
        bar = QHBoxLayout()
        # Three state-toggle buttons. Button text reflects the CURRENT state
        # and clicking it performs the opposite action:
        #   START/STOP, PAUSE/RESUME, EMERGENCY/CLEAR
        self.btn_copy_toggle = QPushButton(i18n.tr("start_copying_toggle"))
        self.btn_copy_toggle.clicked.connect(self._on_copy_toggle)
        bar.addWidget(self.btn_copy_toggle)
        self.btn_pause_toggle = QPushButton(i18n.tr("resume_copying"))
        self.btn_pause_toggle.clicked.connect(self._on_pause_toggle)
        bar.addWidget(self.btn_pause_toggle)
        self.btn_emergency = QPushButton(i18n.tr("emergency_stop"))
        self.btn_emergency.clicked.connect(self._on_emergency)
        bar.addWidget(self.btn_emergency)
        # legacy aliases used by other code paths
        self.btn_start = self.btn_copy_toggle
        self.btn_pause = self.btn_pause_toggle
        self.btn_resume = self.btn_pause_toggle
        self.btn_stop = self.btn_copy_toggle
        self.btn_close_copied = QPushButton(i18n.tr("close_copied"))
        self.btn_close_copied.clicked.connect(self._on_close_copied)
        bar.addWidget(self.btn_close_copied)
        btn_add = QPushButton("+ " + i18n.tr("add_terminal"))
        btn_add.clicked.connect(self._on_add_terminal)
        bar.addWidget(btn_add)
        # 会员站入口（金色高亮，显眼位置）：订阅/续费/余额/优惠都在这。
        self.btn_member_site = QPushButton("会员站 ↗")
        self.btn_member_site.setObjectName("gold")
        self.btn_member_site.setToolTip("打开会员站 xcatfx.com（订阅/续费/余额/优惠）")
        self.btn_member_site.clicked.connect(self._open_member_site)
        bar.addWidget(self.btn_member_site)
        bar.addStretch(1)
        # Green tagline in the empty space to the right of the button row.
        # Word-wrap keeps it on the same row when there's room and lets it
        # shrink instead of squeezing the buttons on narrow windows.
        self.lbl_tagline = QLabel(MOTTO_TEXT)
        self.lbl_tagline.setWordWrap(False)
        self.lbl_tagline.setAlignment(Qt.AlignLeft | Qt.AlignVCenter)
        self.lbl_tagline.setStyleSheet(
            f"color: {theme.GREEN}; "
            f"font-family: 'KaiTi', '楷体', 'STKaiti', '华文楷书', 'SimSun'; "
            f"font-size: 17px; font-weight: 700; "
            f"background: transparent; padding-left: 8px;")
        self.lbl_tagline.setToolTip(MOTTO_TEXT)
        bar.addWidget(self.lbl_tagline, stretch=1)
        return bar

    def _apply_member_info(self):
        """从 controller.member_info 读取登录状态并展示；未登录留空。"""
        info = getattr(self.controller, "member_info", None) or {}
        email = str(info.get("email") or "")
        if email:
            self.lbl_member_email.setText(email)
        if info.get("need_subscribe"):
            self.chip_member.setObjectName("chipYellow")
            self.chip_member.setText("未订阅 · 只读")
            self.chip_member.setStyleSheet("")
            self.chip_member.style().unpolish(self.chip_member)
            self.chip_member.style().polish(self.chip_member)
        elif info.get("subscribed"):
            self.chip_member.setObjectName("chipGreen")
            self.chip_member.setText("会员 · 已订阅")
            self.chip_member.setStyleSheet("")
            self.chip_member.style().unpolish(self.chip_member)
            self.chip_member.style().polish(self.chip_member)

    def _open_member_site(self):
        from PySide6.QtGui import QDesktopServices
        from PySide6.QtCore import QUrl
        info = getattr(self.controller, "member_info", None) or {}
        url = str(info.get("member_site_url") or "https://xcatfx.com")
        QDesktopServices.openUrl(QUrl(url))

    def _build_alerts(self) -> QFrame:
        frame = QFrame(objectName="card")
        lay = QHBoxLayout(frame)
        lay.setContentsMargins(10, 6, 10, 6)
        self.lbl_alerts = QLabel("")
        self.lbl_alerts.setStyleSheet(f"color: {theme.RED}; background: transparent;")
        self.lbl_alerts.setWordWrap(True)
        lay.addWidget(self.lbl_alerts, 1)
        btn = QPushButton(i18n.tr("dismiss_alerts"), objectName="flat")
        btn.clicked.connect(self._clear_alerts)
        lay.addWidget(btn)
        frame.setVisible(False)
        self.alerts_frame = frame
        return frame

    def _build_master_card(self) -> QFrame:
        """Master accounts as a one-row-per-account table (multi-master)."""
        frame = QFrame(objectName="card")
        lay = QVBoxLayout(frame)
        lay.setContentsMargins(10, 8, 10, 8)
        head = QHBoxLayout()
        self.lbl_master_title = QLabel(i18n.tr("master"), objectName="title")
        self.lbl_master_title.setStyleSheet(f"color: {theme.GREEN};")
        head.addWidget(self.lbl_master_title)
        head.addStretch(1)
        lay.addLayout(head)

        cols = ["col_name", "col_login", "col_connection", "col_signal",
                "col_server", "col_pl", "col_positions",
                "col_balance", "col_equity", "col_free_margin",
                "col_margin", "col_actions"]
        self.tbl_masters = QTableWidget(0, len(cols))
        self.tbl_masters.setHorizontalHeaderLabels([i18n.tr(c) for c in cols])
        self.tbl_masters.verticalHeader().setVisible(False)
        # No row selection highlight: Qt would repaint every cell foreground
        # white when a row is selected, destroying the per-cell status colors
        # (green CONNECTED / red loss, etc.). Nothing depends on row selection.
        self.tbl_masters.setSelectionMode(QAbstractItemView.NoSelection)
        self.tbl_masters.setShowGrid(False)
        # Scrollbars: vertical appears when there are many accounts, horizontal
        # when the columns are wider than the viewport. Never disable them.
        self.tbl_masters.setVerticalScrollBarPolicy(Qt.ScrollBarAsNeeded)
        self.tbl_masters.setHorizontalScrollBarPolicy(Qt.ScrollBarAsNeeded)
        self.tbl_masters.setContextMenuPolicy(Qt.CustomContextMenu)
        self.tbl_masters.customContextMenuRequested.connect(
            self._on_master_context_menu)
        self.tbl_masters.setEditTriggers(QAbstractItemView.NoEditTriggers)
        self.tbl_masters.setAlternatingRowColors(True)
        header = self.tbl_masters.horizontalHeader()
        # Every column is drag-resizable by the user; sensible initial widths
        # keep names/logins from being squeezed into "M..." ellipses.
        header.setSectionResizeMode(QHeaderView.Interactive)
        master_widths = {
            "col_name": 130, "col_login": 100, "col_connection": 90,
            "col_signal": 100, "col_server": 120, "col_balance": 110,
            "col_equity": 105, "col_free_margin": 115, "col_margin": 90,
            "col_pl": 85, "col_positions": 75, "col_actions": 190,
        }
        for col_name, width in master_widths.items():
            self.tbl_masters.setColumnWidth(cols.index(col_name), width)
        self.tbl_masters.setMinimumHeight(120)
        lay.addWidget(self.tbl_masters)
        self._master_cols = cols
        # Kept for code that still reads legacy labels (no crash).
        self.lbl_master_name = QLabel("—")
        self.lbl_master_conn = QLabel("")
        self.master_fields = {}
        self.master_frame = frame
        return frame

    def _build_slave_section(self) -> QFrame:
        frame = QFrame(objectName="card")
        lay = QVBoxLayout(frame)
        lay.setContentsMargins(10, 8, 10, 8)
        self.lbl_slaves_title = QLabel(i18n.tr("slaves"), objectName="title")
        lay.addWidget(self.lbl_slaves_title)
        # Connection + start switch sit right after the account/login so the
        # two most important states are always visible without scrolling.
        # P/L and positions are the most important columns: put them right
        # after the account/connection state so they are always visible even
        # when the wide table needs horizontal scrolling.
        cols = ["col_name", "col_login", "col_sources",
                "col_connection", "col_copy",
                "col_pl", "col_positions",
                "col_server", "col_balance", "col_equity",
                "col_free_margin", "col_margin", "col_margin_level",
                "col_currency", "col_errors", "col_updated", "col_latency",
                "col_actions"]
        self.tbl_slaves = QTableWidget(0, len(cols))
        self.tbl_slaves.setHorizontalHeaderLabels([i18n.tr(c) for c in cols])
        self.tbl_slaves.verticalHeader().setVisible(False)
        # Same as masters: keep status colors stable on click.
        self.tbl_slaves.setSelectionMode(QAbstractItemView.NoSelection)
        self.tbl_slaves.setShowGrid(False)
        self.tbl_slaves.setVerticalScrollBarPolicy(Qt.ScrollBarAsNeeded)
        self.tbl_slaves.setHorizontalScrollBarPolicy(Qt.ScrollBarAsNeeded)
        self.tbl_slaves.setContextMenuPolicy(Qt.CustomContextMenu)
        self.tbl_slaves.customContextMenuRequested.connect(
            self._on_slave_context_menu)
        self.tbl_slaves.setEditTriggers(QAbstractItemView.NoEditTriggers)
        self.tbl_slaves.setAlternatingRowColors(True)
        header = self.tbl_slaves.horizontalHeader()
        # All columns drag-resizable; actions packs several compact buttons so
        # it gets a wider initial width. Horizontal scrollbar handles the rest.
        header.setSectionResizeMode(QHeaderView.Interactive)
        slave_widths = {
            "col_name": 95, "col_login": 88, "col_connection": 78,
            "col_copy": 72, "col_pl": 92, "col_positions": 66,
            "col_sources": 92, "col_server": 92,
            "col_balance": 80, "col_equity": 78, "col_free_margin": 88,
            "col_margin": 70, "col_margin_level": 74,
            "col_currency": 58, "col_errors": 46, "col_updated": 58,
            "col_latency": 58, "col_actions": 310,
        }
        for col_name, width in slave_widths.items():
            self.tbl_slaves.setColumnWidth(cols.index(col_name), width)
        self.tbl_slaves.setMinimumHeight(180)
        lay.addWidget(self.tbl_slaves)
        self._slave_cols = cols
        return frame

    def _build_positions_section(self) -> QFrame:
        frame = QFrame(objectName="card")
        lay = QVBoxLayout(frame)
        lay.setContentsMargins(10, 8, 10, 8)
        head = QHBoxLayout()
        self.lbl_positions_title = QLabel(i18n.tr("live_positions"),
                                          objectName="title")
        head.addWidget(self.lbl_positions_title)
        head.addStretch(1)
        self.lbl_filter = QLabel(i18n.tr("filter_account"))
        self.combo_filter = QComboBox()
        self.combo_filter.currentIndexChanged.connect(self._on_filter_change)
        head.addWidget(self.lbl_filter)
        head.addWidget(self.combo_filter)
        lay.addLayout(head)

        cols = ["col_account", "col_role", "col_symbol", "col_ticket",
                "col_type", "col_volume", "col_open_price",
                "col_current_price", "col_sl", "col_tp", "col_profit",
                "col_swap", "col_copy_status", "col_master_ref"]
        self.tbl_positions = QTableWidget(0, len(cols))
        self.tbl_positions.setHorizontalHeaderLabels([i18n.tr(c) for c in cols])
        self.tbl_positions.verticalHeader().setVisible(False)
        # Same: profit/loss colors must not be overwritten by selection.
        self.tbl_positions.setSelectionMode(QAbstractItemView.NoSelection)
        self.tbl_positions.setEditTriggers(QAbstractItemView.NoEditTriggers)
        self.tbl_positions.setAlternatingRowColors(True)
        self.tbl_positions.horizontalHeader().setSectionResizeMode(
            QHeaderView.ResizeToContents)
        self.tbl_positions.setMaximumHeight(260)
        lay.addWidget(self.tbl_positions)
        self._positions_cols = cols
        return frame

    def _build_activity_section(self) -> QFrame:
        frame = QFrame(objectName="card")
        lay = QVBoxLayout(frame)
        lay.setContentsMargins(10, 8, 10, 8)
        self.lbl_activity_title = QLabel(i18n.tr("live_activity"),
                                         objectName="title")
        lay.addWidget(self.lbl_activity_title)
        self.list_activity = QListWidget()
        lay.addWidget(self.list_activity)
        return frame

    # ------------------------------------------------------------------
    # refresh
    # ------------------------------------------------------------------

    def refresh(self) -> None:
        state = self.controller.store.get()
        activity = self.controller.store.get_activity()
        engine = state["engine_state"]
        stats = state["stats"]

        self._set_engine_ui(engine)
        # chips
        master = state["master"]
        masters = state.get("masters") or ([master] if master else [])
        connected_masters = sum(1 for m in masters if m.get("connected"))
        if masters and connected_masters == len(masters):
            self.chip_master.setText(
                f"{i18n.tr('master_connected')} ×{len(masters)}"
                if len(masters) > 1 else i18n.tr("master_connected"))
            self.chip_master.setObjectName("chipGreen")
        elif connected_masters > 0:
            self.chip_master.setText(
                f"{i18n.tr('master')} {connected_masters}/{len(masters)}")
            self.chip_master.setObjectName("chipGreen")
        else:
            self.chip_master.setText(i18n.tr("master_disconnected"))
            self.chip_master.setObjectName("chipRed")
        self.chip_master.setStyleSheet(
            f"QLabel#chipGreen {{ background-color: rgba(57,211,83,0.12);"
            f" border: 1px solid {theme.GREEN_DIM}; color: {theme.GREEN};"
            f" border-radius: 10px; padding: 4px 12px; }}"
            f"QLabel#chipRed {{ background-color: rgba(248,81,73,0.12);"
            f" border: 1px solid {theme.RED}; color: {theme.RED};"
            f" border-radius: 10px; padding: 4px 12px; }}")
        lat = _fmt(stats.get("avg_copy_ms"), 1)
        p95 = _fmt(stats.get("p95_copy_ms"), 1)
        self.chip_stats.setText(
            f"{i18n.tr('accounts')} {stats['accounts_total']}"
            f" · {i18n.tr('connected')} {stats['accounts_connected']}"
            f" · {i18n.tr('active_slaves')} {stats['slaves_active']}"
            f" · {i18n.tr('copied')} {stats['copied_total']}"
            f" · {i18n.tr('failed')} {stats['failed_total']}"
            f" · {i18n.tr('avg_latency')} {lat}ms"
            f" · {i18n.tr('p95_latency')} {p95}ms")

        # alerts
        alerts = state.get("alerts") or []
        self.alerts_frame.setVisible(bool(alerts))
        if alerts:
            self.lbl_alerts.setText("  |  ".join(alerts[-3:]))

        # master card
        self._refresh_master(master, masters)

        # slaves table
        self._refresh_slaves(state["slaves"])

        # positions table
        self._refresh_filter_options(state)
        self._refresh_positions()

        # activity list
        self._refresh_activity(activity)

    def _set_engine_ui(self, engine: str) -> None:
        text = {
            "RUNNING": i18n.tr("engine_running"),
            "PAUSED": i18n.tr("engine_paused"),
            "STOPPED": i18n.tr("engine_stopped"),
            "EMERGENCY": i18n.tr("engine_emergency"),
        }.get(engine, engine)
        self.chip_engine.setText(text)
        kind = {"RUNNING": "chipGreen", "PAUSED": "chipYellow",
                "STOPPED": "chip", "EMERGENCY": "chipRed"}.get(engine, "chip")
        self.chip_engine.setObjectName(kind)
        self.chip_engine.setStyleSheet(
            f"QLabel#chipGreen {{ color: {theme.GREEN}; }}"
            f"QLabel#chipYellow {{ color: {theme.YELLOW}; }}"
            f"QLabel#chipRed {{ color: {theme.RED}; }}"
            f"QLabel#chip {{ color: {theme.TEXT}; }}")
        is_master_set = self.controller.repo.get_master() is not None
        # ---- START/STOP toggle ----
        # Label = current state; click performs the opposite action.
        active = engine in ("RUNNING", "PAUSED")
        self.btn_copy_toggle.setText(
            i18n.tr("stop_copying_toggle") if active
            else i18n.tr("start_copying_toggle"))
        need_sub = bool((getattr(self.controller, "member_info", None) or {}).get("need_subscribe"))
        self.btn_copy_toggle.setEnabled(
            not need_sub and (active or (is_master_set and engine in ("STOPPED", "EMERGENCY"))))
        if need_sub:
            self.btn_copy_toggle.setToolTip("未订阅信号源，请到会员站订阅后再启动跟单")
        if active:
            self.btn_copy_toggle.setStyleSheet(
                f"background-color: rgba(46,160,67,0.18);"
                f"border: 1px solid {theme.GREEN};"
                f"color: {theme.GREEN}; font-weight: 600;")
        else:
            self.btn_copy_toggle.setStyleSheet(
                f"background-color: {theme.PANEL2};"
                f"border: 1px solid {theme.GRAY};"
                f"color: {theme.TEXT_DIM}; font-weight: 600;")
        # ---- PAUSE/RESUME toggle ----
        paused = engine == "PAUSED"
        self.btn_pause_toggle.setText(
            i18n.tr("resume_copying") if paused else i18n.tr("pause_copying"))
        self.btn_pause_toggle.setEnabled(engine in ("RUNNING", "PAUSED"))
        if paused:
            self.btn_pause_toggle.setStyleSheet(
                f"background-color: rgba(240,170,40,0.16);"
                f"border: 1px solid {theme.YELLOW};"
                f"color: {theme.YELLOW}; font-weight: 600;")
        else:
            self.btn_pause_toggle.setStyleSheet(
                f"background-color: {theme.PANEL2};"
                f"border: 1px solid {theme.GRAY};"
                f"color: {theme.TEXT_DIM}; font-weight: 600;")
        # emergency button is a toggle: normal = red "EMERGENCY STOP",
        # latched = green "CLEAR EMERGENCY". Always clickable so the user
        # can always release the latch (upstream disabled it forever).
        if engine == "EMERGENCY":
            self.btn_emergency.setText(i18n.tr("clear_emergency"))
            self.btn_emergency.setStyleSheet(
                f"background-color: rgba(46,160,67,0.18);"
                f"border: 1px solid {theme.GREEN};"
                f"color: {theme.GREEN}; font-weight: 600;")
        else:
            self.btn_emergency.setText(i18n.tr("emergency_stop"))
            self.btn_emergency.setStyleSheet(
                f"background-color: rgba(248,81,73,0.15);"
                f"border: 1px solid {theme.RED};"
                f"color: {theme.RED}; font-weight: 600;")
        self.btn_emergency.setEnabled(True)

    @staticmethod
    def _set_action_cell(tbl, row: int, col: int, tid, factory) -> None:
        """Keep a row's button widget alive across refreshes.

        The 200ms timer used to rebuild every ``setCellWidget`` from scratch,
        which drops a mouse click when press and release straddle a rebuild
        (reproduced with QTest). Reuse the widget whenever the same terminal is
        still in that row; only rebuild when the row's account really changes.
        """
        existing = tbl.cellWidget(row, col)
        if existing is not None and getattr(existing, "_xcat_tid", None) == tid:
            return
        cell = factory()
        cell._xcat_tid = tid
        tbl.setCellWidget(row, col, cell)

    def _refresh_master(self, master, masters=None) -> None:
        """Render one row per master account, with a per-master signal switch."""
        tbl = self.tbl_masters
        rows = list(masters or ([master] if master else []))
        if tbl.rowCount() != len(rows):
            tbl.setRowCount(len(rows))
        self._master_row_ids = [m.get("terminal_id") for m in rows]
        master_actions_col = self._master_cols.index("col_actions")
        for r, m in enumerate(rows):
            snap = m.get("snapshot") or {}
            paused = bool(m.get("signal_paused"))
            conn_text = (i18n.tr("connected_on") if m.get("connected")
                         else (m.get("status") or i18n.tr("connected_off")))
            if m.get("blocked"):
                conn_text = i18n.tr("blocked_warn")
            signal_text = (i18n.tr("signal_off") if paused
                           else i18n.tr("signal_on"))
            vals = [
                m.get("name"), m.get("login"), conn_text, signal_text,
                m.get("server") or snap.get("server"),
                _fmt(snap.get("profit")),
                str(snap.get("positions_count")
                    if snap.get("positions_count") is not None
                    else len(snap.get("positions", []))),
                _fmt(snap.get("balance")), _fmt(snap.get("equity")),
                _fmt(snap.get("margin_free")), _fmt(snap.get("margin")), "",
            ]
            for c, v in enumerate(vals):
                item = QTableWidgetItem(str(v))
                item.setFlags(item.flags() & ~Qt.ItemIsEditable)
                tbl.setItem(r, c, item)
            # connection color
            conn_item = tbl.item(r, self._master_cols.index("col_connection"))
            if conn_item is not None:
                if m.get("blocked"):
                    conn_item.setText(i18n.tr("blocked_warn"))
                    conn_item.setForeground(QColor(theme.RED))
                else:
                    conn_item.setForeground(
                        QColor(theme.GREEN if m.get("connected")
                               else theme.TEXT_DIM))
            # signal status color: green= sending, dim grey = paused
            sig_item = tbl.item(r, self._master_cols.index("col_signal"))
            if sig_item is not None:
                sig_item.setForeground(
                    QColor(theme.GREEN if not paused else theme.TEXT_DIM))
            pl_item = tbl.item(r, self._master_cols.index("col_pl"))
            if pl_item is not None:
                pl_item.setForeground(
                    QColor(theme.pl_color(float(snap.get("profit") or 0))))

            # action cell: demote to slave + remove. Pause/resume signal and
            # strategy settings now live in the row's right-click menu.
            tid = m["terminal_id"]

            def make_master_cell(t=tid):
                cell = QWidget()
                hl = QHBoxLayout(cell)
                hl.setContentsMargins(2, 0, 2, 0)
                hl.setSpacing(4)
                btn_slave = QPushButton(i18n.tr("set_slave"), objectName="cell")
                btn_slave.clicked.connect(
                    lambda _=False, tt=t: self.controller.set_slave(tt))
                hl.addWidget(btn_slave)
                btn_del = QPushButton(i18n.tr("remove"), objectName="cellDanger")
                btn_del.clicked.connect(
                    lambda _=False, tt=t: self._on_remove_terminal(tt))
                hl.addWidget(btn_del)
                hl.addStretch(1)
                return cell

            self._set_action_cell(tbl, r, master_actions_col, tid,
                                  make_master_cell)

        # legacy labels kept in sync for any remaining references
        if rows:
            first = rows[0]
            self.lbl_master_name.setText(str(first.get("name")))
            self.lbl_master_conn.setText(
                i18n.tr("connected_on") if first.get("connected")
                else i18n.tr("connected_off"))
        else:
            self.lbl_master_name.setText(i18n.tr("no_data"))
            self.lbl_master_conn.setText(i18n.tr("connected_off"))

    def _refresh_slaves(self, slaves: list) -> None:
        tbl = self.tbl_slaves
        if tbl.rowCount() != len(slaves):
            tbl.setRowCount(len(slaves))
        self._slave_row_ids = [s.get("terminal_id") for s in slaves]
        slave_actions_col = self._slave_cols.index("col_actions")
        # Two rows of action buttons need a taller row or the bottom row
        # is clipped by the default row height.
        for r in range(len(slaves)):
            tbl.setRowHeight(r, 60)
        for r, s in enumerate(slaves):
            snap = s.get("snapshot") or {}
            # Order matches cols: name, login, connection, copy(start), server...
            conn_text = (i18n.tr("connected_on") if s.get("connected")
                         else (s.get("status") or i18n.tr("connected_off")))
            # Plain-text state (no bordered button). Start/stop lives in the
            # row's right-click menu; this cell is a status indicator only.
            copy_text = (i18n.tr("start_on") if s.get("copy_enabled")
                         and not s.get("blocked") else i18n.tr("start_off"))
            # signal sources: show bound master names/logins, or "默认"
            src_tids = s.get("signal_sources") or []
            if src_tids:
                src_names = []
                for mtid in src_tids:
                    mrow = self.controller.repo.get_terminal(mtid)
                    # Show the real MT5 account number (not the custom name).
                    src_names.append(
                        str(mrow["login"]) if mrow and mrow["login"]
                        else (mrow["name"] if mrow else str(mtid)[:6]))
                sources_text = ", ".join(src_names)
            else:
                # No explicit binding -> engine follows the canonical (first)
                # master. Show its real account number instead of "默认".
                mrow = self.controller.repo.get_master()
                sources_text = (str(mrow["login"]) if mrow and mrow["login"]
                                else (mrow["name"] if mrow
                                      else i18n.tr("no_data")))
            # Order MUST match self._slave_cols (sources right after account).
            vals = [
                s.get("name"), s.get("login"), sources_text,
                conn_text, copy_text,
                _fmt(snap.get("profit")),
                str(len(snap.get("positions", []))),
                s.get("server") or snap.get("server") or "—",
                _fmt(snap.get("balance")), _fmt(snap.get("equity")),
                _fmt(snap.get("margin_free")), _fmt(snap.get("margin")),
                (_fmt(snap.get("margin_level"), 1) if snap.get("margin_level")
                 else i18n.tr("no_data")),
                snap.get("currency") or "—",
                "—",  # col_errors placeholder, overwritten below
                f"{max(0, int((s.get('snapshot_age_ms') or 0) / 1000))}s",
                f"{s.get('worker_latency_ms') or 0:.0f}ms",
            ]
            for c, v in enumerate(vals):
                item = QTableWidgetItem(str(v))
                item.setFlags(item.flags() & ~Qt.ItemIsEditable)
                tbl.setItem(r, c, item)
            # International convention: profit green, loss red (theme.pl_color).
            pl_item = tbl.item(r, self._slave_cols.index("col_pl"))
            if pl_item is not None:
                pl_item.setForeground(
                    QColor(theme.pl_color(float(snap.get("profit") or 0))))
            # error count cell (from last_error presence)
            err_item = QTableWidgetItem("1" if s.get("last_error") else "0")
            err_item.setForeground(
                QColor(theme.RED if s.get("last_error") else theme.TEXT_DIM))
            tbl.setItem(r, self._slave_cols.index("col_errors"), err_item)

            # connection state: green when connected, red when account drifted
            conn_item = tbl.item(r, self._slave_cols.index("col_connection"))
            if conn_item is not None:
                if s.get("blocked"):
                    conn_item.setText(i18n.tr("blocked_warn"))
                    conn_item.setForeground(QColor(theme.RED))
                else:
                    conn_item.setForeground(
                        QColor(theme.GREEN if s.get("connected") else theme.TEXT_DIM))

            # actions cell
            tid = s["terminal_id"]
            is_master = s.get("role") == C.Role.MASTER.value
            enabled = s.get("copy_enabled")
            # Status-only cell: green when following, dim when not started.
            copy_item = tbl.item(r, self._slave_cols.index("col_copy"))
            if copy_item is not None:
                copy_item.setForeground(
                    QColor(theme.GREEN if enabled else theme.TEXT_DIM))
                copy_item.setToolTip(i18n.tr("ctx_start_follow") if not enabled
                                     else i18n.tr("ctx_pause_follow"))

            # Cache key includes role so the set_slave button appears/disappears
            # when an account is promoted or demoted at runtime.
            action_key = (tid, is_master)

            def make_slave_cell(t=tid, master_role=is_master, name=s.get("name")):
                cell = QWidget()
                # Two-row grid keeps every Chinese label fully visible; a
                # single row of six 4-6 char buttons truncated inside 310px.
                gl = QGridLayout(cell)
                gl.setContentsMargins(2, 2, 2, 2)
                gl.setSpacing(4)
                # Settings button first + bordered, always obvious and clickable.
                btn_cfg = QPushButton(i18n.tr("settings"), objectName="cellPrimary")
                btn_cfg.setToolTip(i18n.tr("settings"))
                btn_cfg.clicked.connect(
                    lambda _=False, tt=t: self._open_slave_settings(tt))
                gl.addWidget(btn_cfg, 0, 0)
                btn_close = QPushButton(i18n.tr("close_account"), objectName="cell")
                btn_close.setToolTip(i18n.tr("close_account"))
                btn_close.clicked.connect(
                    lambda _=False, tt=t, nn=name: self._on_close_account(tt, nn))
                gl.addWidget(btn_close, 0, 1)
                btn_map = QPushButton(i18n.tr("symbol_mapping"), objectName="cell")
                btn_map.clicked.connect(
                    lambda _=False, tt=t: self._open_symbol_map(tt))
                gl.addWidget(btn_map, 0, 2)
                btn_master = QPushButton(i18n.tr("set_master"), objectName="cell")
                btn_master.clicked.connect(
                    lambda _=False, tt=t: self._on_set_master(tt))
                gl.addWidget(btn_master, 1, 0)
                if not master_role:
                    btn_slave = QPushButton(i18n.tr("set_slave"), objectName="cell")
                    btn_slave.clicked.connect(
                        lambda _=False, tt=t: self.controller.set_slave(tt))
                    gl.addWidget(btn_slave, 1, 1)
                btn_del = QPushButton(i18n.tr("remove"), objectName="cellDanger")
                btn_del.clicked.connect(
                    lambda _=False, tt=t: self._on_remove_terminal(tt))
                gl.addWidget(btn_del, 1, 2)
                return cell

            self._set_action_cell(tbl, r, slave_actions_col, action_key,
                                  make_slave_cell)

            if s.get("blocked"):
                for c in range(tbl.columnCount()):
                    it = tbl.item(r, c)
                    if it:
                        it.setForeground(QColor(theme.RED))

    def _refresh_filter_options(self, state) -> None:
        accounts = []
        for s in state.get("slaves") or []:
            accounts.append((s["terminal_id"], s.get("name")))
        if state.get("master"):
            accounts.append((state["master"]["terminal_id"],
                             state["master"].get("name")))
        current = self._positions_filter_tid
        self.combo_filter.blockSignals(True)
        self.combo_filter.clear()
        self.combo_filter.addItem(i18n.tr("all"), None)
        for tid, name in accounts:
            self.combo_filter.addItem(name or tid, tid)
        idx = self.combo_filter.findData(current)
        self.combo_filter.setCurrentIndex(idx if idx >= 0 else 0)
        self.combo_filter.blockSignals(False)

    def _refresh_positions(self) -> None:
        rows = self.controller.get_positions_view()
        if self._positions_filter_tid:
            rows = [r for r in rows if r["terminal_id"] == self._positions_filter_tid]
        tbl = self.tbl_positions
        tbl.setRowCount(len(rows))
        for r, p in enumerate(rows):
            vals = [
                p.get("account"), p.get("role"), p.get("symbol"),
                str(p.get("ticket")), p.get("type"),
                _fmt(p.get("volume"), 2), _fmt(p.get("price_open"), 5),
                _fmt(p.get("price_current"), 5),
                _fmt(p.get("sl"), 5) if p.get("sl") else "—",
                _fmt(p.get("tp"), 5) if p.get("tp") else "—",
                _fmt(p.get("profit")), _fmt(p.get("swap")),
                i18n.tr("copied_status") if p.get("is_copied")
                else i18n.tr("manual_status"),
                str(p.get("master_position_ref") or "—"),
            ]
            for c, v in enumerate(vals):
                item = QTableWidgetItem(str(v))
                item.setFlags(item.flags() & ~Qt.ItemIsEditable)
                if self._positions_cols[c] == "col_profit":
                    item.setForeground(QColor(theme.pl_color(float(p.get("profit") or 0))))
                if self._positions_cols[c] == "col_copy_status":
                    item.setForeground(QColor(theme.GREEN if p.get("is_copied") else theme.TEXT_DIM))
                tbl.setItem(r, c, item)

    def _refresh_activity(self, activity: list) -> None:
        self.list_activity.clear()
        for ts_ms, level, text in activity[:80]:
            t = time.strftime("%H:%M:%S", time.localtime(ts_ms / 1000))
            item = QListWidgetItem(f"{t}  {text}")
            color = {"info": theme.TEXT_DIM, "warn": theme.YELLOW,
                     "error": theme.RED}.get(level, theme.TEXT_DIM)
            item.setForeground(QColor(color))
            self.list_activity.addItem(item)

    # ------------------------------------------------------------------
    # slots
    # ------------------------------------------------------------------

    def _on_start(self) -> None:
        sync = QMessageBox.question(
            self, i18n.tr("start_copying"), i18n.tr("confirm_start_sync")) == \
            QMessageBox.Yes
        try:
            self.controller.start_copying(sync_existing=sync)
        except ValueError as exc:
            QMessageBox.warning(self, i18n.tr("error"), str(exc))

    def _on_copy_toggle(self) -> None:
        """START/STOP toggle. STOP is immediate, START asks about sync."""
        st = self.controller.engine_state
        if st in (C.EngineState.RUNNING.value, C.EngineState.PAUSED.value):
            self.controller.stop_copying()
        elif st == C.EngineState.EMERGENCY.value:
            # two-step recovery: clear emergency first, then press START
            self.controller.clear_emergency()
            QMessageBox.information(self, i18n.tr("clear_emergency"),
                                    i18n.tr("emergency_cleared"))
        else:
            self._on_start()

    def _on_pause_toggle(self) -> None:
        """PAUSE/RESUME toggle. Only meaningful while engine is running."""
        st = self.controller.engine_state
        if st == C.EngineState.RUNNING.value:
            self.controller.pause_copying()
        elif st == C.EngineState.PAUSED.value:
            self.controller.resume_copying()

    def _on_emergency(self) -> None:
        if self.controller.engine_state == C.EngineState.EMERGENCY.value:
            self.controller.clear_emergency()
            QMessageBox.information(self, i18n.tr("clear_emergency"),
                                    i18n.tr("emergency_cleared"))
        else:
            self.controller.emergency_stop()
            QMessageBox.warning(self, i18n.tr("emergency_stop"),
                                i18n.tr("engine_emergency"))

    def _on_close_copied(self) -> None:
        if QMessageBox.question(self, i18n.tr("close_copied"),
                                i18n.tr("confirm_close_copied")) == QMessageBox.Yes:
            self.controller.close_all_copied_positions()

    def _on_close_account(self, tid: str, name: str = "") -> None:
        title = i18n.tr("close_account")
        who = f" ({name})" if name else ""
        if QMessageBox.question(
                self, f"{title}{who}",
                i18n.tr("confirm_close_account")) == QMessageBox.Yes:
            self.controller.close_slave_positions(tid)

    def _on_add_terminal(self) -> None:
        dlg = AddTerminalDialog(self)
        if dlg.exec():
            data = dlg.result_data
            if data:
                # 锁2：券商优惠令牌——填的从账号必须命中令牌绑定的账号+券商。
                # 只在 role=slave 时校验（从账号才是跟单账号）；校验失败拒绝添加。
                gate = getattr(self.controller, "account_binding_gate", None)
                if gate is not None and data.get("role") in (None, "slave", C.Role.SLAVE.value) \
                        and data.get("login"):
                    try:
                        ok, reason = gate.verify(data.get("login"), data.get("server"))
                    except Exception:
                        ok, reason = True, "校验异常，暂放行"  # fail-open，不因校验阻断加号
                    if not ok:
                        QMessageBox.warning(self, i18n.tr("add_terminal"), reason)
                        return
                self.controller.add_terminal(
                    data["name"], data["path"], data.get("login"),
                    data.get("server"), data.get("password"),
                    role=data.get("role"))

    def _on_set_master(self, tid: str) -> None:
        if QMessageBox.question(self, i18n.tr("set_master"),
                                i18n.tr("confirm_set_master")) == QMessageBox.Yes:
            self.controller.set_master(tid)

    def _on_remove_terminal(self, tid: str) -> None:
        if QMessageBox.question(self, i18n.tr("remove"),
                                i18n.tr("confirm_remove_terminal")) == \
                QMessageBox.Yes:
            self.controller.delete_terminal(tid)

    # ------------------------------------------------------------------
    # right-click context menus
    # ------------------------------------------------------------------

    def _row_tid(self, table, pos, ids_attr: str):
        """Map a context-menu position to the terminal_id of that row."""
        idx = getattr(self, ids_attr, None)
        if not idx:
            return None
        row = table.rowAt(pos.y())
        if row < 0 or row >= len(idx):
            return None
        return idx[row]

    def _build_master_menu(self, tid: str) -> QMenu:
        """Build the per-master context menu (separated from exec for QA)."""
        menu = QMenu(self)
        row = self.controller.repo.get_terminal(tid)
        paused = bool(row and row["signal_paused"])
        name = (row["name"] if row else str(tid)[:6])
        act_title = menu.addAction(name)
        act_title.setEnabled(False)
        menu.addSeparator()

        if row and row["blocked"]:
            act_recover = menu.addAction(i18n.tr("ctx_resume_account"))
            act_recover.triggered.connect(
                lambda _=False, t=tid: self.controller.resume_account(t))
            menu.addSeparator()

        act_signal = menu.addAction(
            i18n.tr("ctx_signal_resume") if paused
            else i18n.tr("ctx_signal_pause"))
        act_signal.triggered.connect(
            lambda _=False, t=tid, p=paused:
            self.controller.set_master_signal_paused(t, not p))

        act_strategy = menu.addAction(i18n.tr("ctx_strategy"))
        act_strategy.triggered.connect(
            lambda _=False, t=tid: MasterStrategyDialog(self, self.controller, t).exec())

        menu.addSeparator()
        act_slave = menu.addAction(i18n.tr("ctx_set_slave"))
        act_slave.triggered.connect(
            lambda _=False, t=tid: self.controller.set_slave(t))
        act_remove = menu.addAction(i18n.tr("ctx_remove"))
        act_remove.triggered.connect(
            lambda _=False, t=tid: self._on_remove_terminal(t))
        return menu

    def _on_master_context_menu(self, pos) -> None:
        tid = self._row_tid(self.tbl_masters, pos, "_master_row_ids")
        if not tid:
            return
        menu = self._build_master_menu(tid)
        menu.exec(self.tbl_masters.viewport().mapToGlobal(pos))

    def _build_slave_menu(self, tid: str) -> QMenu:
        """Build the per-slave context menu (separated from exec for QA)."""
        menu = QMenu(self)
        row = self.controller.repo.get_terminal(tid)
        name = (row["name"] if row else str(tid)[:6])
        act_title = menu.addAction(name)
        act_title.setEnabled(False)
        menu.addSeparator()
        if row and row["blocked"]:
            act_recover = menu.addAction(i18n.tr("ctx_resume_account"))
            act_recover.triggered.connect(
                lambda _=False, t=tid: self.controller.resume_account(t))
            menu.addSeparator()
        settings = self.controller.repo.get_slave_settings(tid)
        enabled = bool(settings.get("copy_enabled"))

        act_follow = menu.addAction(
            i18n.tr("ctx_pause_follow") if enabled
            else i18n.tr("ctx_start_follow"))
        act_follow.triggered.connect(
            lambda _=False, t=tid, e=enabled:
            self.controller.update_slave_settings(t, copy_enabled=0 if e else 1))

        act_settings = menu.addAction(i18n.tr("ctx_settings"))
        act_settings.triggered.connect(
            lambda _=False, t=tid: self._open_slave_settings(t))
        act_map = menu.addAction(i18n.tr("ctx_symbol_map"))
        act_map.triggered.connect(
            lambda _=False, t=tid: self._open_symbol_map(t))
        act_close = menu.addAction(i18n.tr("ctx_close_account"))
        act_close.triggered.connect(
            lambda _=False, t=tid, n=name: self._on_close_account(t, n))

        menu.addSeparator()
        act_master = menu.addAction(i18n.tr("ctx_set_master"))
        act_master.triggered.connect(
            lambda _=False, t=tid: self._on_set_master(t))
        act_slave = menu.addAction(i18n.tr("ctx_set_slave"))
        act_slave.triggered.connect(
            lambda _=False, t=tid: self.controller.set_slave(t))
        act_remove = menu.addAction(i18n.tr("ctx_remove"))
        act_remove.triggered.connect(
            lambda _=False, t=tid: self._on_remove_terminal(t))
        return menu

    def _on_slave_context_menu(self, pos) -> None:
        tid = self._row_tid(self.tbl_slaves, pos, "_slave_row_ids")
        if not tid:
            return
        menu = self._build_slave_menu(tid)
        menu.exec(self.tbl_slaves.viewport().mapToGlobal(pos))

    def _on_filter_change(self, idx: int) -> None:
        tid = self.combo_filter.itemData(idx)
        self._positions_filter_tid = tid
        self._refresh_positions()

    def _open_slave_settings(self, tid: str) -> None:
        SlaveSettingsDialog(self, self.controller, tid).exec()

    def _open_symbol_map(self, tid: str) -> None:
        SymbolMapDialog(self, self.controller, tid).exec()

    def _open_app_settings(self) -> None:
        AppSettingsDialog(self, self.controller).exec()

    def _clear_alerts(self) -> None:
        with self.controller.store._lock:
            self.controller.store.data["alerts"].clear()
        self.alerts_frame.setVisible(False)

    def _on_lang_change(self, idx: int) -> None:
        lang = self.combo_lang.itemData(idx)
        self.controller.set_global_setting("language", lang)
        QMessageBox.information(self, i18n.tr("language"),
                                i18n.tr("restart_required"))

    def _export_logs(self) -> None:
        path, _ = QFileDialog.getSaveFileName(
            self, i18n.tr("export_logs"), "tradingcopier-log.csv",
            "CSV (*.csv);;JSON (*.json)")
        if not path:
            return
        import csv
        import json as _json
        rows = self.controller.store.get_activity(1000)
        try:
            if path.endswith(".json"):
                with open(path, "w", encoding="utf-8") as fh:
                    _json.dump([{"ts_ms": t, "level": lv, "text": x}
                                for t, lv, x in rows], fh, ensure_ascii=False,
                               indent=2)
            else:
                with open(path, "w", newline="", encoding="utf-8-sig") as fh:
                    w = csv.writer(fh)
                    w.writerow(["timestamp", "level", "event"])
                    for t, lv, x in rows:
                        w.writerow([time.strftime("%Y-%m-%d %H:%M:%S",
                                                  time.localtime(t / 1000)),
                                    lv, x])
        except OSError as exc:
            QMessageBox.warning(self, i18n.tr("error"), str(exc))

    def closeEvent(self, event) -> None:
        self.controller.shutdown()
        super().closeEvent(event)
