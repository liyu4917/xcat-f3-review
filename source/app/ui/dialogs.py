"""Dialogs: add terminal, slave settings, symbol mapping, app settings."""
from __future__ import annotations

import os
import string
from typing import Optional

from PySide6.QtCore import QThread, Qt, Signal
from PySide6.QtWidgets import (
    QApplication, QCheckBox, QComboBox, QDialog, QDialogButtonBox, QDoubleSpinBox,
    QFileDialog, QFormLayout, QGridLayout, QGroupBox, QHBoxLayout,
    QHeaderView, QLabel, QLineEdit, QListWidget,
    QListWidgetItem, QMessageBox, QPushButton, QSpinBox, QTableWidget,
    QTableWidgetItem, QVBoxLayout,
)

from app.ui import i18n
from app.core import constants as C


def _localize_buttons(box: QDialogButtonBox) -> None:
    """Qt standard buttons render OK/Cancel/Close in the OS language; force
    the app's active language so the Chinese UI has no stray English buttons."""
    for role, key in ((QDialogButtonBox.Ok, "ok"),
                      (QDialogButtonBox.Cancel, "cancel")):
        btn = box.button(role)
        if btn is not None:
            btn.setText(i18n.tr(key))
    close_btn = box.button(QDialogButtonBox.Close)
    if close_btn is not None:
        close_btn.setText(i18n.tr("close_dialog"))


def available_drives() -> list[str]:
    """Return attached drive roots, e.g. ['C:\\\\', 'D:\\\\']."""
    if os.name != "nt":
        return [os.path.abspath(os.sep)]
    return [f"{letter}:\\" for letter in string.ascii_uppercase
            if os.path.isdir(f"{letter}:\\")]


# Directories never worth descending into during a terminal scan.
_SCAN_SKIP = {
    "windows", "programdata", "$recycle.bin", "system volume information",
    "appdata", ".git", "node_modules", "__pycache__", "temp", "tmp",
}


def scan_installed_terminals(drive: Optional[str] = None) -> list[str]:
    """Find terminal64.exe.

    drive=None -> common install folders only (fast, backward compatible).
    drive='ALL' -> every attached drive.
    drive='C:\\\\' -> that drive only, bounded recursive walk.
    """
    found: list[str] = []
    if drive is None:
        roots = []
        if os.name == "nt":
            pf = os.environ.get("ProgramFiles", r"C:\Program Files")
            pf86 = os.environ.get("ProgramFiles(x86)", r"C:\Program Files (x86)")
            roots = [pf, pf86]
        else:
            roots = ["/tmp"]  # dev environments
        for root in roots:
            if not os.path.isdir(root):
                continue
            try:
                for entry in os.listdir(root):
                    candidate = os.path.join(root, entry, "terminal64.exe")
                    if os.path.isfile(candidate):
                        found.append(candidate)
            except OSError:
                continue
        return sorted(set(found))

    roots = available_drives() if drive == "ALL" else [drive]
    max_depth = 8
    for root in roots:
        if not os.path.isdir(root):
            continue
        try:
            for dirpath, dirnames, filenames in os.walk(root, topdown=True):
                rel = os.path.relpath(dirpath, root)
                depth = 0 if rel == "." else rel.count(os.sep) + 1
                if depth >= max_depth:
                    dirnames[:] = []
                    continue
                dirnames[:] = [d for d in dirnames
                               if d.lower() not in _SCAN_SKIP]
                if "terminal64.exe" in filenames:
                    found.append(os.path.join(dirpath, "terminal64.exe"))
                if len(found) >= 50:
                    break
        except OSError:
            continue
    return sorted(set(found))


class _ScanWorker(QThread):
    """Run the (potentially slow) drive walk off the UI thread."""
    finished_paths = Signal(list)

    def __init__(self, drive: str, parent=None):
        super().__init__(parent)
        self.drive = drive

    def run(self) -> None:
        try:
            self.finished_paths.emit(scan_installed_terminals(self.drive))
        except Exception:
            self.finished_paths.emit([])


class AddTerminalDialog(QDialog):
    """Add a terminal as MASTER (signal source) or SLAVE (follower).

    Layout order is intentional: account info -> drive scan -> path LAST.
    Path is filled automatically from the scan result, so it belongs at the
    bottom where the user confirms it.
    """
    def __init__(self, parent=None):
        super().__init__(parent)
        self.setWindowTitle(i18n.tr("add_terminal"))
        self.setMinimumWidth(600)
        self.result_data: Optional[dict] = None
        self._scan_worker: Optional[_ScanWorker] = None

        lay = QVBoxLayout(self)
        form = QFormLayout()

        # ---- account type decides which list the terminal lands in ----
        self.cmb_role = QComboBox()
        self.cmb_role.addItem(i18n.tr("role_slave"), "slave")
        self.cmb_role.addItem(i18n.tr("role_master"), "master")
        form.addRow(i18n.tr("account_type"), self.cmb_role)

        self.ed_name = QLineEdit()
        self.ed_name.setPlaceholderText(i18n.tr("required_hint"))
        form.addRow(i18n.tr("terminal_name_required"), self.ed_name)

        # Login label is dynamic: master accounts MUST have a login (it is
        # shown in the signal-source column and used for drift checks), while
        # followers may leave it blank to reuse the terminal's session.
        self.ed_login = QLineEdit()
        self.lbl_login = QLabel(i18n.tr("login_optional"))
        form.addRow(self.lbl_login, self.ed_login)
        self.cmb_role.currentIndexChanged.connect(self._on_role_changed)
        self._on_role_changed()
        self.ed_server = QLineEdit()
        form.addRow(i18n.tr("server_optional"), self.ed_server)
        self.ed_password = QLineEdit()
        self.ed_password.setEchoMode(QLineEdit.Password)
        form.addRow(i18n.tr("password_optional"), self.ed_password)
        lay.addLayout(form)

        # Clarify the (often misunderstood) "empty = current session" rule.
        hint = QLabel(i18n.tr("session_hint"))
        hint.setWordWrap(True)
        hint.setObjectName("flat")
        hint.setStyleSheet(
            "color: #7a8a99; font-size: 11px; padding: 2px 4px 6px 4px;")
        lay.addWidget(hint)

        # ---- drive scan (select drive -> scan -> pick -> auto-fill path) ----
        scan_box = QGroupBox(i18n.tr("scan_terminals"))
        scan_lay = QVBoxLayout(scan_box)
        drive_row = QHBoxLayout()
        drive_row.addWidget(QLabel(i18n.tr("scan_drive")))
        self.cmb_drive = QComboBox()
        self.cmb_drive.addItem(i18n.tr("scan_all_drives"), "ALL")
        for drive in available_drives():
            self.cmb_drive.addItem(drive, drive)
        drive_row.addWidget(self.cmb_drive, 1)
        self.btn_scan = QPushButton(i18n.tr("scan_start"))
        self.btn_scan.clicked.connect(self._scan)
        drive_row.addWidget(self.btn_scan)
        scan_lay.addLayout(drive_row)

        self.list_found = QListWidget()
        self.list_found.setMinimumHeight(130)
        self.list_found.itemDoubleClicked.connect(self._pick_found)
        scan_lay.addWidget(self.list_found, 1)
        btn_use = QPushButton(i18n.tr("use_selected"))
        btn_use.clicked.connect(self._use_selected)
        scan_lay.addWidget(btn_use)
        lay.addWidget(scan_box)

        # ---- path LAST: auto-filled from scan, or choose manually ----
        path_row = QHBoxLayout()
        self.ed_path = QLineEdit()
        self.ed_path.setPlaceholderText(i18n.tr("required_hint"))
        btn_browse = QPushButton(i18n.tr("browse"))
        btn_browse.clicked.connect(self._browse)
        path_row.addWidget(self.ed_path, 1)
        path_row.addWidget(btn_browse)
        path_form = QFormLayout()
        path_form.addRow(i18n.tr("terminal_path_required"), path_row)
        lay.addLayout(path_form)

        buttons = QDialogButtonBox(QDialogButtonBox.Ok | QDialogButtonBox.Cancel)
        _localize_buttons(buttons)
        buttons.accepted.connect(self._accept)
        buttons.rejected.connect(self.reject)
        lay.addWidget(buttons)

    def _on_role_changed(self) -> None:
        is_master = self.cmb_role.currentData() == "master"
        self.lbl_login.setText(
            i18n.tr("login_required_master") if is_master
            else i18n.tr("login_optional"))
        self.ed_login.setPlaceholderText(
            i18n.tr("required_hint") if is_master else "")

    def _browse(self) -> None:
        path, _ = QFileDialog.getOpenFileName(
            self, i18n.tr("terminal_path"), "", "terminal64.exe (terminal64.exe)")
        if path:
            self.ed_path.setText(path)
            if not self.ed_name.text():
                self.ed_name.setText(os.path.basename(os.path.dirname(path)))

    def _scan(self) -> None:
        self.list_found.clear()
        self.list_found.addItem(i18n.tr("scan_running"))
        self.btn_scan.setEnabled(False)
        drive = self.cmb_drive.currentData() or "ALL"
        self._scan_worker = _ScanWorker(drive, self)
        self._scan_worker.finished_paths.connect(self._on_scan_done)
        self._scan_worker.start()

    def _on_scan_done(self, paths: list) -> None:
        self.btn_scan.setEnabled(True)
        self.list_found.clear()
        if not paths:
            self.list_found.addItem(i18n.tr("scan_no_result"))
            return
        for path in paths:
            QListWidgetItem(path, self.list_found)

    def _use_selected(self) -> None:
        item = self.list_found.currentItem()
        if item is None:
            return
        text = item.text()
        if os.path.isfile(text):
            self._pick_found(item)

    def _pick_found(self, item: QListWidgetItem) -> None:
        text = item.text()
        if not os.path.isfile(text):
            return
        self.ed_path.setText(text)
        if not self.ed_name.text():
            self.ed_name.setText(os.path.basename(os.path.dirname(text)))

    def _accept(self) -> None:
        name = self.ed_name.text().strip()
        if not name:
            self.ed_name.setFocus()
            QMessageBox.warning(self, i18n.tr("add_terminal"),
                                i18n.tr("name_required"))
            return
        path = self.ed_path.text().strip()
        if not path or not os.path.isfile(path):
            self.ed_path.setFocus()
            QMessageBox.warning(self, i18n.tr("add_terminal"),
                                i18n.tr("path_invalid"))
            return
        role = self.cmb_role.currentData() or "slave"
        login_text = self.ed_login.text().strip()
        if role == "master" and not login_text:
            self.ed_login.setFocus()
            QMessageBox.warning(self, i18n.tr("add_terminal"),
                                i18n.tr("login_required_msg"))
            return
        login = None
        if login_text:
            try:
                login = int(login_text)
            except ValueError:
                self.ed_login.setFocus()
                QMessageBox.warning(self, i18n.tr("add_terminal"),
                                    i18n.tr("login_invalid"))
                return
        self.result_data = {
            "name": name,
            "path": path,
            "login": login,
            "server": self.ed_server.text().strip() or None,
            "password": self.ed_password.text() or None,
            "role": role,
        }
        self.accept()


class SlaveSettingsDialog(QDialog):
    def __init__(self, parent, controller, terminal_id: str):
        super().__init__(parent)
        self.controller = controller
        self.terminal_id = terminal_id
        s = controller.repo.get_slave_settings(terminal_id)
        self.setWindowTitle(f"{i18n.tr('slave_settings')} — "
                            f"{controller.runtimes[terminal_id].row.get('name')}")

        lay = QVBoxLayout(self)
        grid = QGridLayout()
        col = 0

        # ---- copy ----
        box_copy = QGroupBox(i18n.tr("grp_copy"))
        f1 = QFormLayout(box_copy)
        self.cb_enabled = QCheckBox(i18n.tr("copy_enabled"))
        self.cb_enabled.setChecked(bool(s.get("copy_enabled")))
        f1.addRow(self.cb_enabled)
        self.cmb_direction = QComboBox()
        self.cmb_direction.addItem(i18n.tr("dir_same"), "SAME")
        self.cmb_direction.addItem(i18n.tr("dir_reverse"), "REVERSE")
        d_idx = max(0, self.cmb_direction.findData(s.get("direction") or "SAME"))
        self.cmb_direction.setCurrentIndex(d_idx)
        f1.addRow(i18n.tr("direction"), self.cmb_direction)
        self.cb_partial = QCheckBox(i18n.tr("copy_partial"))
        self.cb_partial.setChecked(bool(s.get("copy_partial_close")))
        f1.addRow(self.cb_partial)
        self.cb_pending = QCheckBox(i18n.tr("copy_pending"))
        self.cb_pending.setChecked(False)  # CROSS 快车道未实现挂单跟单, 强制不启用
        self.cb_pending.setEnabled(False)  # 置灰, 仅显示不可选
        cb_tip = i18n.tr("pending_cross_unsupported")
        self.cb_pending.setToolTip(cb_tip)
        f1.addRow(self.cb_pending)
        lbl_pending_risk = QLabel(cb_tip + " " + i18n.tr("pending_risk_hint"))
        lbl_pending_risk.setWordWrap(True)
        lbl_pending_risk.setStyleSheet("color: #7a8a99; font-size: 11px;")
        f1.addRow(lbl_pending_risk)
        self.cb_reconnect = QCheckBox(i18n.tr("auto_reconnect"))
        self.cb_reconnect.setChecked(bool(s.get("auto_reconnect")))
        f1.addRow(self.cb_reconnect)
        grid.addWidget(box_copy, 0, col); col += 1

        # ---- signal sources: check=follow, click=edit that source's params ----
        box_src = QGroupBox(i18n.tr("signal_sources"))
        f_src = QVBoxLayout(box_src)
        self.src_list = QListWidget()
        self.src_list.setMaximumHeight(170)
        bound = set(controller.repo.get_signal_sources(terminal_id))
        masters = controller.repo.get_masters()
        self._master_ids: list[str] = []
        for m in masters:
            label = f"{m['name']}  ({m['login']}@{m['server'] or ''})"
            it = QListWidgetItem(label)
            it.setFlags(it.flags() | Qt.ItemIsUserCheckable)
            it.setCheckState(Qt.Checked if m["id"] in bound else Qt.Unchecked)
            it.setData(Qt.UserRole, m["id"])
            self.src_list.addItem(it)
            self._master_ids.append(m["id"])
        if not masters:
            f_src.addWidget(QLabel(i18n.tr("signal_source_legacy")))
        self.src_list.currentRowChanged.connect(self._on_source_selected)
        f_src.addWidget(self.src_list)
        f_src.addWidget(QLabel(i18n.tr("master_param_hint")))
        grid.addWidget(box_src, 0, col); col += 1

        # ---- volume ----
        box_vol = QGroupBox(i18n.tr("grp_volume"))
        f2 = QFormLayout(box_vol)
        self.cmb_lot_mode = QComboBox()
        for mode, label_key in [
            (C.LotMode.SAME.value, "lot_mode_same"),
            (C.LotMode.MULTIPLIER.value, "lot_mode_multiplier"),
            (C.LotMode.FIXED.value, "lot_mode_fixed"),
            (C.LotMode.BALANCE_RATIO.value, "lot_mode_balance_ratio"),
            (C.LotMode.EQUITY_RATIO.value, "lot_mode_equity_ratio"),
        ]:
            self.cmb_lot_mode.addItem(i18n.tr(label_key), mode)
        self.cmb_lot_mode.setCurrentIndex(
            max(0, self.cmb_lot_mode.findData(s.get("lot_mode"))))
        f2.addRow(i18n.tr("lot_mode"), self.cmb_lot_mode)
        self.sp_multiplier = QDoubleSpinBox()
        self.sp_multiplier.setRange(0.01, 100.0)
        self.sp_multiplier.setSingleStep(0.1)
        self.sp_multiplier.setValue(float(s.get("lot_multiplier") or 1.0))
        f2.addRow(i18n.tr("lot_multiplier"), self.sp_multiplier)
        self.sp_fixed = QDoubleSpinBox()
        self.sp_fixed.setRange(0.01, 1000.0)
        self.sp_fixed.setDecimals(2)
        self.sp_fixed.setValue(float(s.get("fixed_lot") or 0.01))
        f2.addRow(i18n.tr("fixed_lot"), self.sp_fixed)
        self.sp_balance_ratio = QDoubleSpinBox()
        self.sp_balance_ratio.setRange(0.01, 100.0)
        self.sp_balance_ratio.setValue(float(s.get("balance_ratio") or 1.0))
        f2.addRow(i18n.tr("balance_ratio"), self.sp_balance_ratio)
        self.sp_equity_ratio = QDoubleSpinBox()
        self.sp_equity_ratio.setRange(0.01, 100.0)
        self.sp_equity_ratio.setValue(float(s.get("equity_ratio") or 1.0))
        f2.addRow(i18n.tr("equity_ratio"), self.sp_equity_ratio)
        self.sp_max_lot = QDoubleSpinBox()
        self.sp_max_lot.setRange(0.0, 1000.0)
        self.sp_max_lot.setSpecialValueText("—")
        if s.get("max_lot"):
            self.sp_max_lot.setValue(float(s["max_lot"]))
        f2.addRow(i18n.tr("max_lot"), self.sp_max_lot)
        grid.addWidget(box_vol, 0, col); col += 1

        # ---- risk ----
        box_risk = QGroupBox(i18n.tr("grp_risk"))
        f3 = QFormLayout(box_risk)
        self.sp_max_positions = QSpinBox()
        self.sp_max_positions.setRange(0, 1000)
        self.sp_max_positions.setSpecialValueText("—")
        if s.get("max_positions"):
            self.sp_max_positions.setValue(int(s["max_positions"]))
        f3.addRow(i18n.tr("max_positions"), self.sp_max_positions)
        self.sp_slippage = QSpinBox()
        self.sp_slippage.setRange(1, 1000)
        self.sp_slippage.setValue(int(s.get("max_slippage_points") or 50))
        f3.addRow(i18n.tr("max_slippage"), self.sp_slippage)
        self.sp_spread = QSpinBox()
        self.sp_spread.setRange(0, 10000)
        self.sp_spread.setSpecialValueText("—")
        if s.get("max_spread_points"):
            self.sp_spread.setValue(int(s["max_spread_points"]))
        f3.addRow(i18n.tr("max_spread"), self.sp_spread)
        self.sp_min_free_margin = QDoubleSpinBox()
        self.sp_min_free_margin.setRange(0.0, 10_000_000)
        self.sp_min_free_margin.setDecimals(2)
        self.sp_min_free_margin.setSpecialValueText("—")
        if s.get("min_free_margin"):
            self.sp_min_free_margin.setValue(float(s["min_free_margin"]))
        f3.addRow(i18n.tr("min_free_margin"), self.sp_min_free_margin)
        self.sp_min_margin_level = QDoubleSpinBox()
        self.sp_min_margin_level.setRange(0.0, 10000)
        self.sp_min_margin_level.setSpecialValueText("—")
        if s.get("min_margin_level"):
            self.sp_min_margin_level.setValue(float(s["min_margin_level"]))
        f3.addRow(i18n.tr("min_margin_level"), self.sp_min_margin_level)
        self.sp_equity_stop = QDoubleSpinBox()
        self.sp_equity_stop.setRange(0.0, 100_000_000)
        self.sp_equity_stop.setSpecialValueText("—")
        if s.get("stop_if_equity_below"):
            self.sp_equity_stop.setValue(float(s["stop_if_equity_below"]))
        f3.addRow(i18n.tr("stop_if_equity_below"), self.sp_equity_stop)
        self.sp_float_loss = QDoubleSpinBox()
        self.sp_float_loss.setRange(0.0, 100_000_000)
        self.sp_float_loss.setDecimals(2)
        self.sp_float_loss.setSpecialValueText("—")
        if s.get("close_on_floating_loss"):
            self.sp_float_loss.setValue(float(s["close_on_floating_loss"]))
        f3.addRow(i18n.tr("close_on_floating_loss"), self.sp_float_loss)
        f3.addRow(QLabel(i18n.tr("floating_loss_hint")))
        grid.addWidget(box_risk, 0, col); col += 1

        # ---- SLTP ----
        box_sltp = QGroupBox(i18n.tr("grp_sltp"))
        f4 = QFormLayout(box_sltp)
        self.cb_copy_sl = QCheckBox(i18n.tr("copy_sl"))
        self.cb_copy_sl.setChecked(bool(s.get("copy_sl")))
        f4.addRow(self.cb_copy_sl)
        self.cb_copy_tp = QCheckBox(i18n.tr("copy_tp"))
        self.cb_copy_tp.setChecked(bool(s.get("copy_tp")))
        f4.addRow(self.cb_copy_tp)
        self.cmb_sltp_mode = QComboBox()
        self.cmb_sltp_mode.addItem(i18n.tr("sltp_absolute"), C.SlTpMode.ABSOLUTE.value)
        self.cmb_sltp_mode.addItem(i18n.tr("sltp_distance"), C.SlTpMode.DISTANCE.value)
        self.cmb_sltp_mode.setCurrentIndex(max(
            0, self.cmb_sltp_mode.findData(s.get("sltp_mode"))))
        f4.addRow(i18n.tr("sltp_mode"), self.cmb_sltp_mode)
        self.cb_stops_adjust = QCheckBox(i18n.tr("allow_stops_adjust"))
        self.cb_stops_adjust.setChecked(bool(s.get("allow_stops_adjust")))
        f4.addRow(self.cb_stops_adjust)
        self.cmb_pending_price = QComboBox()
        self.cmb_pending_price.addItem(i18n.tr("sltp_absolute"),
                                       C.PendingPriceMode.ABSOLUTE.value)
        self.cmb_pending_price.addItem(i18n.tr("sltp_distance"),
                                       C.PendingPriceMode.DISTANCE.value)
        self.cmb_pending_price.setCurrentIndex(max(
            0, self.cmb_pending_price.findData(s.get("pending_price_mode"))))
        f4.addRow(i18n.tr("pending_price_mode"), self.cmb_pending_price)
        grid.addWidget(box_sltp, 1, 0)

        # ---- symbols ----
        box_sym = QGroupBox(i18n.tr("grp_symbols"))
        f5 = QFormLayout(box_sym)
        self.ed_allowed_symbols = QLineEdit(s.get("allowed_symbols") or "")
        f5.addRow(i18n.tr("allowed_symbols"), self.ed_allowed_symbols)
        self.ed_directions = QLineEdit(s.get("allowed_directions") or "BUY,SELL")
        f5.addRow(i18n.tr("allowed_directions"), self.ed_directions)
        grid.addWidget(box_sym, 1, 1, 1, col - 1)

        # ---- editing-target banner: shows exactly WHICH master's params
        # are being edited, so the user never sets the wrong account. ----
        banner = QHBoxLayout()
        banner.addWidget(QLabel(i18n.tr("current_target") + ":"))
        self.lbl_target = QLabel(i18n.tr("default_target"))
        self.lbl_target.setStyleSheet("font-weight: 600;")
        banner.addWidget(self.lbl_target)
        banner.addStretch(1)
        self.btn_confirm_master = QPushButton(i18n.tr("confirm_this_master"))
        self.btn_confirm_master.setEnabled(False)
        self.btn_confirm_master.clicked.connect(self._on_confirm_master)
        banner.addWidget(self.btn_confirm_master)
        self.btn_reset_master = QPushButton(i18n.tr("reset_this_master"))
        self.btn_reset_master.setEnabled(False)
        self.btn_reset_master.clicked.connect(self._on_reset_master)
        banner.addWidget(self.btn_reset_master)
        lay.addLayout(banner)

        lay.addLayout(grid)
        buttons = QDialogButtonBox(QDialogButtonBox.Ok | QDialogButtonBox.Cancel)
        _localize_buttons(buttons)
        buttons.accepted.connect(self._save)
        buttons.rejected.connect(self.reject)
        lay.addWidget(buttons)

        # State: which target's params are currently shown in the form.
        # None = follower default; otherwise a master terminal id.
        self._editing_master: Optional[str] = None
        self._orig_settings = dict(s)

    def _on_source_selected(self, row: int) -> None:
        """Clicking a source in the list switches the whole parameter form to
        that follower x master dedicated strategy (or the effective fallback)."""
        # Persist whatever target is currently shown before switching.
        self._persist_current(show_msg=False)
        if row < 0 or row >= len(self._master_ids):
            self._editing_master = None
            params = self._orig_settings
            self.lbl_target.setText(i18n.tr("default_target"))
            self.btn_confirm_master.setEnabled(False)
            self.btn_reset_master.setEnabled(False)
        else:
            mtid = self._master_ids[row]
            self._editing_master = mtid
            mrow = self.controller.repo.get_terminal(mtid)
            mname = (mrow["name"] if mrow else str(mtid)[:6])
            self.lbl_target.setText(f"主账号：{mname}")
            self.btn_confirm_master.setEnabled(True)
            self.btn_reset_master.setEnabled(True)
            dedicated = self.controller.repo.get_slave_master_settings(
                self.terminal_id, mtid)
            if dedicated is not None:
                params = dedicated
            else:
                # fall back: master strategy defaults over follower defaults
                params = dict(self._orig_settings)
                try:
                    st = self.controller.repo.get_master_strategy(mtid)
                except Exception:
                    st = {}
                if st and st.get("enabled") and st.get("updated_at_ms"):
                    for k, v in st.items():
                        if v is not None and k in params:
                            params[k] = v
        self._load_form(params)

    def _load_form(self, p: dict) -> None:
        """Populate every parameter widget from a settings dict."""
        self.cb_enabled.setChecked(bool(p.get("copy_enabled", 1)))
        d = self.cmb_direction.findData(p.get("direction") or "SAME")
        self.cmb_direction.setCurrentIndex(d if d >= 0 else 0)
        self.cb_partial.setChecked(bool(p.get("copy_partial_close", 1)))
        self.cb_pending.setChecked(bool(p.get("copy_pending", 0)))
        self.cb_reconnect.setChecked(bool(p.get("auto_reconnect", 1)))
        mode = self.cmb_lot_mode.findData(p.get("lot_mode"))
        self.cmb_lot_mode.setCurrentIndex(mode if mode >= 0 else 0)
        self.sp_multiplier.setValue(float(p.get("lot_multiplier") or 1.0))
        self.sp_fixed.setValue(float(p.get("fixed_lot") or 0.01))
        self.sp_balance_ratio.setValue(float(p.get("balance_ratio") or 1.0))
        self.sp_equity_ratio.setValue(float(p.get("equity_ratio") or 1.0))
        self.sp_max_lot.setValue(float(p["max_lot"]) if p.get("max_lot") else 0.0)
        self.sp_max_positions.setValue(int(p["max_positions"]) if p.get("max_positions") else 0)
        self.sp_slippage.setValue(int(p.get("max_slippage_points") or 50))
        self.sp_spread.setValue(int(p["max_spread_points"]) if p.get("max_spread_points") else 0)
        self.sp_min_free_margin.setValue(float(p["min_free_margin"]) if p.get("min_free_margin") else 0.0)
        self.sp_min_margin_level.setValue(float(p["min_margin_level"]) if p.get("min_margin_level") else 0.0)
        self.sp_equity_stop.setValue(float(p["stop_if_equity_below"]) if p.get("stop_if_equity_below") else 0.0)
        self.sp_float_loss.setValue(float(p["close_on_floating_loss"]) if p.get("close_on_floating_loss") else 0.0)
        self.cb_copy_sl.setChecked(bool(p.get("copy_sl", 1)))
        self.cb_copy_tp.setChecked(bool(p.get("copy_tp", 1)))
        sm = self.cmb_sltp_mode.findData(p.get("sltp_mode"))
        self.cmb_sltp_mode.setCurrentIndex(sm if sm >= 0 else 0)
        self.cb_stops_adjust.setChecked(bool(p.get("allow_stops_adjust", 0)))
        pm = self.cmb_pending_price.findData(p.get("pending_price_mode"))
        self.cmb_pending_price.setCurrentIndex(pm if pm >= 0 else 0)
        self.ed_allowed_symbols.setText(p.get("allowed_symbols") or "")
        self.ed_directions.setText(p.get("allowed_directions") or "BUY,SELL")

    def _form_values(self) -> dict:
        return dict(
            copy_enabled=int(self.cb_enabled.isChecked()),
            direction=self.cmb_direction.currentData() or "SAME",
            copy_partial_close=int(self.cb_partial.isChecked()),
            copy_pending=int(self.cb_pending.isChecked()),
            auto_reconnect=int(self.cb_reconnect.isChecked()),
            lot_mode=self.cmb_lot_mode.currentData(),
            lot_multiplier=self.sp_multiplier.value(),
            fixed_lot=self.sp_fixed.value(),
            balance_ratio=self.sp_balance_ratio.value(),
            equity_ratio=self.sp_equity_ratio.value(),
            max_lot=(self.sp_max_lot.value() or None),
            max_positions=(self.sp_max_positions.value() or None),
            max_slippage_points=self.sp_slippage.value(),
            max_spread_points=(self.sp_spread.value() or None),
            min_free_margin=(self.sp_min_free_margin.value() or None),
            min_margin_level=(self.sp_min_margin_level.value() or None),
            stop_if_equity_below=(self.sp_equity_stop.value() or None),
            close_on_floating_loss=float(self.sp_float_loss.value() or 0.0),
            copy_sl=int(self.cb_copy_sl.isChecked()),
            copy_tp=int(self.cb_copy_tp.isChecked()),
            sltp_mode=self.cmb_sltp_mode.currentData(),
            allow_stops_adjust=int(self.cb_stops_adjust.isChecked()),
            pending_price_mode=self.cmb_pending_price.currentData(),
            allowed_symbols=self.ed_allowed_symbols.text().strip(),
            allowed_directions=self.ed_directions.text().strip() or "BUY,SELL",
        )

    def _persist_current(self, show_msg: bool = False) -> None:
        """Save the currently displayed target (default or a master)."""
        values = self._form_values()
        if self._editing_master is None:
            self.controller.update_slave_settings(self.terminal_id, **values)
        else:
            self.controller.repo.update_slave_master_settings(
                self.terminal_id, self._editing_master, **values)
            if show_msg:
                QMessageBox.information(self, i18n.tr("confirm_this_master"),
                                        i18n.tr("master_param_saved"))

    def _on_confirm_master(self) -> None:
        if self._editing_master is None:
            return
        self._persist_current(show_msg=True)
        # update fallback source of truth for later fallback loads
        self._orig_settings = dict(
            self.controller.repo.get_slave_settings(self.terminal_id))

    def _on_reset_master(self) -> None:
        if self._editing_master is None:
            return
        self.controller.repo.delete_slave_master_settings(
            self.terminal_id, self._editing_master)
        # reload fallback params for this master
        params = dict(self._orig_settings)
        try:
            st = self.controller.repo.get_master_strategy(
                self._editing_master)
        except Exception:
            st = {}
        if st and st.get("enabled") and st.get("updated_at_ms"):
            for k, v in st.items():
                if v is not None and k in params:
                    params[k] = v
        self._load_form(params)
        QMessageBox.information(self, i18n.tr("reset_this_master"),
                                i18n.tr("master_param_saved"))

    def _save(self) -> None:
        # persist the currently shown target first
        self._persist_current()
        # signal-source bindings from the checklist
        chosen = [mtid for i, mtid in enumerate(self._master_ids)
                  if self.src_list.item(i).checkState() == Qt.Checked]
        self.controller.set_signal_sources(self.terminal_id, chosen)
        self.accept()



class MasterStrategyDialog(QDialog):
    """Per-signal-source (master) copy strategy overrides.

    Settings saved here are applied when dispatching THIS master's events,
    overriding the follower account's defaults. Blank/unset fields fall back
    to the follower's own settings (legacy behaviour).
    """
    def __init__(self, parent, controller, terminal_id: str):
        super().__init__(parent)
        self.controller = controller
        self.terminal_id = terminal_id
        s = controller.repo.get_master_strategy(terminal_id)
        row = controller.repo.get_terminal(terminal_id)
        name = (row["name"] if row else terminal_id)
        self.setWindowTitle(f"{i18n.tr('master_strategy')} — {name}")
        self.setMinimumWidth(720)

        lay = QVBoxLayout(self)
        grid = QGridLayout()
        col = 0

        # ---- enable + direction ----
        box_basic = QGroupBox(i18n.tr("grp_basic"))
        fb = QFormLayout(box_basic)
        self.cb_enabled = QCheckBox(i18n.tr("strategy_enabled"))
        self.cb_enabled.setChecked(bool(s.get("enabled", 1)))
        fb.addRow(self.cb_enabled)
        self.cmb_direction = QComboBox()
        self.cmb_direction.addItem(i18n.tr("dir_same"), "SAME")
        self.cmb_direction.addItem(i18n.tr("dir_reverse"), "REVERSE")
        idx = max(0, self.cmb_direction.findData(s.get("direction") or "SAME"))
        self.cmb_direction.setCurrentIndex(idx)
        fb.addRow(i18n.tr("direction"), self.cmb_direction)
        # lot mode + values
        self.cmb_lot_mode = QComboBox()
        for mode, label_key in [
            (C.LotMode.SAME.value, "lot_mode_same"),
            (C.LotMode.MULTIPLIER.value, "lot_mode_multiplier"),
            (C.LotMode.FIXED.value, "lot_mode_fixed"),
            (C.LotMode.BALANCE_RATIO.value, "lot_mode_balance_ratio"),
            (C.LotMode.EQUITY_RATIO.value, "lot_mode_equity_ratio"),
        ]:
            self.cmb_lot_mode.addItem(i18n.tr(label_key), mode)
        if s.get("lot_mode"):
            self.cmb_lot_mode.setCurrentIndex(
                max(0, self.cmb_lot_mode.findData(s["lot_mode"])))
        else:
            self.cmb_lot_mode.setCurrentIndex(-1)
        fb.addRow(i18n.tr("lot_mode"), self.cmb_lot_mode)
        self.sp_multiplier = QDoubleSpinBox()
        self.sp_multiplier.setRange(0.01, 100.0)
        self.sp_multiplier.setSingleStep(0.1)
        self.sp_multiplier.setValue(float(s.get("lot_multiplier") or 1.0))
        fb.addRow(i18n.tr("lot_multiplier"), self.sp_multiplier)
        self.sp_fixed = QDoubleSpinBox()
        self.sp_fixed.setRange(0.01, 1000.0)
        self.sp_fixed.setDecimals(2)
        self.sp_fixed.setValue(float(s.get("fixed_lot") or 0.01))
        fb.addRow(i18n.tr("fixed_lot"), self.sp_fixed)
        self.sp_balance_ratio = QDoubleSpinBox()
        self.sp_balance_ratio.setRange(0.01, 100.0)
        self.sp_balance_ratio.setValue(float(s.get("balance_ratio") or 1.0))
        fb.addRow(i18n.tr("balance_ratio"), self.sp_balance_ratio)
        self.sp_equity_ratio = QDoubleSpinBox()
        self.sp_equity_ratio.setRange(0.01, 100.0)
        self.sp_equity_ratio.setValue(float(s.get("equity_ratio") or 1.0))
        fb.addRow(i18n.tr("equity_ratio"), self.sp_equity_ratio)
        grid.addWidget(box_basic, 0, col); col += 1

        # ---- lot limit ----
        box_lot = QGroupBox(i18n.tr("grp_lot_limit"))
        fl = QFormLayout(box_lot)
        self.sp_max_lot = QDoubleSpinBox()
        self.sp_max_lot.setRange(0.0, 1000.0)
        self.sp_max_lot.setSpecialValueText("—")
        if s.get("max_lot"):
            self.sp_max_lot.setValue(float(s["max_lot"]))
        fl.addRow(i18n.tr("max_lot"), self.sp_max_lot)
        self.cb_partial = QCheckBox(i18n.tr("copy_partial"))
        self.cb_partial.setChecked(
            bool(s["copy_partial_close"]) if s.get("copy_partial_close") is not None
            else True)
        fl.addRow(self.cb_partial)
        self.cb_copy_sl = QCheckBox(i18n.tr("copy_sl"))
        self.cb_copy_sl.setChecked(
            bool(s["copy_sl"]) if s.get("copy_sl") is not None else True)
        fl.addRow(self.cb_copy_sl)
        self.cb_copy_tp = QCheckBox(i18n.tr("copy_tp"))
        self.cb_copy_tp.setChecked(
            bool(s["copy_tp"]) if s.get("copy_tp") is not None else True)
        fl.addRow(self.cb_copy_tp)
        grid.addWidget(box_lot, 0, col); col += 1

        # ---- signal filter ----
        box_sig = QGroupBox(i18n.tr("grp_signal_limit"))
        fs = QFormLayout(box_sig)
        self.ed_allowed_symbols = QLineEdit(s.get("allowed_symbols") or "")
        fs.addRow(i18n.tr("allowed_symbols"), self.ed_allowed_symbols)
        self.sp_slippage = QSpinBox()
        self.sp_slippage.setRange(1, 1000)
        self.sp_slippage.setValue(int(s.get("max_slippage_points") or 50))
        fs.addRow(i18n.tr("max_slippage"), self.sp_slippage)
        self.ed_note = QLineEdit(s.get("note") or "")
        fs.addRow(i18n.tr("strategy_note"), self.ed_note)
        grid.addWidget(box_sig, 0, col); col += 1

        lay.addLayout(grid)
        hint = QLabel(i18n.tr("strategy_hint"))
        hint.setStyleSheet(f"color: {_theme_dim()};")
        lay.addWidget(hint)
        buttons = QDialogButtonBox(QDialogButtonBox.Ok | QDialogButtonBox.Cancel)
        _localize_buttons(buttons)
        buttons.accepted.connect(self._save)
        buttons.rejected.connect(self.reject)
        lay.addWidget(buttons)

    def _save(self) -> None:
        enabled = int(self.cb_enabled.isChecked())
        self.controller.repo.update_master_strategy(
            self.terminal_id,
            enabled=enabled,
            direction=self.cmb_direction.currentData() or "SAME",
            lot_mode=self.cmb_lot_mode.currentData(),
            lot_multiplier=self.sp_multiplier.value(),
            fixed_lot=self.sp_fixed.value(),
            balance_ratio=self.sp_balance_ratio.value(),
            equity_ratio=self.sp_equity_ratio.value(),
            max_lot=(self.sp_max_lot.value() or None),
            copy_sl=int(self.cb_copy_sl.isChecked()),
            copy_tp=int(self.cb_copy_tp.isChecked()),
            copy_partial_close=int(self.cb_partial.isChecked()),
            max_slippage_points=self.sp_slippage.value(),
            allowed_symbols=self.ed_allowed_symbols.text().strip(),
            note=self.ed_note.text().strip(),
        )
        self.controller._publish_state()
        self.accept()


def _theme_dim() -> str:
    """Dim text colour without importing theme at module load (avoids cycles)."""
    try:
        from app.ui import theme
        return theme.TEXT_DIM
    except Exception:
        "#8b949e"


class SymbolMapDialog(QDialog):
    def __init__(self, parent, controller, terminal_id: str):
        super().__init__(parent)
        self.controller = controller
        self.terminal_id = terminal_id
        self.setWindowTitle(f"{i18n.tr('symbol_mapping')} — "
                            f"{controller.runtimes[terminal_id].row.get('name')}")
        self.setMinimumSize(560, 420)
        lay = QVBoxLayout(self)

        self.tbl = QTableWidget(0, 4)
        self.tbl.setHorizontalHeaderLabels([
            i18n.tr("map_master_symbol"), i18n.tr("map_slave_symbol"),
            i18n.tr("map_status"), i18n.tr("map_note")])
        self.tbl.horizontalHeader().setSectionResizeMode(QHeaderView.Stretch)
        self.tbl.verticalHeader().setVisible(False)
        lay.addWidget(self.tbl, 1)

        row = QHBoxLayout()
        self.ed_master = QLineEdit()
        self.ed_master.setPlaceholderText(i18n.tr("map_master_symbol"))
        self.ed_slave = QLineEdit()
        self.ed_slave.setPlaceholderText(i18n.tr("map_slave_symbol"))
        btn_add = QPushButton(i18n.tr("map_add"))
        btn_add.clicked.connect(self._add_mapping)
        row.addWidget(self.ed_master, 1)
        row.addWidget(self.ed_slave, 1)
        row.addWidget(btn_add)
        lay.addLayout(row)

        buttons = QDialogButtonBox(QDialogButtonBox.Close)
        _localize_buttons(buttons)
        buttons.rejected.connect(self.reject)
        buttons.clicked.connect(self.reject)
        lay.addWidget(buttons)
        self._reload()

    def _reload(self) -> None:
        maps = self.controller.list_symbol_maps(self.terminal_id)
        self.tbl.setRowCount(len(maps))
        for r, m in enumerate(maps):
            for c, v in enumerate([m["master_symbol"], m["slave_symbol"] or "—",
                                   m["status"], m["note"] or ""]):
                item = QTableWidgetItem(str(v))
                item.setFlags(item.flags() & ~Qt.ItemIsEditable)
                self.tbl.setItem(r, c, item)

    def _add_mapping(self) -> None:
        master = self.ed_master.text().strip()
        slave = self.ed_slave.text().strip()
        if not master:
            return
        rt = self.controller.runtimes[self.terminal_id]
        if slave and rt.symbols and slave not in rt.symbols:
            ret = QMessageBox.question(
                self, i18n.tr("error"),
                f"'{slave}' not in this account's symbol list. Save anyway?")
            if ret != QMessageBox.Yes:
                return
        self.controller.set_symbol_map(self.terminal_id, master,
                                       slave or None, verified=bool(slave))
        self.ed_master.clear()
        self.ed_slave.clear()
        self._reload()


class AppSettingsDialog(QDialog):
    def __init__(self, parent, controller):
        super().__init__(parent)
        self.controller = controller
        self.setWindowTitle(i18n.tr("app_settings"))
        form = QFormLayout(self)
        self.sp_master = QSpinBox()
        self.sp_master.setRange(25, 1000)
        self.sp_master.setValue(controller.repo.get_setting_int(
            "poll_ms_master", 50))
        form.addRow(i18n.tr("poll_master_ms"), self.sp_master)
        self.sp_slave = QSpinBox()
        self.sp_slave.setRange(100, 5000)
        self.sp_slave.setValue(controller.repo.get_setting_int(
            "poll_ms_slave", 250))
        form.addRow(i18n.tr("poll_slave_ms"), self.sp_slave)
        self.sp_window = QSpinBox()
        self.sp_window.setRange(60, 7200)
        self.sp_window.setValue(controller.repo.get_setting_int(
            "deal_window_sec", 600))
        form.addRow(i18n.tr("deal_window_sec"), self.sp_window)
        self.cb_precheck = QCheckBox(i18n.tr("precheck_margin"))
        self.cb_precheck.setChecked(bool(controller.repo.get_setting_int(
            "precheck_margin", 1)))
        form.addRow(self.cb_precheck)

        buttons = QDialogButtonBox(QDialogButtonBox.Ok | QDialogButtonBox.Cancel)
        _localize_buttons(buttons)
        buttons.accepted.connect(self._save)
        buttons.rejected.connect(self.reject)
        form.addRow(buttons)

    def _save(self) -> None:
        self.controller.set_global_setting(
            "poll_ms_master", str(self.sp_master.value()))
        self.controller.set_global_setting(
            "poll_ms_slave", str(self.sp_slave.value()))
        self.controller.set_global_setting(
            "deal_window_sec", str(self.sp_window.value()))
        self.controller.set_global_setting(
            "precheck_margin", "1" if self.cb_precheck.isChecked() else "0")
        self.accept()
