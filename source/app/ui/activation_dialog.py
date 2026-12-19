"""First-run activation dialog: show machine code, accept a license code."""
from __future__ import annotations

import os

from PySide6.QtCore import Qt
from PySide6.QtGui import QFont
from PySide6.QtWidgets import (
    QDialog, QHBoxLayout, QLabel, QLineEdit, QPushButton, QVBoxLayout,
    QMessageBox,
)

from app.ui import theme
from app.security.license import (
    LicenseError, verify_license, license_status, save_license_code,
)


class ActivationDialog(QDialog):
    """Modal license gate shown before the main window when licensing is on.

    ``pub_pem`` is the embedded public key; ``data_dir`` is where the accepted
    license code is persisted. Returns QDialog.Accepted only with a valid,
    unexpired, machine-matching license.
    """

    def __init__(self, pub_pem: str, machine: str, data_dir: str,
                 existing_code: str = "", config_path: str = "",
                 need_config: bool = False, parent=None):
        super().__init__(parent)
        self.pub_pem = pub_pem
        self.machine = machine
        self.data_dir = data_dir
        self.config_path = config_path
        self.need_config = need_config
        self.setWindowTitle("XCAT-Cross Copy 授权激活")
        self.setMinimumWidth(560)
        self.setModal(True)

        lay = QVBoxLayout(self)
        lay.setContentsMargins(22, 20, 22, 18)
        lay.setSpacing(12)

        title = QLabel("软件授权激活")
        title.setFont(QFont("Microsoft YaHei UI", 15, QFont.Bold))
        title.setStyleSheet(f"color: {theme.ACCENT};")
        lay.addWidget(title)

        hint = QLabel(
            "本软件需授权使用。请把下面的机器码发给软件作者，"
            "取得授权码后粘贴到输入框。")
        hint.setWordWrap(True)
        hint.setStyleSheet(f"color: {theme.TEXT_DIM};")
        lay.addWidget(hint)

        mc_row = QHBoxLayout()
        mc_row.addWidget(QLabel("本机机器码："))
        self.le_machine = QLineEdit(machine)
        self.le_machine.setReadOnly(True)
        self.le_machine.setStyleSheet(
            f"color: {theme.GREEN}; font-family: Consolas; font-size: 13px;")
        mc_row.addWidget(self.le_machine, stretch=1)
        btn_copy = QPushButton("复制")
        btn_copy.clicked.connect(self._copy_machine)
        mc_row.addWidget(btn_copy)
        lay.addLayout(mc_row)

        lay.addWidget(QLabel("授权码："))
        self.le_code = QLineEdit(existing_code)
        self.le_code.setPlaceholderText("XCAT1. ...")
        lay.addWidget(self.le_code)

        # 首次连接配置 (安装包内置空白配置时显示). 免填 IP: 只填黄页地址+token.
        self.le_dir_url = None
        self.le_dir_token = None
        self.le_url = None
        self.le_token = None
        self.le_credential = None
        self.le_sub_token = None
        if need_config:
            cfg_hint = QLabel(
                "首次使用：填写连接信息（推荐只填黄页地址，自动发现主账号，免填 IP）。")
            cfg_hint.setWordWrap(True)
            cfg_hint.setStyleSheet(f"color: {theme.ACCENT};")
            lay.addWidget(cfg_hint)
            row = QHBoxLayout()
            row.addWidget(QLabel("黄页地址："))
            self.le_dir_url = QLineEdit()
            self.le_dir_url.setPlaceholderText("http://黄页服务器IP:8790")
            row.addWidget(self.le_dir_url, stretch=1)
            lay.addLayout(row)
            row = QHBoxLayout()
            row.addWidget(QLabel("黄页令牌："))
            self.le_dir_token = QLineEdit()
            row.addWidget(self.le_dir_token, stretch=1)
            lay.addLayout(row)
            row = QHBoxLayout()
            row.addWidget(QLabel("直连地址："))
            self.le_url = QLineEdit()
            self.le_url.setPlaceholderText("ws://VPS_IP:8766 （不用黄页时填）")
            row.addWidget(self.le_url, stretch=1)
            lay.addLayout(row)
            row = QHBoxLayout()
            row.addWidget(QLabel("连接令牌："))
            self.le_token = QLineEdit()
            row.addWidget(self.le_token, stretch=1)
            lay.addLayout(row)
            row = QHBoxLayout()
            row.addWidget(QLabel("订阅钥匙："))
            self.le_credential = QLineEdit()
            self.le_credential.setPlaceholderText("从会员中心「我的钥匙」复制；信号源开启 Ed25519 门禁时必填")
            row.addWidget(self.le_credential, stretch=1)
            lay.addLayout(row)
            row = QHBoxLayout()
            row.addWidget(QLabel("订阅令牌："))
            self.le_sub_token = QLineEdit()
            self.le_sub_token.setPlaceholderText("从会员中心「订阅令牌」复制；信号源开启令牌门禁时必填")
            row.addWidget(self.le_sub_token, stretch=1)
            lay.addLayout(row)

        self.lbl_status = QLabel("")
        self.lbl_status.setWordWrap(True)
        lay.addWidget(self.lbl_status)

        btn_row = QHBoxLayout()
        btn_row.addStretch(1)
        self.btn_activate = QPushButton("激活")
        self.btn_activate.setObjectName("primary")
        self.btn_activate.clicked.connect(self._activate)
        btn_row.addWidget(self.btn_activate)
        btn_quit = QPushButton("退出")
        btn_quit.clicked.connect(self.reject)
        btn_row.addWidget(btn_quit)
        lay.addLayout(btn_row)

        if existing_code:
            self._validate(existing_code, quiet=True)

    def _copy_machine(self) -> None:
        from PySide6.QtWidgets import QApplication
        QApplication.clipboard().setText(self.machine)
        self.lbl_status.setText("机器码已复制，发给软件作者即可。")
        self.lbl_status.setStyleSheet(f"color: {theme.GREEN};")

    def _validate(self, code: str, quiet: bool = False) -> bool:
        try:
            info = verify_license(code, self.pub_pem, self.machine)
            ok, msg = license_status(info)
        except LicenseError as exc:
            if not quiet:
                self.lbl_status.setText(str(exc))
                self.lbl_status.setStyleSheet(f"color: {theme.RED};")
            return False
        if not ok:
            if not quiet:
                self.lbl_status.setText(msg)
                self.lbl_status.setStyleSheet(f"color: {theme.RED};")
            return False
        self.lbl_status.setText(f"✓ {msg}（到期 {info.expire}）")
        self.lbl_status.setStyleSheet(f"color: {theme.GREEN};")
        return True

    def _activate(self) -> None:
        code = self.le_code.text().strip()
        if not code:
            self.lbl_status.setText("请先粘贴授权码。")
            self.lbl_status.setStyleSheet(f"color: {theme.RED};")
            return
        if not self._validate(code):
            return
        # 首次连接配置: 写到 receiver.json 并用本机机器码加密.
        if self.need_config and self.config_path:
            if not self._save_config():
                return
        save_license_code(self.data_dir, code)
        QMessageBox.information(self, "激活成功", "授权已激活，软件即将启动。")
        self.accept()

    def _save_config(self) -> bool:
        import json
        try:
            from app.security import load_protected_config, save_protected_config
            data = {}
            if self.config_path and os.path.exists(self.config_path):
                data = load_protected_config(self.config_path)
            data["directory_url"] = self.le_dir_url.text().strip() if self.le_dir_url else ""
            data["directory_token"] = self.le_dir_token.text().strip() if self.le_dir_token else ""
            data["url"] = (self.le_url.text().strip() if self.le_url else "") or data.get("url", "")
            token = self.le_token.text().strip() if self.le_token else ""
            if token:
                data["token"] = token
            cred = self.le_credential.text().strip() if self.le_credential else ""
            if cred:
                data["credential"] = cred
            sub_token = self.le_sub_token.text().strip() if self.le_sub_token else ""
            if sub_token:
                data["sub_token"] = sub_token
            if not data.get("directory_url") and not data.get("url"):
                self.lbl_status.setText("请至少填写黄页地址或直连地址。")
                self.lbl_status.setStyleSheet(f"color: {theme.RED};")
                return False
            save_protected_config(self.config_path, data)
            return True
        except Exception as exc:
            self.lbl_status.setText(f"保存连接配置失败: {exc}")
            self.lbl_status.setStyleSheet(f"color: {theme.RED};")
            return False
