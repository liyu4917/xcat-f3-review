# -*- coding: utf-8 -*-
"""会员登录对话框：邮箱密码登录 + 自动获取令牌/连接地址。

替换老的「机器码 + 授权码 + 手填令牌」激活框。
登录成功 -> 调 /api/client/bootstrap 拿令牌+地址+状态 -> 写回 receiver.json -> 接受。
"""
from __future__ import annotations

import os
import threading

from PySide6.QtCore import QObject, Signal, QThread, Qt
from PySide6.QtGui import QFont
from PySide6.QtWidgets import (
    QDialog, QHBoxLayout, QLabel, QLineEdit, QPushButton, QVBoxLayout,
)

from app.ui import theme
from app import member_client


class _LoginWorker(QObject):
    done = Signal(dict)
    failed = Signal(str)

    def __init__(self, site: str, email: str, password: str):
        super().__init__()
        self.site, self.email, self.password = site, email, password

    def run(self):
        try:
            jwt = member_client.login(self.site, self.email, self.password)
            info = member_client.bootstrap(self.site, jwt)
            self.done.emit({"jwt": jwt, "info": info})
        except Exception as exc:
            self.failed.emit(str(exc))


class MemberLoginDialog(QDialog):
    """Modal member login gate shown before the main window."""

    def __init__(self, site_url: str = "", config_path: str = "", parent=None):
        super().__init__(parent)
        self.site_url = site_url or member_client.DEFAULT_SITE
        self.config_path = config_path
        self.result_info: dict = {}
        self.setWindowTitle("XCAT-Cross · 会员登录")
        self.setMinimumWidth(440)
        self.setModal(True)

        lay = QVBoxLayout(self)
        lay.setContentsMargins(26, 22, 26, 20)
        lay.setSpacing(12)

        logo_path = os.path.join(os.path.dirname(__file__), "assets", "xcat_logo.png")
        if os.path.exists(logo_path):
            from PySide6.QtGui import QPixmap
            pic = QLabel()
            pic.setPixmap(QPixmap(logo_path).scaled(56, 56))
            pic.setAlignment(Qt.AlignCenter)
            lay.addWidget(pic)

        title = QLabel("会员登录")
        title.setFont(QFont("Microsoft YaHei UI", 16, QFont.Bold))
        title.setStyleSheet(f"color: {theme.ACCENT};")
        title.setAlignment(Qt.AlignCenter)
        lay.addWidget(title)

        hint = QLabel("登录后自动获取跟单凭证与连接地址，无需手动填写令牌")
        hint.setWordWrap(True)
        hint.setStyleSheet(f"color: {theme.TEXT_DIM};")
        hint.setAlignment(Qt.AlignCenter)
        lay.addWidget(hint)

        lay.addWidget(QLabel("邮箱"))
        self.le_email = QLineEdit()
        self.le_email.setPlaceholderText("you@example.com")
        lay.addWidget(self.le_email)

        lay.addWidget(QLabel("密码"))
        self.le_pass = QLineEdit()
        self.le_pass.setEchoMode(QLineEdit.Password)
        self.le_pass.setPlaceholderText("会员站密码")
        lay.addWidget(self.le_pass)

        self.lbl_status = QLabel("")
        self.lbl_status.setWordWrap(True)
        lay.addWidget(self.lbl_status)

        btn_row = QHBoxLayout()
        btn_row.addStretch(1)
        self.btn_login = QPushButton("登录")
        self.btn_login.setObjectName("primary")
        self.btn_login.clicked.connect(self._do_login)
        btn_row.addWidget(self.btn_login)
        btn_site = QPushButton("前往会员站")
        btn_site.clicked.connect(self._open_site)
        btn_row.addWidget(btn_site)
        btn_quit = QPushButton("退出")
        btn_quit.clicked.connect(self.reject)
        btn_row.addWidget(btn_quit)
        lay.addLayout(btn_row)

    def _open_site(self):
        from PySide6.QtGui import QDesktopServices
        from PySide6.QtCore import QUrl
        QDesktopServices.openUrl(QUrl(self.site_url))

    def _set_busy(self, busy: bool):
        self.btn_login.setEnabled(not busy)
        self.btn_login.setText("登录中…" if busy else "登录")

    def _do_login(self):
        email = self.le_email.text().strip()
        password = self.le_pass.text()
        if not email or not password:
            self.lbl_status.setText("请填写邮箱和密码")
            self.lbl_status.setStyleSheet(f"color: {theme.RED};")
            return
        self._set_busy(True)
        self.lbl_status.setText("正在登录会员站…")
        self.lbl_status.setStyleSheet(f"color: {theme.TEXT_DIM};")

        self.thread = QThread(self)
        self.worker = _LoginWorker(self.site_url, email, password)
        self.worker.moveToThread(self.thread)
        self.thread.started.connect(self.worker.run)
        self.worker.done.connect(self._on_done)
        self.worker.failed.connect(self._on_failed)
        self.thread.start()

    def _on_done(self, payload: dict):
        self.result_info = payload.get("info", {})
        self._persist(payload)
        self.thread.quit()
        self._set_busy(False)
        info = self.result_info
        if info.get("need_subscribe"):
            self.lbl_status.setText("登录成功，但尚未订阅信号源。可先进软件查看，订阅后用「会员站」续费。")
            self.lbl_status.setStyleSheet(f"color: {theme.YELLOW};")
        else:
            self.lbl_status.setText("✓ 登录成功，凭证与连接地址已自动配置")
            self.lbl_status.setStyleSheet(f"color: {theme.GREEN};")
        self.accept()

    def _on_failed(self, msg: str):
        self.thread.quit()
        self._set_busy(False)
        self.lbl_status.setText(f"登录失败：{msg}")
        self.lbl_status.setStyleSheet(f"color: {theme.RED};")

    def _persist(self, payload: dict):
        """把 JWT + 令牌 + 连接地址写回 receiver.json（加密存储）。"""
        if not self.config_path or not os.path.exists(self.config_path):
            return
        try:
            from app.security import load_protected_config, save_protected_config
            data = load_protected_config(self.config_path)
            info = payload.get("info", {})
            data["member_jwt"] = payload.get("jwt", "")
            data["member_email"] = info.get("email", "")
            data["member_site_url"] = info.get("member_site_url") or self.site_url
            if info.get("token"):
                data["sub_token"] = info["token"]
            # 取第一个已订阅源的连接地址写入 url/token。
            conns = info.get("connections") or []
            if conns:
                first = conns[0]
                data["url"] = first.get("ws_url") or data.get("url", "")
                if first.get("token"):
                    data["token"] = first["token"]
                data["relay_source_key"] = first.get("source_key", "")
            save_protected_config(self.config_path, data)
        except Exception as exc:
            self.lbl_status.setText(f"登录成功，但保存配置失败：{exc}")
