"""Qt application bootstrap: theme, direction (RTL for Persian), main window."""
from __future__ import annotations

import os
import sys

from PySide6.QtCore import Qt
from PySide6.QtGui import QIcon
from PySide6.QtWidgets import QApplication, QDialog

from app.core.utils import resource_path
from app.ui import i18n
from app.ui import theme


def _data_dir(controller) -> str:
    return getattr(controller, "data_dir", None) or os.path.join(
        os.environ.get("LOCALAPPDATA", os.path.expanduser("~")),
        "TradingCopier")


def _config_needs_setup(config_path: str) -> bool:
    """True when the shipped receiver.json has no usable connection info."""
    if not config_path or not os.path.exists(config_path):
        return False
    try:
        from app.security import load_protected_config
        data = load_protected_config(config_path)
    except Exception:
        return False
    url = str(data.get("url") or "").strip()
    directory = str(data.get("directory_url") or "").strip()
    token = str(data.get("token") or "").strip()
    return (not url or url.startswith("ws://你的")) and not directory \
        and token in ("", "CHANGE_ME", "与relay.json相同的token")


def bootstrap_app(controller, config_path: str = "") -> Optional[QApplication]:
    """Create the QApplication, run the license gate, return app or None.

    None means the license was rejected (caller must abort before starting
    any signal bridge). Licensing is opt-in: without xcat_public.pem shipped,
    this always succeeds.
    """
    lang = controller.repo.get_setting("language", "zh")
    if not controller.repo.get_setting("language_migrated_v2", ""):
        lang = "zh"
        controller.repo.set_setting("language", "zh")
        controller.repo.set_setting("language_migrated_v2", "1")
    i18n.set_lang(lang)

    app = QApplication.instance() or QApplication(sys.argv)
    app.setApplicationName("XCAT-Cross Copy")
    ico_path = resource_path(os.path.join("app", "ui", "assets", "xcat.ico"))
    if os.path.exists(ico_path):
        app.setWindowIcon(QIcon(ico_path))
    app.setStyleSheet(theme.QSS)
    if i18n.LANG == "fa":
        app.setLayoutDirection(Qt.RightToLeft)
    else:
        app.setLayoutDirection(Qt.LeftToRight)

    # 会员登录闸门（替换老的机器码/授权码激活）：
    # 先用本地缓存的 JWT 静默续期；失败则弹会员登录框。
    # 登录/续期的结果（令牌+连接地址）由对话框写回 receiver.json，cross_main 随后重载。
    from app import member_client
    from app.security import load_protected_config, save_protected_config
    site = member_client.DEFAULT_SITE
    cached_jwt = ""
    if config_path and os.path.exists(config_path):
        try:
            cached = load_protected_config(config_path)
            site = str(cached.get("member_site_url") or "").strip() or site
            cached_jwt = str(cached.get("member_jwt") or "").strip()
        except Exception:
            cached_jwt = ""

    need_login = True
    if cached_jwt:
        try:
            info = member_client.restore(site, cached_jwt)
            _apply_bootstrap(config_path, info, cached_jwt)
            controller.member_info = info
            need_login = False
        except Exception:
            need_login = True

    if need_login:
        from app.ui.member_login_dialog import MemberLoginDialog
        dlg = MemberLoginDialog(site_url=site, config_path=config_path)
        # PySide6 的枚举不能从实例上取（dlg.Accepted 会抛 AttributeError），
        # 必须走类枚举；用 int() 兼容 exec() 返回的 int 与枚举类型。
        if int(dlg.exec()) != int(QDialog.DialogCode.Accepted):
            return None
        controller.member_info = dlg.result_info
    return app


def _apply_bootstrap(config_path: str, info: dict, jwt: str = "") -> None:
    """把引导结果写回 receiver.json（静默续期路径用；登录路径由对话框写）。"""
    if not config_path or not os.path.exists(config_path):
        return
    try:
        from app.security import load_protected_config, save_protected_config
        data = load_protected_config(config_path)
        if jwt:
            data["member_jwt"] = jwt
        if info.get("email"):
            data["member_email"] = info["email"]
        if info.get("token"):
            data["sub_token"] = info["token"]
        conns = info.get("connections") or []
        if conns:
            first = conns[0]
            data["url"] = first.get("ws_url") or data.get("url", "")
            if first.get("token"):
                data["token"] = first["token"]
            data["relay_source_key"] = first.get("source_key", "")
        save_protected_config(config_path, data)
    except Exception:
        pass


def run_app(controller, app=None) -> int:
    if app is None:
        app = bootstrap_app(controller)
        if app is None:
            return 1

    from app.ui.main_window import MainWindow
    win = MainWindow(controller)
    win.show()
    return app.exec()
