"""Startup license gate.

Licensing is opt-in by shipping a ``xcat_public.pem`` file next to the app.
- No public key file -> licensing disabled (current installs keep working).
- Public key present  -> require a valid, machine-bound, unexpired license.

This lets the owner roll out licensing only in new builds and keeps existing
users untouched until they upgrade.
"""
from __future__ import annotations

import os
import sys
from datetime import date
from pathlib import Path
from typing import Optional

from app.security.license import (
    LicenseError, check_clock, load_license_code, record_run,
    verify_license, license_status,
)
from app.security.machine import machine_code

PUB_KEY_FILENAME = "xcat_public.pem"
BOOTSTRAP_FILENAME = "xcat_owner_license.txt"


def _find_file(filename: str) -> Optional[Path]:
    exe_dir = Path(os.path.dirname(sys.executable))
    candidates = [
        exe_dir / filename,
        Path.cwd() / filename,
    ]
    try:
        candidates.append(Path(__file__).resolve().parents[2] / filename)
    except Exception:
        pass
    for c in candidates:
        if c.exists():
            return c
    return None


def bootstrap_license_path() -> Optional[Path]:
    """Owner's pre-issued, machine-bound license shipped with installers.

    It auto-activates only on the owner's machine; copying it elsewhere fails
    the machine check, so it is safe to include in every installer.
    """
    return _find_file(BOOTSTRAP_FILENAME)


def public_key_path() -> Path:
    """Look for the public key beside the exe, then beside this source file."""
    exe_dir = Path(os.path.dirname(sys.executable))
    candidates = [
        exe_dir / PUB_KEY_FILENAME,
        Path.cwd() / PUB_KEY_FILENAME,
    ]
    try:
        candidates.append(Path(__file__).resolve().parents[2] / PUB_KEY_FILENAME)
    except Exception:
        pass
    for c in candidates:
        if c.exists():
            return c
    return candidates[0]


def licensing_enabled() -> bool:
    return public_key_path().exists()


def check_license(data_dir: str) -> Optional[str]:
    """Return None if OK/licensing-off, otherwise an error message.

    Called at startup before the main window. The caller decides whether to
    show the activation dialog or abort.
    """
    if not licensing_enabled():
        return None
    try:
        pub_pem = public_key_path().read_text(encoding="ascii")
    except Exception as exc:
        return f"读取授权公钥失败: {exc}"
    try:
        check_clock(data_dir)
        code = load_license_code(data_dir)
        if not code:
            # Try the owner's bootstrap license (machine-bound; only works on
            # the owner's own machine).
            boot = bootstrap_license_path()
            if boot:
                boot_code = boot.read_text(encoding="ascii").strip()
                try:
                    info = verify_license(boot_code, pub_pem, machine_code())
                    ok, _ = license_status(info)
                    if ok:
                        from app.security.license import save_license_code
                        save_license_code(data_dir, boot_code)
                        code = boot_code
                except Exception:
                    pass  # bootstrap not for this machine -> fall through
        if not code:
            return "尚未激活，请输入授权码。"
        info = verify_license(code, pub_pem, machine_code())
        ok, msg = license_status(info)
        if not ok:
            return msg
        record_run(data_dir)
        return None
    except LicenseError as exc:
        return str(exc)
    except Exception as exc:
        return f"授权校验异常: {exc}"
