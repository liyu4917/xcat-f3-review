"""Stable machine fingerprint for license binding.

The code is derived from CPU ID + system volume serial + MAC address, hashed
with SHA-256. It stays the same across OS reinstalls (same hardware) and
changes when the hardware changes, which is exactly the binding semantics we
want for a per-user license.

Returns a 16-hex-digit code formatted as XXXX-XXXX-XXXX-XXXX.
"""
from __future__ import annotations

import hashlib
import platform
import uuid


def _cpu_id() -> str:
    if platform.system() != "Windows":
        return platform.machine()
    try:
        import winreg
        key = winreg.OpenKey(
            winreg.HKEY_LOCAL_MACHINE,
            r"HARDWARE\DESCRIPTION\System\CentralProcessor\0",
        )
        try:
            value, _ = winreg.QueryValueEx(key, "ProcessorIdString")
            return str(value or "")
        finally:
            winreg.CloseKey(key)
    except Exception:
        return ""


def _volume_serial() -> str:
    if platform.system() != "Windows":
        return ""
    try:
        import ctypes
        from ctypes import wintypes
        kernel32 = ctypes.windll.kernel32
        kernel32.GetVolumeInformationW.argtypes = [
            wintypes.LPCWSTR, wintypes.LPWSTR, wintypes.DWORD,
            wintypes.LPDWORD, wintypes.LPDWORD, wintypes.LPDWORD,
            wintypes.LPWSTR, wintypes.DWORD,
        ]
        kernel32.GetVolumeInformationW.restype = wintypes.BOOL
        serial = wintypes.DWORD()
        root = platform.system() + ":\\" if platform.system() != "Windows" else "C:\\"
        ok = kernel32.GetVolumeInformationW(
            root, None, 0, ctypes.byref(serial), None, None, None, 0)
        return str(serial.value) if ok else ""
    except Exception:
        return ""


def _mac() -> str:
    try:
        node = uuid.getnode()
        return format(node, "012x") if node else ""
    except Exception:
        return ""


def machine_code() -> str:
    """Return the stable 16-hex machine code (XXXX-XXXX-XXXX-XXXX)."""
    raw = "|".join([_cpu_id(), _volume_serial(), _mac()])
    digest = hashlib.sha256(raw.encode("utf-8", "ignore")).hexdigest()[:16].upper()
    return "-".join(digest[i:i + 4] for i in range(0, 16, 4))


def machine_key() -> bytes:
    """Raw 32-byte key derived from the machine fingerprint (AES-256)."""
    raw = "|".join([_cpu_id(), _volume_serial(), _mac()])
    return hashlib.sha256(raw.encode("utf-8", "ignore")).digest()
