"""Windows DPAPI encryption for sensitive values (broker passwords).

Uses CryptProtectData / CryptUnprotectData from crypt32.dll via ctypes.
No plaintext secrets are ever written to disk; blobs are stored base64 in
the local SQLite database and can only be decrypted by the same Windows
user on the same machine.

On non-Windows systems the functions raise RuntimeError (dev environments).
"""
from __future__ import annotations

import base64
import ctypes
import sys
from ctypes import wintypes


class DpapiError(RuntimeError):
    pass


def _require_windows() -> None:
    if sys.platform != "win32":
        raise DpapiError("DPAPI is only available on Windows")


class _DATA_BLOB(ctypes.Structure):
    _fields_ = [("cbData", wintypes.DWORD), ("pbData", ctypes.POINTER(ctypes.c_byte))]


def _configure_crypt32(crypt32) -> None:
    """Set correct 64-bit-safe signatures.

    Without argtypes, ctypes passes pointers as 32-bit ints, which truncates
    byref() pointers on x64 and corrupts the stack (0xC0000409). Must be set
    once before any CryptProtectData / CryptUnprotectData call.
    """
    blob_p = ctypes.POINTER(_DATA_BLOB)
    crypt32.CryptProtectData.argtypes = [
        blob_p, wintypes.LPCWSTR, blob_p, wintypes.HWND, wintypes.LPVOID,
        wintypes.DWORD, blob_p,
    ]
    crypt32.CryptProtectData.restype = wintypes.BOOL
    crypt32.CryptUnprotectData.argtypes = [
        blob_p, wintypes.LPWSTR, blob_p, wintypes.HWND, wintypes.LPVOID,
        wintypes.DWORD, blob_p,
    ]
    crypt32.CryptUnprotectData.restype = wintypes.BOOL


def _make_blob(data: bytes) -> _DATA_BLOB:
    buf = ctypes.create_string_buffer(data, len(data))
    return _DATA_BLOB(len(data), ctypes.cast(buf, ctypes.POINTER(ctypes.c_byte)))


def _free_blob(kernel32, blob: _DATA_BLOB) -> None:
    kernel32.LocalFree.argtypes = [wintypes.HLOCAL]
    kernel32.LocalFree.restype = wintypes.HLOCAL
    kernel32.LocalFree(blob.pbData)


def protect_bytes(data: bytes) -> bytes:
    """Encrypt bytes with the current Windows user scope."""
    _require_windows()
    crypt32 = ctypes.windll.crypt32
    kernel32 = ctypes.windll.kernel32
    _configure_crypt32(crypt32)

    blob_in = _make_blob(data)
    blob_out = _DATA_BLOB()

    ok = crypt32.CryptProtectData(
        ctypes.byref(blob_in),        # pDataIn
        "TradingCopier",              # szDataDescr
        None, None, None,             # optional entropy / prompt
        0,                            # flags: user scope (no CRYPTPROTECT_LOCAL_MACHINE)
        ctypes.byref(blob_out),       # pDataOut
    )
    if not ok:
        raise DpapiError(f"CryptProtectData failed: {kernel32.GetLastError()}")
    try:
        return ctypes.string_at(blob_out.pbData, blob_out.cbData)
    finally:
        _free_blob(kernel32, blob_out)


def unprotect_bytes(blob: bytes) -> bytes:
    _require_windows()
    crypt32 = ctypes.windll.crypt32
    kernel32 = ctypes.windll.kernel32
    _configure_crypt32(crypt32)

    blob_in = _make_blob(blob)
    blob_out = _DATA_BLOB()

    ok = crypt32.CryptUnprotectData(
        ctypes.byref(blob_in),   # pDataIn
        None,                    # szDataDescr (out)
        None,                    # pOptionalEntropy
        None,                    # pvReserved
        None,                    # pPromptStruct
        0,                       # dwFlags
        ctypes.byref(blob_out),  # pDataOut
    )
    if not ok:
        raise DpapiError(f"CryptUnprotectData failed: {kernel32.GetLastError()}")
    try:
        return ctypes.string_at(blob_out.pbData, blob_out.cbData)
    finally:
        _free_blob(kernel32, blob_out)


def protect_to_str(data: bytes) -> str:
    return base64.b64encode(protect_bytes(data)).decode("ascii")


def unprotect_from_str(value: str) -> bytes:
    return unprotect_bytes(base64.b64decode(value.encode("ascii")))
