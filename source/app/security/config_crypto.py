"""Machine-bound encryption for connection config files.

Only sensitive fields (token, url, directory_token) are encrypted in place;
the rest of the JSON stays human-readable so users can still recognize the
file. Values are stored as ``ENC:<base64>`` and decrypted transparently on
load using the machine-derived AES key.

Copying the config to another computer fails decryption -> the copied config
cannot connect to the VPS. Combined with Ed25519 time licenses this gives
two-factor protection: valid license AND the original machine.

Backward compatible: plaintext configs (no ENC values) load normally, so
upgrading never breaks an existing installation.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Dict

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from app.security.machine import machine_key

ENC_MARK = "ENC:"
SENSITIVE_KEYS = ("token", "directory_token", "url", "directory_url", "credential", "sub_token",
                  "member_jwt")


def _aes() -> AESGCM:
    return AESGCM(machine_key())


def encrypt_value(value: str) -> str:
    if not isinstance(value, str) or not value or value.startswith(ENC_MARK):
        return value
    nonce = os.urandom(12)
    ct = _aes().encrypt(nonce, value.encode("utf-8"), None)
    return ENC_MARK + __import__("base64").b64encode(nonce + ct).decode("ascii")


def decrypt_value(value: str) -> str:
    if not isinstance(value, str) or not value.startswith(ENC_MARK):
        return value
    try:
        import base64
        raw = base64.b64decode(value[len(ENC_MARK):])
        nonce, ct = raw[:12], raw[12:]
        return _aes().decrypt(nonce, ct, None).decode("utf-8")
    except Exception as exc:
        raise ValueError(
            "配置文件已绑定到另一台电脑，无法在本机解密（请在本机重新生成配置）"
        ) from exc


def encrypt_config(data: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(data)
    for key in SENSITIVE_KEYS:
        if key in out:
            out[key] = encrypt_value(str(out[key]))
    out["_xcat_encrypted"] = True
    return out


def decrypt_config(data: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(data)
    for key in SENSITIVE_KEYS:
        if key in out:
            out[key] = decrypt_value(out[key])
    out.pop("_xcat_encrypted", None)
    return out


def load_protected_config(path: str) -> Dict[str, Any]:
    """Load JSON, decrypting ENC values with this machine's key."""
    p = Path(path)
    if not p.exists():
        return {}
    data = json.loads(p.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        return {}
    if data.get("_xcat_encrypted"):
        return decrypt_config(data)
    return data


def save_protected_config(path: str, data: Dict[str, Any]) -> None:
    """Write JSON with sensitive fields encrypted for this machine."""
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    out = encrypt_config(data)
    p.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
