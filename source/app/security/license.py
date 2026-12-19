"""Ed25519-signed, machine-bound time licenses.

Design:
- Owner keeps a private key (only in the Generator tool, never shipped).
- The client embeds the matching PUBLIC key and verifies the signature.
- A license payload binds: machine code, expiry date (YYYY-MM-DD), issue date.
- Clock rollback is detected by storing the last-seen date alongside the
  license; if the system date moves backwards, verification fails.

License code format (single line, safe to paste in chat):
    XCAT1.<base64url(payload_json)>.<base64url(signature)>
"""
from __future__ import annotations

import base64
import json
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Optional, Tuple

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey, Ed25519PublicKey,
)

LICENSE_PREFIX = "XCAT1"
STATE_FILENAME = "license_state.json"


class LicenseError(RuntimeError):
    pass


@dataclass
class LicenseInfo:
    machine: str
    expire: str
    issued: str
    expires_on: Optional[date] = None
    days_left: Optional[int] = None


# ---- key handling -------------------------------------------------------

def generate_keypair() -> Tuple[str, str]:
    """Return (private_pem, public_pem) as strings. For the Generator tool."""
    priv = Ed25519PrivateKey.generate()
    priv_pem = priv.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode("ascii")
    pub_pem = priv.public_key().public_bytes(
        serialization.Encoding.PEM,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    ).decode("ascii")
    return priv_pem, pub_pem


def _load_public(pub_pem: str) -> Ed25519PublicKey:
    return serialization.load_pem_public_key(pub_pem.encode("ascii"))


def _load_private(priv_pem: str) -> Ed25519PrivateKey:
    return serialization.load_pem_private_key(
        priv_pem.encode("ascii"), password=None)


# ---- encode helpers -----------------------------------------------------

def _b64e(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _b64d(text: str) -> bytes:
    pad = "=" * (-len(text) % 4)
    return base64.urlsafe_b64decode(text + pad)


# ---- issuing (Generator tool only) -------------------------------------

def issue_license(priv_pem: str, machine: str, expire: str,
                  issued: Optional[str] = None) -> str:
    """Create a signed license code. ``expire``/``issued`` are YYYY-MM-DD."""
    date.fromisoformat(expire)  # validate
    issued = issued or date.today().isoformat()
    date.fromisoformat(issued)
    payload = json.dumps(
        {"m": machine.strip().upper(), "e": expire, "i": issued},
        sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    sig = _load_private(priv_pem).sign(payload)
    return f"{LICENSE_PREFIX}.{_b64e(payload)}.{_b64e(sig)}"


# ---- verification (client) ---------------------------------------------

def decode_license(code: str) -> dict:
    parts = (code or "").strip().split(".")
    if len(parts) != 3 or parts[0] != LICENSE_PREFIX:
        raise LicenseError("授权码格式不正确")
    try:
        payload = _b64d(parts[1])
        sig = _b64d(parts[2])
    except Exception as exc:
        raise LicenseError(f"授权码解码失败: {exc}") from exc
    return {"payload": payload, "sig": sig}


def verify_license(code: str, pub_pem: str, machine: str) -> LicenseInfo:
    """Verify signature, machine binding and parse dates. Does NOT check expiry."""
    data = decode_license(code)
    try:
        _load_public(pub_pem).verify(data["sig"], data["payload"])
    except InvalidSignature as exc:
        raise LicenseError("授权码签名无效（不是本软件签发的）") from exc
    except Exception as exc:
        raise LicenseError(f"授权码校验失败: {exc}") from exc
    try:
        obj = json.loads(data["payload"].decode("utf-8"))
    except Exception as exc:
        raise LicenseError(f"授权码内容损坏: {exc}") from exc
    lic_machine = str(obj.get("m", "")).strip().upper()
    if lic_machine != machine.strip().upper():
        raise LicenseError(f"授权码与本机不匹配（本机机器码 {machine}）")
    expire = str(obj.get("e", ""))
    issued = str(obj.get("i", ""))
    try:
        expires_on = date.fromisoformat(expire)
        date.fromisoformat(issued)
    except ValueError as exc:
        raise LicenseError(f"授权码日期无效: {exc}") from exc
    return LicenseInfo(machine=lic_machine, expire=expire, issued=issued,
                       expires_on=expires_on)


def license_status(lic: LicenseInfo, today: Optional[date] = None) -> Tuple[bool, str]:
    """Return (ok, message). Flags expired licenses."""
    today = today or date.today()
    days = (lic.expires_on - today).days
    if days < 0:
        return False, f"授权已过期（到期日 {lic.expire}）"
    if days == 0:
        return True, "授权今天到期，请尽快续期"
    return True, f"授权有效，剩余 {days} 天"


def _state_path(data_dir: str) -> Path:
    return Path(data_dir) / STATE_FILENAME


def record_run(data_dir: str) -> None:
    """Persist today as the last-seen date for clock-rollback detection."""
    p = _state_path(data_dir)
    today = date.today().isoformat()
    last = ""
    if p.exists():
        try:
            last = json.loads(p.read_text(encoding="utf-8")).get("last", "")
        except Exception:
            last = ""
    if last > today:  # never move the high-water mark backwards
        return
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps({"last": today}), encoding="utf-8")


def check_clock(data_dir: str) -> None:
    """Raise LicenseError if the system clock moved backwards."""
    p = _state_path(data_dir)
    if not p.exists():
        return
    try:
        last = json.loads(p.read_text(encoding="utf-8")).get("last", "")
    except Exception:
        return
    if not last:
        return
    try:
        last_date = date.fromisoformat(last)
    except ValueError:
        return
    if date.today() < last_date:
        raise LicenseError(
            f"检测到系统日期被调回（上次 {last}，今天 {date.today().isoformat()}），"
            f"授权校验不通过")


# ---- storage helpers ----------------------------------------------------

def save_license_code(data_dir: str, code: str) -> None:
    p = _state_path(data_dir)
    p.parent.mkdir(parents=True, exist_ok=True)
    obj = {}
    if p.exists():
        try:
            obj = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            obj = {}
    obj["code"] = code.strip()
    p.write_text(json.dumps(obj, ensure_ascii=False), encoding="utf-8")


def load_license_code(data_dir: str) -> str:
    p = _state_path(data_dir)
    if not p.exists():
        return ""
    try:
        return json.loads(p.read_text(encoding="utf-8")).get("code", "")
    except Exception:
        return ""
