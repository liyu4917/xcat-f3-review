# -*- coding: utf-8 -*-
"""生成 F3 故障解除专用 RSA 密钥对 + Worker 公钥环（运维工具）。

只在服务端安全环境运行一次；私钥绝不进 Git / 交付包 / Worker / EXE。
用法：
    python scripts/gen_f3_keypair.py --kid f3-kid-2026q4 \
        --out-dir /secure/path/f3keys \
        [--acl-principal DOMAIN\\svc_account] [--force]

产出：
    <out-dir>/<kid>.private.pem   服务端私钥（POSIX 0600 / Windows 精确 ACL，绝不外传）
    <out-dir>/public_keyring.json 公钥环 {kid: PEM字符串}，交给 Worker --keyring-file

GPT 三轮整改：
- P1-3 Windows ACL fail-closed：icacls 返回码必查；pywin32 不可用/ACL 验证失败一律非零退出，
  不再"WARNING 后仍报成功"；DACL 只允许明确指定的服务账号。
- P1-4 私钥原子写入：临时文件 + fsync + 权限 + 校验 + 原子替换；两阶段提交失败自动回滚，
  写入后从磁盘读回私钥派生公钥与公钥环逐字段比对，杜绝错配。
- P2-1 KID 白名单：^[A-Za-z0-9._-]{1,64}$，拒绝路径分隔符与 . / .. 穿越。
- 默认拒绝覆盖已存在 KID；--force 视为"轮换确认"的显式动作。
"""
from __future__ import annotations

import argparse
import json
import os
import re
import stat
import subprocess
import sys
import tempfile
from pathlib import Path

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

KID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")


class KeygenError(RuntimeError):
    """密钥生成前置/后置条件不满足（fail-closed）。"""


def validate_kid(kid: str) -> str:
    """P2-1：KID 必须是安全文件名片段，不能改变输出目录。"""
    kid = (kid or "").strip()
    if (not KID_RE.fullmatch(kid)) or kid in {".", ".."}:
        raise KeygenError(
            "unsafe kid: must match [A-Za-z0-9._-]{1,64}, no path separators or '.'/'..'"
        )
    return kid


def _default_windows_principal() -> str:
    domain = os.environ.get("USERDOMAIN", "")
    user = os.environ.get("USERNAME", "")
    if not user:
        raise KeygenError("cannot determine current Windows user for ACL principal")
    return f"{domain}\\{user}" if domain else user


def resolve_principal(explicit: str | None) -> str:
    """按平台解析 ACL 主体（GPT 三轮 Linux 阻断修复）。

    - Windows：用显式 --acl-principal，否则取当前用户（必须能解析 SID）。
    - Linux/POSIX：返回空串，不依赖 USERNAME；私钥由 0600 + 服务账号运行保护。
    """
    if os.name == "nt":
        return explicit or _default_windows_principal()
    return ""


def _harden_private_key_windows(path: Path, principal: str) -> None:
    """P1-3：Windows 上收紧并验证 DACL；任何验证失败都抛 KeygenError。"""
    # pywin32 缺失 → 无法可靠验证 → fail-closed
    try:
        import ntsecuritycon  # type: ignore
        import win32security  # type: ignore
    except ImportError as exc:
        raise KeygenError(
            "pywin32 unavailable; cannot verify private key ACL; "
            "install pywin32 or run on a platform with verifiable POSIX permissions"
        ) from exc

    try:
        sid, _, _ = win32security.LookupAccountName(None, principal)
        expected_sid = win32security.ConvertSidToStringSid(sid)
    except Exception as exc:  # noqa: BLE001
        raise KeygenError(f"cannot resolve ACL principal {principal!r}: {exc}") from exc

    # 1) 移除继承权限；icacls 必须执行成功（不再 check=False）
    try:
        cp = subprocess.run(["icacls", str(path), "/inheritance:r"], capture_output=True)
    except OSError as exc:
        raise KeygenError(f"icacls not available: {exc}") from exc
    if cp.returncode != 0:
        out = (cp.stdout + cp.stderr).decode("utf-8", "replace")
        raise KeygenError(f"icacls /inheritance:r failed (rc={cp.returncode}): {out}")

    # 2) 精确设置 DACL：仅期望服务账号一条 ALLOW FULL，PROTECTED 禁止继承
    try:
        sd = win32security.GetFileSecurity(str(path), win32security.DACL_SECURITY_INFORMATION)
        dacl = win32security.ACL()
        dacl.AddAccessAllowedAce(
            win32security.ACL_REVISION, ntsecuritycon.FILE_ALL_ACCESS, sid
        )
        sd.SetSecurityDescriptorDacl(1, dacl, 0)
        win32security.SetFileSecurity(
            str(path),
            win32security.DACL_SECURITY_INFORMATION
            | win32security.PROTECTED_DACL_SECURITY_INFORMATION,
            sd,
        )
    except Exception as exc:  # noqa: BLE001
        raise KeygenError(f"failed to set private key DACL: {exc}") from exc

    # 3) 读回验证：DACL 存在；所有 ALLOW ACE 的 SID 必须恰好是期望账号；
    #    不允许任何 DENY/其他 ACE（防止宽泛组或第二主体可读）。
    try:
        check = win32security.GetFileSecurity(str(path), win32security.DACL_SECURITY_INFORMATION)
        cdacl = check.GetSecurityDescriptorDacl()
        if cdacl is None:
            raise KeygenError("private key has no DACL")
        allowed_sids: list[str] = []
        for i in range(cdacl.GetAceCount()):
            ace = cdacl.GetAce(i)
            ace_type = ace[0][0]
            if ace_type not in (
                ntsecuritycon.ACCESS_ALLOWED_ACE_TYPE,
                ntsecuritycon.ACCESS_ALLOWED_OBJECT_ACE_TYPE,
            ):
                raise KeygenError(f"unexpected private key ACE type={ace_type}")
            allowed_sids.append(win32security.ConvertSidToStringSid(ace[2]))
    except KeygenError:
        raise
    except Exception as exc:  # noqa: BLE001
        raise KeygenError(f"failed to verify private key DACL: {exc}") from exc

    if not allowed_sids or any(s != expected_sid for s in allowed_sids):
        raise KeygenError(
            f"private key ACL mismatch: allowed={allowed_sids}, expected only [{expected_sid}]"
        )


def verify_windows_private_key_acl(path: Path, principal: str) -> str:
    """供测试/部署验收独立调用：返回已验证的 SID，否则抛 KeygenError。"""
    try:
        import win32security  # type: ignore
    except ImportError as exc:
        raise KeygenError("pywin32 unavailable; cannot verify ACL") from exc
    try:
        sid, _, _ = win32security.LookupAccountName(None, principal)
        expected_sid = win32security.ConvertSidToStringSid(sid)
        sd = win32security.GetFileSecurity(str(path), win32security.DACL_SECURITY_INFORMATION)
    except Exception as exc:  # noqa: BLE001
        raise KeygenError(f"cannot read private key ACL: {exc}") from exc
    dacl = sd.GetSecurityDescriptorDacl()
    if dacl is None:
        raise KeygenError("private key has no DACL")
    import ntsecuritycon  # type: ignore
    sids = []
    for i in range(dacl.GetAceCount()):
        ace = dacl.GetAce(i)
        if ace[0][0] not in (
            ntsecuritycon.ACCESS_ALLOWED_ACE_TYPE,
            ntsecuritycon.ACCESS_ALLOWED_OBJECT_ACE_TYPE,
        ):
            raise KeygenError("unexpected ACE in private key DACL")
        sids.append(win32security.ConvertSidToStringSid(ace[2]))
    if not sids or any(s != expected_sid for s in sids):
        raise KeygenError(f"private key ACL mismatch: {sids} != [{expected_sid}]")
    return expected_sid


def _harden_private_key(path: Path, principal: str) -> None:
    """收紧并校验私钥文件权限；不满足安全要求则抛 KeygenError。"""
    if os.name == "nt":
        _harden_private_key_windows(path, principal)
    else:
        try:
            os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)
        except OSError as exc:
            raise KeygenError(f"chmod private key failed: {exc}") from exc
        mode = stat.S_IMODE(path.stat().st_mode)
        if mode & 0o077:
            raise KeygenError(f"private key permissions too broad: {oct(mode)}")


def _load_existing_ring(ring_path: Path) -> dict[str, str]:
    """读取现有公钥环；解析失败/非对象 → fail-closed 停止，绝不清空。"""
    if not ring_path.exists():
        return {}
    try:
        ring = json.loads(ring_path.read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001
        raise KeygenError(
            f"existing public keyring is not valid JSON: {exc}; abort (do not overwrite)"
        ) from exc
    if not isinstance(ring, dict):
        raise KeygenError("existing public keyring is not a JSON object; abort (do not overwrite)")
    for kid, pem in ring.items():
        if not isinstance(kid, str) or not kid or not isinstance(pem, str) or "PUBLIC KEY" not in pem:
            raise KeygenError(f"existing public keyring has malformed entry for kid={kid!r}; abort")
    return ring


def _atomic_write_ring(ring_path: Path, ring: dict[str, str]) -> None:
    """临时文件写入 + JSON 校验 + 原子替换，避免写坏公钥环。"""
    ring_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".keyring-", suffix=".tmp", dir=str(ring_path.parent))
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(ring, fh, ensure_ascii=False, indent=2)
            fh.flush()
            os.fsync(fh.fileno())
        check = json.loads(tmp.read_text(encoding="utf-8"))
        if not isinstance(check, dict) or check != ring:
            raise KeygenError("public keyring self-check failed; abort")
        os.replace(tmp, ring_path)
    finally:
        if tmp.exists():
            tmp.unlink()


def _atomic_write_private_key(path: Path, pem: bytes, principal: str) -> None:
    """P1-4：私钥临时文件 + 权限 + fsync + 读回校验 + 原子替换。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".priv-", suffix=".tmp", dir=str(path.parent))
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(pem)
            fh.flush()
            os.fsync(fh.fileno())
        _harden_private_key(tmp, principal)
        if tmp.read_bytes() != pem:
            raise KeygenError("private key self-check failed; abort")
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            tmp.unlink()


def _derive_public_pem(private_pem: bytes) -> str:
    """从磁盘私钥派生公钥 PEM，用于与公钥环逐字段对账。"""
    try:
        key = serialization.load_pem_private_key(private_pem, password=None)
    except Exception as exc:  # noqa: BLE001
        raise KeygenError(f"stored private key is not loadable: {exc}") from exc
    if not isinstance(key, rsa.RSAPrivateKey):
        raise KeygenError("stored private key is not RSA")
    return key.public_key().public_bytes(
        serialization.Encoding.PEM,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    ).decode("ascii")


def commit_keypair(kid: str, priv_path: Path, ring_path: Path,
                   priv_pem: bytes, new_ring: dict[str, str], principal: str) -> None:
    """P1-4 两阶段提交：私钥 + 公钥环任一环节失败都回滚，杜绝错配。"""
    old_priv = priv_path.read_bytes() if priv_path.exists() else None
    old_ring = _load_existing_ring(ring_path)
    try:
        _atomic_write_private_key(priv_path, priv_pem, principal)
        _atomic_write_ring(ring_path, new_ring)
        # 从磁盘读回，验证本 kid 的私钥与公钥环条目逐字节匹配
        stored_priv = priv_path.read_bytes()
        stored_ring = _load_existing_ring(ring_path)
        if stored_ring.get(kid) != _derive_public_pem(stored_priv):
            raise KeygenError("private/public key mismatch after commit; abort")
    except Exception:
        if old_priv is None:
            priv_path.unlink(missing_ok=True)
        else:
            _atomic_write_private_key(priv_path, old_priv, principal)
        _atomic_write_ring(ring_path, old_ring)
        raise


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--kid", required=True,
                    help="密钥 ID，唯一；仅 [A-Za-z0-9._-]，长度 1-64")
    ap.add_argument("--out-dir", required=True, help="输出目录（私钥必须放服务端受控路径）")
    ap.add_argument("--acl-principal", default=None,
                    help="Windows 私钥唯一允许读取的服务账号（DOMAIN\\user）；默认当前用户")
    ap.add_argument("--force", action="store_true",
                    help="显式轮换确认：允许覆盖已存在的同 KID 私钥/公钥环条目")
    args = ap.parse_args()

    try:
        kid = validate_kid(args.kid)
        out = Path(args.out_dir)
        out.mkdir(parents=True, exist_ok=True)
        # GPT 三轮部署阻断修复：Linux 目标机没有 USERNAME/USERDOMAIN，
        # 不应调用 Windows 账号解析；POSIX 侧由 0600 + 服务账号运行保证读取权限。
        principal = resolve_principal(args.acl_principal)

        priv_path = out / f"{kid}.private.pem"
        ring_path = out / "public_keyring.json"

        # 前置：默认拒绝覆盖
        if priv_path.exists() and not args.force:
            raise KeygenError(
                f"private key already exists: {priv_path}; refuse overwrite (use --force as rotation confirmation)"
            )
        ring = _load_existing_ring(ring_path)
        if kid in ring and not args.force:
            raise KeygenError(
                f"kid already in public keyring: {kid}; refuse overwrite (use --force as rotation confirmation)"
            )

        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        priv_pem = key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
        pub_pem = key.public_key().public_bytes(
            serialization.Encoding.PEM,
            serialization.PublicFormat.SubjectPublicKeyInfo,
        ).decode("ascii")

        new_ring = dict(ring)
        new_ring[kid] = pub_pem
        commit_keypair(kid, priv_path, ring_path, priv_pem, new_ring, principal)

        print(f"KID={kid}")
        print(f"PRIVATE_KEY={priv_path}  (服务端保管，绝不外传)")
        if os.name == "nt":
            verified_sid = verify_windows_private_key_acl(priv_path, principal)
            print(f"ACL_VERIFIED_SID={verified_sid}  (唯一允许读取主体)")
        else:
            print("ACL_VERIFIED=POSIX 0600")
        print("KEYPAIR_MATCH=verified (private key on disk == public keyring entry)")
        print(f"PUBLIC_KEYRING={ring_path}  (交 Worker --keyring-file，可公开分发)")
        print("NOTE: 轮换时保留旧 kid 在公钥环中，待旧凭证全部过期后再移除。")
    except KeygenError as exc:
        print(f"KEYGEN_FAIL: {exc}", file=sys.stderr)
        raise SystemExit(2) from exc


if __name__ == "__main__":
    main()
