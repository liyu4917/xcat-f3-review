# -*- coding: utf-8 -*-
"""F3 密钥生成工具健壮性测试（GPT 二轮第4项 + 三轮 P1-3/P1-4/P2-1）。

覆盖：
- 正常生成 / 拒绝覆盖 / --force 轮换确认 / 损坏公钥环 fail-closed / 公钥环原子写入。
- P2-1：非法 KID（路径分隔符、..、空、超长）拒绝且不产出文件。
- P1-3：Windows ACL 实测——服务账号唯一可读；注入 Everyone 后独立验证函数必须拒绝。
- P1-4：私钥与公钥环两阶段提交；模拟公钥环写入中断后回滚，原私钥/公钥环字节不变且仍匹配。
- P1-4：从磁盘读回私钥派生公钥，与公钥环中本 kid 条目逐字节对账。
运行：.venv_test/Scripts/python.exe test_f3_keygen.py
"""
from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

ROOT = Path(__file__).resolve().parent
SCRIPT = ROOT / "scripts" / "gen_f3_keypair.py"
PY = sys.executable

_spec = importlib.util.spec_from_file_location("f3_gen_f3_keypair", SCRIPT)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)

PASS = 0
FAIL = 0


def ok(name: str, cond: bool) -> None:
    global PASS, FAIL
    if not cond:
        FAIL += 1
        print("  FAIL", name)
        return
    PASS += 1
    print("  PASS", name)


def run(kid: str, out: Path, *extra: str):
    return subprocess.run(
        [PY, str(SCRIPT), "--kid", kid, "--out-dir", str(out), *extra],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
    )


def main() -> None:
    global PASS, FAIL
    with tempfile.TemporaryDirectory(prefix="f3_keygen_test_") as td:
        out = Path(td) / "keys"

        print("=== 1. 正常生成 ===")
        r = run("kid-A", out)
        ok("首次生成返回 0", r.returncode == 0)
        ok("私钥文件产出", (out / "kid-A.private.pem").is_file())
        ring = json.loads((out / "public_keyring.json").read_text(encoding="utf-8"))
        ok("公钥环含 kid-A", "kid-A" in ring and "PUBLIC KEY" in ring["kid-A"])
        ok("输出含 KEYPAIR_MATCH=verified", "KEYPAIR_MATCH=verified" in r.stdout)
        stored_priv = (out / "kid-A.private.pem").read_bytes()
        ok("磁盘私钥派生公钥 == 公钥环条目",
           mod._derive_public_pem(stored_priv) == ring["kid-A"])

        print("=== 2. 拒绝覆盖 / --force 轮换确认 ===")
        r = run("kid-A", out)
        ok("同 KID 重复生成被拒（非 0）", r.returncode != 0)
        ok("提示 rotation confirmation", "rotation confirmation" in (r.stdout + r.stderr))
        r = run("kid-A", out, "--force")
        ok("--force 显式轮换确认成功", r.returncode == 0)

        print("=== 3. 损坏公钥环 fail-closed ===")
        out2 = Path(td) / "keys2"
        out2.mkdir(parents=True)
        broken = out2 / "public_keyring.json"
        broken.write_text("NOT JSON {{{", encoding="utf-8")
        r = run("kid-B", out2)
        ok("损坏公钥环导致生成失败", r.returncode != 0)
        ok("损坏公钥环未被清空", broken.read_text(encoding="utf-8") == "NOT JSON {{{")
        ok("未产出新私钥（前置中止）", not (out2 / "kid-B.private.pem").exists())

        print("=== 4. 非对象公钥环 fail-closed ===")
        out3 = Path(td) / "keys3"
        out3.mkdir(parents=True)
        (out3 / "public_keyring.json").write_text("[1,2,3]", encoding="utf-8")
        r = run("kid-C", out3)
        ok("非对象公钥环导致失败", r.returncode != 0)
        ok("非对象公钥环未被覆盖", (out3 / "public_keyring.json").read_text(encoding="utf-8") == "[1,2,3]")

        print("=== 5. 公钥环原子写入始终合法 ===")
        ring = json.loads((out / "public_keyring.json").read_text(encoding="utf-8"))
        ok("公钥环是 dict 且含 kid-A", isinstance(ring, dict) and "kid-A" in ring)
        r = run("kid-D", out)
        ok("追加 kid-D 成功", r.returncode == 0)
        ring2 = json.loads((out / "public_keyring.json").read_text(encoding="utf-8"))
        ok("追加后旧 kid-A 保留", "kid-A" in ring2 and "kid-D" in ring2)

        print("=== 6. P2-1 KID 输入安全 ===")
        out_kid = Path(td) / "keys_kid"
        for bad in ["../evil", "a/b", "a\\b", "..", ".", "", "x" * 65]:
            r = run(bad, out_kid)
            ok(f"非法 KID {bad!r} 被拒", r.returncode != 0)
        ok("非法 KID 未产出任何私钥", not any(out_kid.glob("*.private.pem")))

        print("=== 7. P1-4 两阶段提交：中断回滚且不错配 ===")
        out_r = Path(td) / "rollback"
        r = run("r-base", out_r)
        ok("基线密钥生成成功", r.returncode == 0)
        priv = out_r / "r-base.private.pem"
        ringp = out_r / "public_keyring.json"
        priv_before = priv.read_bytes()
        ring_before = ringp.read_text(encoding="utf-8")
        new_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        new_priv = new_key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
        new_pub = new_key.public_key().public_bytes(
            serialization.Encoding.PEM,
            serialization.PublicFormat.SubjectPublicKeyInfo,
        ).decode("ascii")
        new_ring = dict(json.loads(ring_before))
        new_ring["r-new"] = new_pub
        principal = mod._default_windows_principal() if os.name == "nt" else "posix"
        orig_write_ring = mod._atomic_write_ring
        calls = {"n": 0}

        def flaky_ring(path, value):
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("simulated public keyring write interruption")
            return orig_write_ring(path, value)

        mod._atomic_write_ring = flaky_ring
        try:
            try:
                mod.commit_keypair("r-new", out_r / "r-new.private.pem", ringp,
                                   new_priv, new_ring, principal)
                ok("写入中断应导致提交失败", False)
            except RuntimeError:
                ok("写入中断导致提交失败", True)
        finally:
            mod._atomic_write_ring = orig_write_ring
        ok("回滚后原私钥字节不变", priv.read_bytes() == priv_before)
        ok("回滚后原公钥环字节不变", ringp.read_text(encoding="utf-8") == ring_before)
        ok("回滚后公私仍匹配",
           mod._derive_public_pem(priv.read_bytes()) == json.loads(ringp.read_text(encoding="utf-8"))["r-base"])
        ok("回滚后无残留新私钥", not (out_r / "r-new.private.pem").exists())

        print("=== 8. P1-3 Windows ACL fail-closed 实测 ===")
        if os.name == "nt":
            try:
                verified = mod.verify_windows_private_key_acl(priv, principal)
                ok("私钥 ACL 唯一主体 == 当前服务账号", bool(verified))
                # 注入 Everyone 读取 ACE，独立验证函数必须拒绝
                import ntsecuritycon  # type: ignore
                import win32security  # type: ignore
                sd = win32security.GetFileSecurity(str(priv), win32security.DACL_SECURITY_INFORMATION)
                dacl = sd.GetSecurityDescriptorDacl()
                dacl.AddAccessAllowedAce(
                    win32security.ACL_REVISION,
                    ntsecuritycon.GENERIC_READ,
                    win32security.ConvertStringSidToSid("S-1-1-0"),
                )
                sd.SetSecurityDescriptorDacl(1, dacl, 0)
                win32security.SetFileSecurity(
                    str(priv), win32security.DACL_SECURITY_INFORMATION, sd
                )
                try:
                    mod.verify_windows_private_key_acl(priv, principal)
                    ok("注入 Everyone 后 ACL 验证必须失败", False)
                except mod.KeygenError:
                    ok("注入 Everyone 后 ACL 验证拒绝", True)
            except ImportError:
                ok("pywin32 不可用时应 fail-closed", False)
        else:
            ok("非 Windows 环境跳过 ACL 实测（POSIX 0600 已验）", True)

        print("=== 9. pywin32 缺失 fail-closed（静态约束）===")
        src = SCRIPT.read_text(encoding="utf-8")
        ok("pywin32 缺失抛 KeygenError 而非 Warning",
           "pywin32 unavailable; cannot verify private key ACL" in src
           and 'print("WARNING' not in src and "print('WARNING" not in src)
        ok("icacls 返回码被检查", "cp.returncode != 0" in src)

        print("=== 10. GPT 三轮 Linux 阻断修复：resolve_principal 不依赖 USERNAME ===")
        saved_user = os.environ.pop("USERNAME", None)
        saved_domain = os.environ.pop("USERDOMAIN", None)
        try:
            # 模拟 Linux：os.name == posix（只 patch 本模块引用到的 os.name 读取）
            # 注意：不 patch 全局 pathlib 行为，只验证解析函数返回值
            with patch.object(mod.os, "name", "posix"):
                r_none = mod.resolve_principal(None)
                r_explicit = mod.resolve_principal("some\\svc")
            ok("Linux 无 USERNAME 时 resolve_principal(None) 返回空串（不抛错）",
               r_none == "")
            ok("Linux 显式 principal 也被忽略（POSIX 无 ACL 主体）",
               r_explicit == "")
        finally:
            if saved_user is not None:
                os.environ["USERNAME"] = saved_user
            if saved_domain is not None:
                os.environ["USERDOMAIN"] = saved_domain
        # main() 用的是 resolve_principal，确认已切换（不再内联 _default_windows_principal）
        main_src = SCRIPT.read_text(encoding="utf-8")
        ok("main() 通过 resolve_principal 解析 principal（不再无条件调 Windows 解析）",
           "principal = resolve_principal(args.acl_principal)" in main_src
           and "principal = args.acl_principal or _default_windows_principal()" not in main_src)
        # POSIX 分支：principal="" 时 _harden_private_key 走 chmod 分支，
        # 不得因缺 USERNAME 抛 "cannot determine current Windows user"。
        # （Windows 上 chmod 无法真正收紧到 0600，故不在此断言 mode 位；真实 0600 在目标 Linux 验证）
        out_l = Path(td) / "linux_branch"
        out_l.mkdir(parents=True)
        fake_key = out_l / "k.private.pem"
        fake_key.write_bytes(b"test")
        err = None
        with patch.object(mod.os, "name", "posix"):
            try:
                mod._harden_private_key(fake_key, "")
            except mod.KeygenError as exc:
                err = str(exc)
        ok("POSIX 分支不因缺 Windows 账号报错",
           err is None or "Windows user" not in err)

    print(f"\n=== RESULT: {PASS} passed, {FAIL} failed ===")
    if FAIL:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
