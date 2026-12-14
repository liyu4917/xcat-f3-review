# -*- coding: utf-8 -*-
"""F3 专用凭证 · 会员服务器签发端测试（A 授权范围）。

覆盖：
1. 签发契约：claims 字段、kid、RS256、exp≤300s、jti=uuid4 唯一、目标绑定。
2. fail-closed：非法角色/非 RSA 私钥/空目标/超长 TTL/空 kid 拒绝。
3. 端到端互认：会员服务器签发的凭证用 Worker 侧 f3_trusted_clear.py 验签通过；
   跨 worker / 跨 fault_event / 过期 / 无绑定 一律被 Worker 侧拒绝。
4. 审计模型可建表（SQLite）+ 字段完整、不含 token 原文。

不依赖线上、不写生产库、不部署。运行：
    .venv_test/Scripts/python.exe test_f3_signing.py
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.db_base import Base
from app.f3_credential_models import F3CredentialIssue
from app.services.f3_credential import (
    ALLOWED_ROLES,
    MAX_LIFETIME_SEC,
    CredentialError,
    issue_clear_fault_credential,
    load_private_key,
)

# GPT 二轮整改第 6 项：测试脱离开发机绝对路径，可在干净环境重现。
# 默认用包内固定依赖 tests/fixtures/f3_trusted_clear.py（Worker 侧 b85737d 冻结源码副本）；
# 可用 XCAT_F3_WORKER_SRC 覆盖为外部目录（便于与 Worker 仓库同期联调）。
# 无论来源，启动时都校验 SHA256 == b85737d 冻结版本，防止验签契约被悄悄替换。
WORKER_CONTRACT_SHA256 = "ae4c8fb83fbe5b2ad79649b404c19ca781e743b7990cabb10c1ae832609c87e6"
_external = os.environ.get("XCAT_F3_WORKER_SRC", "").strip()
if _external:
    WORKER_SRC = Path(_external)
else:
    WORKER_SRC = ROOT / "tests" / "fixtures"
_worker_file = WORKER_SRC / "f3_trusted_clear.py"
if not _worker_file.is_file():
    raise SystemExit(
        f"Worker 契约文件缺失：{_worker_file}（应随交付包提供 tests/fixtures/f3_trusted_clear.py）"
    )
_actual_sha = hashlib.sha256(_worker_file.read_bytes()).hexdigest()
if _actual_sha != WORKER_CONTRACT_SHA256:
    raise SystemExit(
        f"Worker 契约 SHA256 不符：期望 {WORKER_CONTRACT_SHA256}，实际 {_actual_sha}；拒绝测试"
    )
sys.path.insert(0, str(WORKER_SRC))
import f3_trusted_clear as W  # noqa: E402

PASS = 0
FAIL = 0


def ok(name: str, cond: bool) -> None:
    global PASS, FAIL
    assert cond, "FAIL: " + name
    PASS += 1
    print("  PASS", name)


def raises(name: str, fn, exc=Exception) -> None:
    global PASS, FAIL
    try:
        fn()
    except exc:
        PASS += 1
        print("  PASS", name)
        return
    except Exception as e:
        raise AssertionError(f"FAIL: {name} (wrong exception {type(e).__name__}: {e})")
    raise AssertionError(f"FAIL: {name} (no exception)")


def gen_key() -> tuple[rsa.RSAPrivateKey, bytes, bytes]:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    priv = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    pub = key.public_key().public_bytes(
        serialization.Encoding.PEM,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    )
    return key, priv, pub


def decode(token: str) -> tuple[dict, dict, bytes]:
    h, p, s = token.split(".")
    pad = "=" * (-len(h) % 4)
    header = json.loads(base64.urlsafe_b64decode(h + pad))
    pad = "=" * (-len(p) % 4)
    payload = json.loads(base64.urlsafe_b64decode(p + pad))
    pad = "=" * (-len(s) % 4)
    return header, payload, base64.urlsafe_b64decode(s + pad)


def main() -> None:
    global PASS, FAIL
    key, priv, pub = gen_key()
    kid = "f3-kid-001"
    now = int(time.time())

    print("=== 1. 签发契约 ===")
    token, meta = issue_clear_fault_credential(
        load_private_key(priv), kid, "admin-uuid-1", "super_admin",
        worker_id="prod-worker-01", fault_event_id="evt-123",
        issued_at=now,
    )
    header, payload, sig = decode(token)
    ok("header alg=RS256", header.get("alg") == "RS256")
    ok("header kid 正确", header.get("kid") == kid)
    ok("iss 对齐", payload.get("iss") == "xcat-member-server")
    ok("aud 对齐", payload.get("aud") == "xcat-f3-clear-fault")
    ok("purpose 对齐", payload.get("purpose") == "clear_worker_fault")
    ok("sub=admin", payload.get("sub") == "admin-uuid-1")
    ok("role 来自库参数", payload.get("role") == "super_admin")
    ok("iat 正确", payload.get("iat") == now)
    ok("exp=iat+300", payload.get("exp") == now + 300)
    ok("exp 不超上限", payload.get("exp") - payload.get("iat") <= MAX_LIFETIME_SEC)
    ok("jti 是 uuid4", uuid.UUID(meta["jti"]).version == 4)
    ok("worker_id 绑定", payload.get("worker_id") == "prod-worker-01")
    ok("fault_event_id 绑定", payload.get("fault_event_id") == "evt-123")
    ok("meta 不含 token 原文", "credential" not in meta and "token" not in meta)

    # jti 唯一：同秒两次签发不同 jti
    _, meta2 = issue_clear_fault_credential(
        load_private_key(priv), kid, "admin-uuid-1", "super_admin",
        worker_id="prod-worker-01", fault_event_id="evt-123", issued_at=now,
    )
    ok("同秒签发 jti 唯一", meta["jti"] != meta2["jti"])

    print("=== 2. fail-closed ===")
    raises("非法角色拒绝", lambda: issue_clear_fault_credential(
        load_private_key(priv), kid, "a", "finance",
        worker_id="w", fault_event_id="e"))
    raises("空 worker_id 拒绝", lambda: issue_clear_fault_credential(
        load_private_key(priv), kid, "a", "operator",
        worker_id="", fault_event_id="e"))
    raises("空 fault_event_id 拒绝", lambda: issue_clear_fault_credential(
        load_private_key(priv), kid, "a", "operator",
        worker_id="w", fault_event_id=""))
    # GPT 终审 P2：首尾带空白的目标值拒绝（不自动 strip）
    raises("首尾空白 worker_id 拒绝", lambda: issue_clear_fault_credential(
        load_private_key(priv), kid, "a", "operator",
        worker_id=" w ", fault_event_id="e"))
    raises("首尾空白 fault_event_id 拒绝", lambda: issue_clear_fault_credential(
        load_private_key(priv), kid, "a", "operator",
        worker_id="w", fault_event_id=" e"))
    raises("TTL 超 300 拒绝", lambda: issue_clear_fault_credential(
        load_private_key(priv), kid, "a", "operator",
        worker_id="w", fault_event_id="e", lifetime_sec=301))
    raises("空 kid 拒绝", lambda: issue_clear_fault_credential(
        load_private_key(priv), "", "a", "operator",
        worker_id="w", fault_event_id="e"))
    # 非 RSA 私钥（生成 EC 密钥）
    from cryptography.hazmat.primitives.asymmetric import ec
    ec_key = ec.generate_private_key(ec.SECP256R1())
    ec_pem = ec_key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption())
    raises("非 RSA 私钥拒绝", lambda: load_private_key(ec_pem), CredentialError)

    print("=== 3. 端到端互认（Worker 侧验签器）===")
    ring = {kid: pub}  # Worker 侧 load_pem_public_key 需要 bytes
    verified = W.verify_clear_fault_credential(
        token, ring, now=now,
        expected_worker_id="prod-worker-01",
        expected_fault_event_id="evt-123",
    )
    ok("Worker 侧验签通过", verified.admin_id == "admin-uuid-1")
    ok("验签身份含目标绑定", verified.worker_id == "prod-worker-01")

    raises("跨 worker 复用被拒", lambda: W.verify_clear_fault_credential(
        token, ring, now=now,
        expected_worker_id="other-worker",
        expected_fault_event_id="evt-123"), W.CredentialError)
    raises("跨故障事件复用被拒", lambda: W.verify_clear_fault_credential(
        token, ring, now=now,
        expected_worker_id="prod-worker-01",
        expected_fault_event_id="evt-999"), W.CredentialError)
    raises("过期凭证被拒", lambda: W.verify_clear_fault_credential(
        token, ring, now=now + 301,
        expected_worker_id="prod-worker-01",
        expected_fault_event_id="evt-123"), W.CredentialError)
    # 篡改签名
    h0, p0, s0 = token.split(".")
    bad_sig = s0[:-2] + ("AA" if s0[-2:] != "AA" else "BB")
    raises("篡改签名被拒", lambda: W.verify_clear_fault_credential(
        f"{h0}.{p0}.{bad_sig}", ring, now=now,
        expected_worker_id="prod-worker-01",
        expected_fault_event_id="evt-123"), W.CredentialError)

    # 双人 pair 验签：两个不同 sub，审批人 super_admin
    op_token, op_meta = issue_clear_fault_credential(
        load_private_key(priv), kid, "admin-op-uuid", "operator",
        worker_id="prod-worker-01", fault_event_id="evt-123", issued_at=now)
    ap_token, ap_meta = issue_clear_fault_credential(
        load_private_key(priv), kid, "admin-sa-uuid", "super_admin",
        worker_id="prod-worker-01", fault_event_id="evt-123", issued_at=now)
    op, ap = W.verify_clear_fault_pair(
        op_token, ap_token, ring, now=now,
        expected_worker_id="prod-worker-01",
        expected_fault_event_id="evt-123")
    ok("双人 pair 验签通过", op.admin_id == "admin-op-uuid" and ap.admin_id == "admin-sa-uuid")
    ok("双人 sub 不同", op.admin_id != ap.admin_id)
    raises("同一 sub 双凭证被拒", lambda: W.verify_clear_fault_pair(
        op_token, op_token, ring, now=now,
        expected_worker_id="prod-worker-01",
        expected_fault_event_id="evt-123"), W.CredentialError)
    # 审批人角色不足（operator 当审批人）
    ap_bad, _ = issue_clear_fault_credential(
        load_private_key(priv), kid, "admin-op2-uuid", "operator",
        worker_id="prod-worker-01", fault_event_id="evt-123", issued_at=now)
    raises("审批人非 super_admin 被拒", lambda: W.verify_clear_fault_pair(
        op_token, ap_bad, ring, now=now,
        expected_worker_id="prod-worker-01",
        expected_fault_event_id="evt-123"), W.CredentialError)

    print("=== 4. 审计表可建表（SQLite）===")
    import asyncio

    async def check_audit():
        from sqlalchemy import text
        from app.f3_credential_guard import install_append_only_guards, is_append_only_installed
        engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        async with engine.begin() as conn:
            await conn.run_sync(lambda c: Base.metadata.create_all(c, tables=[F3CredentialIssue.__table__]))
            await conn.run_sync(install_append_only_guards)  # 迁移 0005 同款 append-only 触发器
        Session = async_sessionmaker(engine, expire_on_commit=False)
        async with Session() as s:
            row = F3CredentialIssue(
                id=uuid.uuid4(), outcome="issued", admin_id=uuid.uuid4(),
                role="super_admin", worker_id="w", fault_event_id="e",
                jti=meta["jti"], kid=kid, issued_at_ms=now * 1000,
                expires_at_ms=(now + 300) * 1000, deny_reason=None, ip_address="127.0.0.1")
            s.add(row)
            await s.commit()
            got = (await s.scalars(select(F3CredentialIssue))).all()
            assert len(got) == 1
            # 审计不含 token 原文
            d = got[0]
            cols = [c.name for c in F3CredentialIssue.__table__.columns]
            assert "credential" not in cols and "token" not in cols
            assert d.jti == meta["jti"]

        # GPT 二轮整改第 2 项：数据库层 append-only 必须真正拒绝 UPDATE/DELETE。
        async with engine.begin() as conn:
            installed = await conn.run_sync(is_append_only_installed)
            assert installed is True, "append-only 触发器未安装"
        denied_update = False
        try:
            async with Session() as s:
                d = (await s.scalars(select(F3CredentialIssue))).first()
                d.role = "tampered"
                await s.commit()
        except Exception:
            denied_update = True
        ok("append-only: UPDATE 被数据库拒绝", denied_update)
        denied_delete = False
        try:
            async with Session() as s:
                d = (await s.scalars(select(F3CredentialIssue))).first()
                await s.delete(d)
                await s.commit()
        except Exception:
            denied_delete = True
        ok("append-only: DELETE 被数据库拒绝", denied_delete)
        # 确认历史记录仍在
        async with Session() as s:
            remain = (await s.scalars(select(F3CredentialIssue))).all()
            ok("append-only: 历史记录未被修改/删除", len(remain) == 1 and remain[0].role == "super_admin")

    asyncio.run(check_audit())
    ok("审计表可建表且字段完整/无 token", True)

    print(f"\n=== RESULT: {PASS} passed, {FAIL} failed ===")
    if FAIL:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
