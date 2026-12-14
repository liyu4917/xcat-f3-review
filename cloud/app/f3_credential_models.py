# -*- coding: utf-8 -*-
"""F3 故障解除专用凭证 · 签发审计表（独立文件，不改现有 models.py）。

设计（GPT P1-3 裁决 + 会员服务器真实签发授权 A + 二/三轮整改）：
- append-only：签发与拒绝都留痕，记录身份/角色/jti/kid/目标，不保存 token 原文。
- **数据库层防普通 DML 篡改**：0005 迁移安装 BEFORE UPDATE/DELETE/TRUNCATE 触发器
  （DDL 见 f3_credential_guard.py），PG 侧 ENABLE ALWAYS；应用账号另由
  scripts/pg_f3_audit_privileges.sql 撤销 UPDATE/DELETE/TRUNCATE、仅留 SELECT/INSERT。
  **边界**：表 owner/超级用户可禁用触发器，本机制不防 DBA 篡改；如需防 DBA，
  必须另配外部/WORM 审计留存。本模型只声明表结构，触发器在迁移层安装。
- 独立表，不与 admin_actions 混用，便于 F3 侧独立审计与留存策略。
- 通用 SQLAlchemy 类型，PostgreSQL / SQLite 均可建表（便于本地验证）。
"""
from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import BigInteger, DateTime, Index, String, Uuid, func
from sqlalchemy.orm import Mapped, mapped_column

from .db_base import Base


def utcnow() -> datetime:
    from datetime import timezone
    return datetime.now(timezone.utc)


class F3CredentialIssue(Base):
    """每次 F3 专用凭证签发/拒绝的审计事件（append-only）。"""

    __tablename__ = "f3_credential_issues"
    __table_args__ = (
        Index("idx_f3_cred_issues_admin", "admin_id", "created_at"),
        Index("idx_f3_cred_issues_jti", "jti", unique=True),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    # 结果：issued / denied；denied 时 jti 可为空
    outcome: Mapped[str] = mapped_column(String(16), nullable=False)
    admin_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    role: Mapped[str] = mapped_column(String(16), nullable=False)
    # 目标绑定（签发的凭证指向的 worker 与故障事件）
    worker_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    fault_event_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    # 凭证元数据（不含 token 原文）
    jti: Mapped[str | None] = mapped_column(String(64), nullable=True)
    kid: Mapped[str | None] = mapped_column(String(64), nullable=True)
    issued_at_ms: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    expires_at_ms: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    # 拒绝原因（仅 denied 时写，禁止写 token）
    deny_reason: Mapped[str | None] = mapped_column(String(200), nullable=True)
    ip_address: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
