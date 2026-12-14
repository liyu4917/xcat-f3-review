# -*- coding: utf-8 -*-
"""F3 签发审计表 append-only · 数据库层防篡改约束（GPT 二/三轮整改）。

安全边界（措辞必须准确，不得夸大）：
- 触发器阻止**普通 DML 篡改**：UPDATE / DELETE / TRUNCATE，对应用账号与表 owner
  的日常写入一律拒绝；INSERT 不受影响。
- 触发器**不能**阻止表 owner / 超级用户：他们可以 DISABLE/DROP 触发器或改表结构。
  防 DBA 篡改必须依赖「专用 owner + 应用账号权限分离」+ 独立外部/WORM 审计留存。
  权限分离脚本见 scripts/pg_f3_audit_privileges.sql（pg_privilege_sql 生成）。
- PostgreSQL 触发器设为 ENABLE ALWAYS，防止 session_replication_role=replica 绕过。
- SQLite 无 TRUNCATE；DELETE FROM 会逐行触发 BEFORE DELETE。

安装函数幂等，迁移 0005 与测试共用同一套 DDL，避免定义漂移。
未知方言直接抛错（fail-closed，不静默跳过）。
"""
from __future__ import annotations

from sqlalchemy import text

TABLE = "f3_credential_issues"

SQLITE_DDL = (
    """CREATE TRIGGER IF NOT EXISTS trg_f3_cred_no_update
       BEFORE UPDATE ON f3_credential_issues
       BEGIN SELECT RAISE(ABORT, 'f3_credential_issues is append-only: UPDATE forbidden'); END""",
    """CREATE TRIGGER IF NOT EXISTS trg_f3_cred_no_delete
       BEFORE DELETE ON f3_credential_issues
       BEGIN SELECT RAISE(ABORT, 'f3_credential_issues is append-only: DELETE forbidden'); END""",
)

PG_DDL = (
    """CREATE OR REPLACE FUNCTION f3_credential_issues_append_only()
       RETURNS trigger AS $$
       BEGIN
         RAISE EXCEPTION 'f3_credential_issues is append-only: % forbidden', TG_OP;
       END;
       $$ LANGUAGE plpgsql""",
    "DROP TRIGGER IF EXISTS trg_f3_cred_no_update ON f3_credential_issues",
    """CREATE TRIGGER trg_f3_cred_no_update BEFORE UPDATE ON f3_credential_issues
       FOR EACH ROW EXECUTE FUNCTION f3_credential_issues_append_only()""",
    "DROP TRIGGER IF EXISTS trg_f3_cred_no_delete ON f3_credential_issues",
    """CREATE TRIGGER trg_f3_cred_no_delete BEFORE DELETE ON f3_credential_issues
       FOR EACH ROW EXECUTE FUNCTION f3_credential_issues_append_only()""",
    "DROP TRIGGER IF EXISTS trg_f3_cred_no_truncate ON f3_credential_issues",
    """CREATE TRIGGER trg_f3_cred_no_truncate BEFORE TRUNCATE ON f3_credential_issues
       FOR EACH STATEMENT EXECUTE FUNCTION f3_credential_issues_append_only()""",
    # ENABLE ALWAYS：即使会话被设为 replica 模式也触发（防复制模式绕过）
    "ALTER TABLE f3_credential_issues ENABLE ALWAYS TRIGGER trg_f3_cred_no_update",
    "ALTER TABLE f3_credential_issues ENABLE ALWAYS TRIGGER trg_f3_cred_no_delete",
    "ALTER TABLE f3_credential_issues ENABLE ALWAYS TRIGGER trg_f3_cred_no_truncate",
)

PG_TRIGGERS = (
    "trg_f3_cred_no_update",
    "trg_f3_cred_no_delete",
    "trg_f3_cred_no_truncate",
)


def pg_privilege_sql(app_user: str) -> str:
    """生成 PostgreSQL 权限分离 SQL（DBA 执行，非迁移自动执行）。

    生产权限模型：
    - 专用 NOLOGIN owner 持有表与函数；应用账号不是 owner。
    - 应用账号仅 SELECT / INSERT；撤销 UPDATE / DELETE / TRUNCATE。
    - 触发器 ENABLE ALWAYS（已在 PG_DDL 中）。
    - GPT 四轮：owner 已存在但 LOGIN → fail-closed；任何角色继承 owner → fail-closed。
    注意：这仍不能防 DBA；防 DBA 需外部/WORM 留存。
    本生成器须与 scripts/pg_f3_audit_privileges.sql 保持一致（测试逐 marker 对比防漂移）。
    """
    if not app_user or not all(c.isalnum() or c in "_" for c in app_user):
        raise ValueError("app_user must be a plain PostgreSQL role identifier")
    return f"""-- F3 审计表权限分离（GPT 四轮 P1 修订）；由 DBA 在 PostgreSQL 执行
DO $$
DECLARE
  v_canlogin boolean;
  v_inheritor text;
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'f3_audit_owner') THEN
    CREATE ROLE f3_audit_owner NOLOGIN;
  ELSE
    SELECT rolcanlogin INTO v_canlogin FROM pg_roles WHERE rolname = 'f3_audit_owner';
    IF v_canlogin IS DISTINCT FROM false THEN
      RAISE EXCEPTION 'FAIL-CLOSED: f3_audit_owner already exists with LOGIN; it must be NOLOGIN';
    END IF;
  END IF;

  SELECT r.rolname INTO v_inheritor
  FROM pg_roles r
  WHERE r.oid <> (SELECT oid FROM pg_roles WHERE rolname = 'f3_audit_owner')
    AND r.oid IN (
      WITH RECURSIVE inh AS (
        SELECT m.member AS rid FROM pg_auth_members m
        JOIN pg_roles rr ON rr.oid = m.roleid WHERE rr.rolname = 'f3_audit_owner'
        UNION
        SELECT m.member FROM pg_auth_members m JOIN inh i ON m.roleid = i.rid
      )
      SELECT rid FROM inh
    )
  LIMIT 1;
  IF v_inheritor IS NOT NULL THEN
    RAISE EXCEPTION 'FAIL-CLOSED: role % inherits f3_audit_owner', v_inheritor;
  END IF;
END$$;

ALTER TABLE {TABLE} OWNER TO f3_audit_owner;
ALTER FUNCTION f3_credential_issues_append_only() OWNER TO f3_audit_owner;

REVOKE ALL ON {TABLE} FROM PUBLIC;
REVOKE UPDATE, DELETE, TRUNCATE ON {TABLE} FROM {app_user};
GRANT SELECT, INSERT ON {TABLE} TO {app_user};

ALTER TABLE {TABLE} ENABLE ALWAYS TRIGGER trg_f3_cred_no_update;
ALTER TABLE {TABLE} ENABLE ALWAYS TRIGGER trg_f3_cred_no_delete;
ALTER TABLE {TABLE} ENABLE ALWAYS TRIGGER trg_f3_cred_no_truncate;
"""


def install_append_only_guards(bind) -> None:
    """在给定 SQLAlchemy sync bind（Connection/Engine）上安装防篡改触发器。

    方言由 bind.dialect.name 判定；未知方言直接抛错（fail-closed，不静默跳过）。
    """
    dialect = bind.dialect.name
    if dialect == "sqlite":
        ddl = SQLITE_DDL
    elif dialect == "postgresql":
        ddl = PG_DDL
    else:
        raise RuntimeError(f"unsupported dialect for append-only guards: {dialect}")
    for stmt in ddl:
        bind.execute(text(stmt))


def is_append_only_installed(bind) -> bool:
    """自检：触发器是否均就位（PG 还要求 ENABLE ALWAYS）。

    SQLAlchemy Inspector 无 get_triggers，改用方言系统表直接查询。
    """
    if bind.dialect.name == "sqlite":
        need = {"trg_f3_cred_no_update", "trg_f3_cred_no_delete"}
        rows = bind.execute(text(
            "SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name=:t"
        ), {"t": TABLE}).fetchall()
        return need.issubset({r[0] for r in rows})
    if bind.dialect.name == "postgresql":
        rows = bind.execute(text(
            "SELECT tgname, tgenabled FROM pg_trigger "
            "WHERE tgrelid = CAST(:t AS regclass) AND NOT tgisinternal"
        ), {"t": TABLE}).fetchall()
        by_name = {r[0]: r[1] for r in rows}
        # 'A' = ENABLE ALWAYS；不满足即视为防护未就位
        return all(by_name.get(n) == "A" for n in PG_TRIGGERS)
    raise RuntimeError(f"unsupported dialect for guard self-check: {bind.dialect.name}")
