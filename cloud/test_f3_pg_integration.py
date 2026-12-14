# -*- coding: utf-8 -*-
"""F3 审计表 PostgreSQL 真实集成测试（GPT 三轮 P1-2 / P2-2）。

重要：本机无 PostgreSQL 实例时**明确 SKIP，不计为通过**。这是部署前强制闸门，
必须在目标环境用测试库 DSN 实跑并留存原始输出（见部署预案步骤 4）。

用法（仅对专用测试库执行，严禁指向生产库）：
    F3_PG_TEST_DSN="postgresql://user:pass@host:5432/f3_test_db" \
    F3_PG_TEST_CONFIRM_TEST_DB=1 \
    .venv_test/Scripts/python.exe test_f3_pg_integration.py

测试在随机独立 schema 内进行，结束时 DROP SCHEMA CASCADE；应用账号为临时角色，
结束后 DROP ROLE。共享角色 f3_audit_owner 若已存在则复用，不删除。
覆盖：
- UPDATE / DELETE / TRUNCATE 全部被触发器拒绝，INSERT/SELECT 正常。
- 三个触发器 tgenabled='A'（ENABLE ALWAYS）。
- 应用账号非表 owner，仅 SELECT/INSERT，撤销 UPDATE/DELETE/TRUNCATE。
"""
from __future__ import annotations

import os
import sys
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
from app.f3_credential_guard import PG_DDL, PG_TRIGGERS, pg_privilege_sql  # noqa: E402

PASS = 0
FAIL = 0
SKIP = False

# GPT 四轮 P1：测试库白名单。只允许在专用测试库执行，任何 DDL 之前先 fail-closed。
# 可用 F3_PG_TEST_DB_ALLOW 追加自定义测试库名（逗号分隔）；生产库名恒拒。
TEST_DB_ALLOW = {"xcat_f3_test", "f3_test", "f3_pg_test", "xcat_f3_test_db"}
PROD_DB_DENYLIST = {"xcat_new", "xcat", "postgres", "template0", "template1"}


def ok(name: str, cond: bool) -> None:
    global PASS, FAIL
    if not cond:
        FAIL += 1
        print("  FAIL", name)
        return
    PASS += 1
    print("  PASS", name)


def check_db_name_guard() -> None:
    """纯逻辑自检（不依赖 PG）：证明库名白名单/黑名单判断本身正确。

    GPT 四轮要求在 DDL 前用 current_database() 校验；真连库测试受环境限制时，
    这段至少能证明「xcat_new 等生产库必拒、测试库放行」的判断逻辑无误。
    """
    global PASS, FAIL

    def allowed(name: str, extra: set[str] | None = None) -> bool:
        wl = set(TEST_DB_ALLOW) | (extra or set())
        return name not in PROD_DB_DENYLIST and name in wl

    ok("库名守卫：生产库 xcat_new 拒绝", not allowed("xcat_new"))
    ok("库名守卫：生产库 xcat 拒绝", not allowed("xcat"))
    ok("库名守卫：postgres 系统库拒绝", not allowed("postgres"))
    ok("库名守卫：白名单内 xcat_f3_test 放行", allowed("xcat_f3_test"))
    ok("库名守卫：未登记库拒绝（默认最小权限）", not allowed("random_db"))
    ok("库名守卫：即使生产库被误加白名单仍拒绝",
       not allowed("xcat_new", {"xcat_new"}))
    ok("库名守卫：自定义测试库经白名单追加后放行",
       allowed("my_f3_test", {"my_f3_test"}))


DDL_TABLE = """
CREATE TABLE f3_credential_issues (
  id UUID PRIMARY KEY,
  outcome VARCHAR(16) NOT NULL,
  admin_id UUID NOT NULL,
  role VARCHAR(16) NOT NULL,
  worker_id VARCHAR(128),
  fault_event_id VARCHAR(128),
  jti VARCHAR(64),
  kid VARCHAR(64),
  issued_at_ms BIGINT,
  expires_at_ms BIGINT,
  deny_reason VARCHAR(200),
  ip_address VARCHAR(64),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_f3_cred_issues_admin ON f3_credential_issues (admin_id, created_at);
CREATE UNIQUE INDEX idx_f3_cred_issues_jti ON f3_credential_issues (jti);
"""


def main() -> int:
    global PASS, FAIL, SKIP
    print("=== 0. 库名守卫纯逻辑自检（不依赖 PG）===")
    check_db_name_guard()
    dsn = os.environ.get("F3_PG_TEST_DSN", "").strip()
    if not dsn:
        print("SKIP: 未提供 F3_PG_TEST_DSN；本机无 PostgreSQL 实例，未进行实测。")
        print("This is NOT a pass. 部署前必须在目标环境实跑本脚本并留存原始输出。")
        return 0
    if os.environ.get("F3_PG_TEST_CONFIRM_TEST_DB") != "1":
        print("SKIP: 缺少 F3_PG_TEST_CONFIRM_TEST_DB=1；拒绝在未确认的库上运行（防误连生产）。")
        return 0
    # 允许追加自定义测试库名；生产库名恒拒，即使在白名单里也拒绝。
    extra = os.environ.get("F3_PG_TEST_DB_ALLOW", "").strip()
    allowed = set(TEST_DB_ALLOW) | {x.strip() for x in extra.split(",") if x.strip()}

    try:
        import psycopg2
    except ImportError:
        print("FAIL: psycopg2 未安装，无法执行 PostgreSQL 实测")
        return 1

    suffix = uuid.uuid4().hex[:10]
    schema = f"f3_pg_test_{suffix}"
    app_role = f"f3_pg_app_{suffix}"
    conn = None
    app_conn = None
    try:
        conn = psycopg2.connect(dsn)
        conn.autocommit = False
        # GPT 四轮 P1：在做任何建表/建角色/授权之前，用 current_database() 校验库名。
        # F3_PG_TEST_CONFIRM_TEST_DB 只是人工确认，不能替代真正的库名检查。
        with conn.cursor() as cur:
            cur.execute("SELECT current_database()")
            dbname = cur.fetchone()[0]
        ok("current_database() 已读取", bool(dbname))
        print(f"TARGET_DB={dbname}  SCHEMA={schema}")
        if dbname in PROD_DB_DENYLIST or dbname not in allowed:
            print(f"FAIL-CLOSED: 库名 {dbname!r} 不在测试库白名单，或命中生产库黑名单；"
                  f"拒绝执行任何 DDL（防误连生产库）。")
            conn.rollback()
            conn.close()
            conn = None
            return 1
        ok("库名通过测试库白名单（非 xcat_new 等生产库）", True)
        with conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA {schema}")
            cur.execute(f"SET search_path TO {schema}")
        for stmt in DDL_TABLE.split(";"):
            if stmt.strip():
                with conn.cursor() as cur:
                    cur.execute(stmt)
        for stmt in PG_DDL:
            with conn.cursor() as cur:
                cur.execute(stmt)
        conn.commit()
        ok("测试 schema 内建表 + 安装 PG 触发器成功", True)

        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {schema}")
            cur.execute(
                "INSERT INTO f3_credential_issues "
                "(id,outcome,admin_id,role,worker_id,fault_event_id,jti,kid) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                (str(uuid.uuid4()), "issued", str(uuid.uuid4()), "super_admin",
                 "w1", "e1", str(uuid.uuid4()), "kid-pg"),
            )
        conn.commit()
        ok("issued 记录写入成功", True)

        print("=== 1. DML 篡改拒绝 ===")
        for op, sql in [
            ("UPDATE", "UPDATE f3_credential_issues SET role='operator'"),
            ("DELETE", "DELETE FROM f3_credential_issues"),
            ("TRUNCATE", "TRUNCATE TABLE f3_credential_issues"),
        ]:
            try:
                with conn.cursor() as cur:
                    cur.execute(f"SET search_path TO {schema}")
                    cur.execute(sql)
                conn.commit()
                ok(f"{op} 被拒绝", False)
            except psycopg2.Error:
                conn.rollback()
                ok(f"{op} 被拒绝", True)

        print("=== 2. ENABLE ALWAYS ===")
        with conn.cursor() as cur:
            cur.execute(
                "SELECT tgname, tgenabled FROM pg_trigger "
                "WHERE tgrelid = CAST(%s AS regclass) AND NOT tgisinternal",
                (f"{schema}.f3_credential_issues",),
            )
            states = dict(cur.fetchall())
        ok("三个触发器均 ENABLE ALWAYS (tgenabled='A')",
           all(states.get(t) == "A" for t in PG_TRIGGERS))

        print("=== 3. 应用账号权限边界 ===")
        with conn.cursor() as cur:
            cur.execute(f"CREATE ROLE {app_role} LOGIN PASSWORD 'f3_pg_test_pw'")
            cur.execute(f"GRANT USAGE ON SCHEMA {schema} TO {app_role}")
        conn.commit()
        # GPT 三轮补强：直接执行【交付的脚本文件本身】，而非手写近似 SQL。
        # 脚本是 psql 格式：\set 为元命令、:"app_user" 为变量引用。
        # 这里精确模拟 psql 的变量替换（去掉 \set 行、替换 :"app_user"），
        # 其余 SQL（含 DO $$ 块）原样整体提交，确保测的就是 DBA 会执行的脚本。
        script_path = ROOT / "scripts" / "pg_f3_audit_privileges.sql"
        ok("交付的权限脚本存在", script_path.is_file())
        raw = script_path.read_text(encoding="utf-8")
        lines = [ln for ln in raw.splitlines()
                 if not ln.strip().startswith("\\set")]
        rendered = "\n".join(lines).replace(':"app_user"', app_role)
        ok("脚本变量已替换为测试应用账号", app_role in rendered and ':"app_user"' not in rendered)
        # 表/函数在独立 schema 中，脚本用的是裸表名；用 search_path 指向测试 schema（已 SET）。
        # 脚本里 ALTER FUNCTION 为裸函数名，同样落在测试 schema。
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {schema}")
            cur.execute(rendered)
        conn.commit()
        ok("交付权限脚本在独立测试库整体执行成功", True)

        # 静态对比：脚本与生成器输出一致（防止脚本与代码漂移）
        gen_sql = pg_privilege_sql(app_role)
        for marker in ("REVOKE UPDATE, DELETE, TRUNCATE", "GRANT SELECT, INSERT",
                       "ENABLE ALWAYS TRIGGER", "NOLOGIN", "rolcanlogin",
                       "pg_auth_members", "RAISE EXCEPTION"):
            ok(f"脚本含关键授权语句 {marker}", marker in raw and marker in gen_sql)
        ok("脚本未授予 UPDATE/DELETE/TRUNCATE",
           "GRANT UPDATE" not in raw and "GRANT DELETE" not in raw
           and "GRANT TRUNCATE" not in raw)

        print("=== 3b. 专用 owner NOLOGIN / 继承 fail-closed（GPT 四轮 P1）===")
        with conn.cursor() as cur:
            cur.execute(
                "SELECT rolcanlogin FROM pg_roles WHERE rolname='f3_audit_owner'")
            owner_row = cur.fetchone()
        ok("f3_audit_owner 角色存在", owner_row is not None)
        ok("f3_audit_owner 为 NOLOGIN", owner_row is not None and owner_row[0] is False)

        # 场景一：owner 被误设为 LOGIN → 脚本必须 fail-closed
        try:
            with conn.cursor() as cur:
                cur.execute("ALTER ROLE f3_audit_owner LOGIN")
                cur.execute(f"SET search_path TO {schema}")
                cur.execute(rendered)
            conn.commit()
            ok("owner=LOGIN 时脚本拒绝（fail-closed）", False)
        except psycopg2.Error:
            conn.rollback()
            ok("owner=LOGIN 时脚本拒绝（fail-closed）", True)
        finally:
            with conn.cursor() as cur:
                cur.execute("ALTER ROLE f3_audit_owner NOLOGIN")
            conn.commit()

        # 场景二：存在继承 owner 的 LOGIN 角色 → 脚本必须 fail-closed
        bad_role = f"f3_pg_bad_{suffix}"
        try:
            with conn.cursor() as cur:
                cur.execute(f"CREATE ROLE {bad_role} LOGIN")
                cur.execute(f"GRANT f3_audit_owner TO {bad_role}")
                cur.execute(f"SET search_path TO {schema}")
                cur.execute(rendered)
            conn.commit()
            ok("LOGIN 角色继承 owner 时脚本拒绝（fail-closed）", False)
        except psycopg2.Error:
            conn.rollback()
            ok("LOGIN 角色继承 owner 时脚本拒绝（fail-closed）", True)
        finally:
            with conn.cursor() as cur:
                cur.execute(f"DROP ROLE IF EXISTS {bad_role}")
                cur.execute("ALTER ROLE f3_audit_owner NOLOGIN")
            conn.commit()

        app_conn = psycopg2.connect(
            dsn, user=app_role, password="f3_pg_test_pw",
            options=f"-c search_path={schema}",
        )
        with app_conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM f3_credential_issues")
            count = cur.fetchone()[0]
            ok("应用账号可 SELECT", count >= 1)
            cur.execute(
                "INSERT INTO f3_credential_issues "
                "(id,outcome,admin_id,role,jti,kid) VALUES (%s,%s,%s,%s,%s,%s)",
                (str(uuid.uuid4()), "denied", str(uuid.uuid4()), "operator",
                 str(uuid.uuid4()), "kid-pg"),
            )
        app_conn.commit()
        ok("应用账号可 INSERT", True)
        for op, sql in [
            ("UPDATE", "UPDATE f3_credential_issues SET role='operator'"),
            ("DELETE", "DELETE FROM f3_credential_issues"),
            ("TRUNCATE", "TRUNCATE TABLE f3_credential_issues"),
        ]:
            try:
                with app_conn.cursor() as cur:
                    cur.execute(sql)
                app_conn.commit()
                ok(f"应用账号 {op} 被拒绝", False)
            except psycopg2.Error:
                app_conn.rollback()
                ok(f"应用账号 {op} 被拒绝", True)
        with conn.cursor() as cur:
            cur.execute(
                "SELECT tableowner FROM pg_tables WHERE schemaname=%s AND tablename='f3_credential_issues'",
                (schema,),
            )
            owner = cur.fetchone()[0]
        ok("应用账号不是表 owner", owner != app_role)

        print("=== 4. 角色继承权限检查（不得通过其他角色获得写权限）===")
        with conn.cursor() as cur:
            # has_table_privilege 会自动把角色继承计入；显式再次 REVOKE 也不够，
            # 必须确认应用账号（含其继承的全部角色）没有 UPDATE/DELETE/TRUNCATE。
            cur.execute(
                "SELECT has_table_privilege(%s, %s, 'UPDATE'), "
                "       has_table_privilege(%s, %s, 'DELETE'), "
                "       has_table_privilege(%s, %s, 'TRUNCATE'), "
                "       has_table_privilege(%s, %s, 'SELECT'), "
                "       has_table_privilege(%s, %s, 'INSERT')",
                (app_role, f"{schema}.f3_credential_issues",
                 app_role, f"{schema}.f3_credential_issues",
                 app_role, f"{schema}.f3_credential_issues",
                 app_role, f"{schema}.f3_credential_issues",
                 app_role, f"{schema}.f3_credential_issues"),
            )
            upd, dele, trunc, sel, ins = cur.fetchone()
        ok("应用账号（含继承角色）无 UPDATE 权限", not upd)
        ok("应用账号（含继承角色）无 DELETE 权限", not dele)
        ok("应用账号（含继承角色）无 TRUNCATE 权限", not trunc)
        ok("应用账号仍具 SELECT 权限", sel)
        ok("应用账号仍具 INSERT 权限", ins)
        with conn.cursor() as cur:
            # 列出应用账号的所有直接/间接成员角色，确认不含表 owner
            cur.execute(
                "WITH RECURSIVE inherited AS ("
                "  SELECT m.roleid AS rid FROM pg_auth_members m "
                "  JOIN pg_roles r ON r.oid = m.member WHERE r.rolname = %s "
                "  UNION "
                "  SELECT m.roleid FROM pg_auth_members m "
                "  JOIN inherited i ON m.member = i.rid"
                ") "
                "SELECT r.rolname FROM pg_roles r "
                "JOIN inherited i ON r.oid = i.rid",
                (app_role,),
            )
            inherited = {r[0] for r in cur.fetchall()}
        ok("应用账号未继承表 owner 角色", owner not in inherited)

    except Exception as exc:  # noqa: BLE001
        FAIL += 1
        print("  FAIL PostgreSQL 集成测试异常:", repr(exc))
    finally:
        try:
            if app_conn:
                app_conn.close()
        except Exception:  # noqa: BLE001
            pass
        try:
            if conn:
                conn.rollback()
                with conn.cursor() as cur:
                    cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
                    cur.execute(f"DROP ROLE IF EXISTS {app_role}")
                    # 兜底：确保共享 owner 不因异常中断残留为 LOGIN
                    cur.execute("ALTER ROLE f3_audit_owner NOLOGIN")
                conn.commit()
                conn.close()
        except Exception as exc:  # noqa: BLE001
            print("  WARN cleanup:", repr(exc))

    print(f"\n=== RESULT: {PASS} passed, {FAIL} failed, SKIP={SKIP} ===")
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
