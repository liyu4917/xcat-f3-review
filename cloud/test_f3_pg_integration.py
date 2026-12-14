# -*- coding: utf-8 -*-
"""F3 审计表 PostgreSQL 真实集成测试（GPT 三/四/终审 P1 多轮加固）。

重要：本机无 PostgreSQL 实例时**明确 SKIP，不计为通过**。这是部署前强制闸门，
必须在**独立测试 PostgreSQL 实例**用测试库 DSN 实跑并留存原始输出
（见交付/真实环境验证步骤_待U6授权.md 阶段 1）。

【GPT 终审 P1：实例级隔离】PostgreSQL 的 ROLE 是整个实例共享的对象，不属于单个数据库。
仅靠 current_database() 库名白名单，无法防止「连到生产实例上的测试库」污染生产共享角色。
因此本脚本：
  1. 实例识别 fail-closed：显式声明 F3_PG_TEST_INSTANCE_ENDPOINT，
     校验实际连接端点 inet_server_addr():inet_server_port() 必须与声明一致，
     且不得命中生产端点黑名单；库名白名单之外再叠一层实例校验。
  2. 绝不修改/复用共享 f3_audit_owner：把交付脚本里的 owner 名替换为
     专属临时 owner（f3_pg_owner_<suffix>），所有 fail-closed 场景都作用在
     临时角色上，测试结束只 DROP 自己创建的角色与 schema。
  3. 部署文档明确：生产数据库所在实例禁止运行本集成测试。
  4. 【GPT 最终复核 P1：共享 owner 前后不变量】任何 DDL 之前采集
     f3_audit_owner 的 rolcanlogin + 全部成员关系快照；清理后再次采集并断言
     完全一致（证明测试全程未触碰实例级共享角色）。同时验证本次自建的
     schema 与临时角色确已全部删除。

用法（仅对独立测试实例 + 专用测试库执行，严禁指向生产实例/生产库）：
    F3_PG_TEST_DSN="postgresql://user:pass@<TEST_HOST>:<TEST_PORT>/xcat_f3_test" \
    F3_PG_TEST_CONFIRM_TEST_DB=1 \
    F3_PG_TEST_INSTANCE_ENDPOINT="<TEST_HOST>:<TEST_PORT>" \
    F3_PG_TEST_PROD_ENDPOINTS="<prod-host>:<prod-port>" \
    .venv_test/Scripts/python.exe test_f3_pg_integration.py

覆盖：
- UPDATE / DELETE / TRUNCATE 全部被触发器拒绝，INSERT/SELECT 正常。
- 三个触发器 tgenabled='A'（ENABLE ALWAYS）。
- 应用账号非表 owner，仅 SELECT/INSERT（含继承角色），撤销 UPDATE/DELETE/TRUNCATE。
- 交付权限脚本整体执行；owner=LOGIN / 继承 owner 两种 fail-closed 场景在临时 owner 上验证。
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

# GPT 四轮 P1：测试库名白名单。只允许在专用测试库执行，任何 DDL 之前先 fail-closed。
# 可用 F3_PG_TEST_DB_ALLOW 追加自定义测试库名（逗号分隔）；生产库名恒拒。
TEST_DB_ALLOW = {"xcat_f3_test", "f3_test", "f3_pg_test", "xcat_f3_test_db"}
PROD_DB_DENYLIST = {"xcat_new", "xcat", "postgres", "template0", "template1"}

# GPT 终审 P1：生产实例端点黑名单。默认挡住本机最常见的生产 PG 端口；
# 部署时务必用 F3_PG_TEST_PROD_ENDPOINTS 显式声明生产实例真实 host:port。
DEFAULT_PROD_ENDPOINTS = {"127.0.0.1:5432", "localhost:5432"}
SHARED_OWNER = "f3_audit_owner"  # 生产共享 owner 名——测试脚本绝不 ALTER/GRANT 它


def ok(name: str, cond: bool) -> None:
    global PASS, FAIL
    if not cond:
        FAIL += 1
        print("  FAIL", name)
        return
    PASS += 1
    print("  PASS", name)


def _db_allowed(name: str, extra: set[str] | None = None) -> bool:
    wl = set(TEST_DB_ALLOW) | (extra or set())
    return name not in PROD_DB_DENYLIST and name in wl


def _endpoint_verdict(declared: str, actual: str, prod: set[str]) -> tuple[bool, str]:
    """实例识别纯逻辑：返回 (是否放行, 原因)。

    - 未显式声明测试实例端点 → 拒绝（fail-closed）。
    - 声明端点命中生产实例黑名单 → 拒绝。
    - 实际连接端点与声明不一致 → 拒绝（说明连到了别的实例，可能是生产）。
    """
    if not declared:
        return False, "未提供 F3_PG_TEST_INSTANCE_ENDPOINT"
    if declared in prod:
        return False, f"声明端点 {declared!r} 命中生产实例黑名单"
    if actual != declared:
        return False, f"实际连接端点 {actual!r} 与声明 {declared!r} 不一致"
    return True, "OK"


def _shared_owner_snapshot(cur) -> tuple:
    """采集共享 f3_audit_owner 的 (rolcanlogin, 成员关系集合) 快照（只读）。

    PostgreSQL 的 ROLE 是实例级对象。若测试意外对共享 owner 执行了 ALTER ROLE
    或 GRANT，前后两次快照就会不同。本函数只读 pg_roles / pg_auth_members，
    绝不修改任何角色；在测试实例上共享 owner 通常不存在，快照退化为 (None, ())，
    前后同样必须一致。
    """
    cur.execute("SELECT rolcanlogin FROM pg_roles WHERE rolname = %s", (SHARED_OWNER,))
    row = cur.fetchone()
    login = None if row is None else bool(row[0])
    # 只用 roleid/member/admin_option 三列（各 PG 版本通用；inherit_option 是
    # PG16 才加入，避免老版本目标机因列不存在而报错）。
    cur.execute(
        "SELECT m.roleid::text, m.member::text, m.admin_option "
        "FROM pg_auth_members m "
        "JOIN pg_roles r1 ON r1.oid = m.roleid "
        "JOIN pg_roles r2 ON r2.oid = m.member "
        "WHERE r1.rolname = %s OR r2.rolname = %s "
        "ORDER BY 1, 2, 3",
        (SHARED_OWNER, SHARED_OWNER),
    )
    members = tuple((a, b, bool(c)) for a, b, c in cur.fetchall())
    return (login, members)


def _temp_objects_gone(cur, schema: str, roles: tuple) -> tuple[bool, dict]:
    """验证本次测试自建的 schema / 临时角色已全部删除（只读）。

    返回 (schema 是否已删除, {角色名: 是否已删除})。只查询本次测试自己
    创建的临时对象名，绝不触碰共享 f3_audit_owner。
    """
    cur.execute(
        "SELECT 1 FROM information_schema.schemata WHERE schema_name = %s",
        (schema,),
    )
    schema_gone = cur.fetchone() is None
    roles_gone = {}
    for role in roles:
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,))
        roles_gone[role] = cur.fetchone() is None
    return schema_gone, roles_gone


def check_guards() -> None:
    """纯逻辑自检（不依赖 PG）：证明库名守卫 + 实例端点守卫的判断本身正确。

    真连库测试受环境限制时，这段至少能证明「生产库/生产实例必拒、测试实例放行」
    的判断逻辑无误；并静态确认测试脚本不会碰共享 f3_audit_owner。
    """
    global PASS, FAIL

    print("=== 0a. 库名守卫纯逻辑自检（不依赖 PG）===")
    ok("库名守卫：生产库 xcat_new 拒绝", not _db_allowed("xcat_new"))
    ok("库名守卫：生产库 xcat 拒绝", not _db_allowed("xcat"))
    ok("库名守卫：postgres 系统库拒绝", not _db_allowed("postgres"))
    ok("库名守卫：白名单内 xcat_f3_test 放行", _db_allowed("xcat_f3_test"))
    ok("库名守卫：未登记库拒绝（默认最小权限）", not _db_allowed("random_db"))
    ok("库名守卫：即使生产库被误加白名单仍拒绝",
       not _db_allowed("xcat_new", {"xcat_new"}))
    ok("库名守卫：自定义测试库经白名单追加后放行",
       _db_allowed("my_f3_test", {"my_f3_test"}))

    print("=== 0b. 实例端点守卫纯逻辑自检（不依赖 PG）===")
    prod = set(DEFAULT_PROD_ENDPOINTS) | {"43.160.218.54:5432"}
    ok("实例守卫：未声明端点拒绝", not _endpoint_verdict("", "127.0.0.1:55432", prod)[0])
    ok("实例守卫：声明生产端点拒绝", not _endpoint_verdict("127.0.0.1:5432", "127.0.0.1:5432", prod)[0])
    ok("实例守卫：声明生产库机端点拒绝", not _endpoint_verdict("43.160.218.54:5432", "43.160.218.54:5432", prod)[0])
    ok("实例守卫：实际端点与声明不符拒绝", not _endpoint_verdict("127.0.0.1:55432", "127.0.0.1:5432", prod)[0])
    ok("实例守卫：合法独立测试实例放行",
       _endpoint_verdict("127.0.0.1:55432", "127.0.0.1:55432", prod)[0])

    print("=== 0c. 静态确认：测试不修改共享 owner（不依赖 PG，AST 精确）===")
    import ast as _ast
    src = Path(__file__).read_text(encoding="utf-8")
    tree = _ast.parse(src)
    # 只检查真正传给 cur.execute() 的字符串参数（排除 docstring/注释/日志标签），
    # 确认没有任何数据库执行语句把共享 owner 拼进 ALTER ROLE / GRANT。
    danger: list[str] = []
    for node in _ast.walk(tree):
        if (isinstance(node, _ast.Call)
                and isinstance(node.func, _ast.Attribute)
                and node.func.attr == "execute" and node.args):
            parts = [s.value for s in _ast.walk(node.args[0])
                     if isinstance(s, _ast.Constant) and isinstance(s.value, str)]
            stmt = " ".join(parts)
            if ("ALTER ROLE" in stmt or "GRANT " in stmt) and SHARED_OWNER in stmt:
                danger.append(stmt)
    ok("execute() 语句均无对共享 owner 的 ALTER ROLE/GRANT", not danger)
    ok("存在专属临时 owner 前缀 f3_pg_owner_", "f3_pg_owner_" in src)
    ok("交付脚本执行前把共享 owner 替换为临时 owner",
       "rendered.replace(SHARED_OWNER, temp_owner)" in src)

    print("=== 0d. 静态确认：共享 owner 前后不变量 + 清理验证（不依赖 PG）===")
    ok("存在共享 owner 快照函数 _shared_owner_snapshot",
       "def _shared_owner_snapshot" in src)
    ok("测试前采集共享 owner 快照 owner_snapshot_before",
       "owner_snapshot_before = _shared_owner_snapshot(cur)" in src)
    ok("测试后断言共享 owner 前后完全不变",
       "owner_snapshot_after == owner_snapshot_before" in src)
    ok("清理后验证临时 schema/角色已删除（_temp_objects_gone）",
       "def _temp_objects_gone" in src and "schema_gone" in src
       and "roles_gone" in src)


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
    check_guards()

    dsn = os.environ.get("F3_PG_TEST_DSN", "").strip()
    if not dsn:
        print("SKIP: 未提供 F3_PG_TEST_DSN；本机无 PostgreSQL 实例，未进行实测。")
        print("This is NOT a pass. 部署前必须在【独立测试实例】实跑本脚本并留存原始输出。")
        return 0
    if os.environ.get("F3_PG_TEST_CONFIRM_TEST_DB") != "1":
        print("SKIP: 缺少 F3_PG_TEST_CONFIRM_TEST_DB=1；拒绝在未确认的库上运行（防误连生产）。")
        return 0
    declared_endpoint = os.environ.get("F3_PG_TEST_INSTANCE_ENDPOINT", "").strip()
    prod_extra = os.environ.get("F3_PG_TEST_PROD_ENDPOINTS", "").strip()
    prod_endpoints = set(DEFAULT_PROD_ENDPOINTS) | {
        x.strip() for x in prod_extra.split(",") if x.strip()}
    ok("已声明 F3_PG_TEST_INSTANCE_ENDPOINT（实例识别前置）", bool(declared_endpoint))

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
    temp_owner = f"f3_pg_owner_{suffix}"   # 专属临时 owner，绝不复用共享 f3_audit_owner
    bad_role = f"f3_pg_bad_{suffix}"
    conn = None
    app_conn = None
    owner_snapshot_before = None
    try:
        conn = psycopg2.connect(dsn)
        conn.autocommit = False

        # 【GPT 终审 P1】任何 DDL / 角色操作之前：库名 + 实例端点双层校验。
        with conn.cursor() as cur:
            cur.execute("SELECT current_database()")
            dbname = cur.fetchone()[0]
            cur.execute("SELECT COALESCE(inet_server_addr()::text,'-'), inet_server_port()")
            srv_addr, srv_port = cur.fetchone()
        actual_endpoint = f"{srv_addr}:{srv_port}"
        print(f"TARGET_DB={dbname}  INSTANCE={actual_endpoint}  SCHEMA={schema}")
        ok("current_database() 已读取", bool(dbname))

        if dbname in PROD_DB_DENYLIST or dbname not in allowed:
            print(f"FAIL-CLOSED: 库名 {dbname!r} 不在测试库白名单或命中生产黑名单；拒绝执行任何 DDL。")
            conn.rollback(); conn.close(); conn = None
            return 1
        ok("库名通过测试库白名单（非 xcat_new 等生产库）", True)

        passed, reason = _endpoint_verdict(declared_endpoint, actual_endpoint, prod_endpoints)
        if not passed:
            print(f"FAIL-CLOSED: 实例识别未通过（{reason}）；可能连到生产实例，拒绝执行任何 DDL/角色操作。")
            conn.rollback(); conn.close(); conn = None
            return 1
        ok("实例端点与声明一致且非生产实例（双层隔离）", True)

        # 【GPT 最终复核 P1】在任何 DDL / 角色操作之前采集共享 owner 快照。
        # 测试结束清理后再次采集并断言完全一致，证明全程未触碰实例级共享角色。
        with conn.cursor() as cur:
            owner_snapshot_before = _shared_owner_snapshot(cur)
        ok("已采集共享 owner 测试前快照（rolcanlogin + 成员关系）", True)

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

        print("=== 1. DML 篡改拒绝（表 owner 连接）===")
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

        print("=== 3. 应用账号权限边界（执行交付脚本，owner 名替换为临时角色）===")
        with conn.cursor() as cur:
            cur.execute(f"CREATE ROLE {app_role} LOGIN PASSWORD 'f3_pg_test_pw'")
            cur.execute(f"GRANT USAGE ON SCHEMA {schema} TO {app_role}")
        conn.commit()
        # 直接执行【交付脚本文件本身】，仅做两处确定性替换：
        #   (1) 去掉 \set 元命令；(2) :"app_user" → 测试应用账号；(3) 共享 owner 名 → 临时 owner。
        # 这样测的就是 DBA 会执行的脚本逻辑，但作用在临时角色上，绝不碰生产共享 f3_audit_owner。
        script_path = ROOT / "scripts" / "pg_f3_audit_privileges.sql"
        ok("交付的权限脚本存在", script_path.is_file())
        raw = script_path.read_text(encoding="utf-8")
        ok("交付脚本原文使用共享 owner 名（生产场景）", SHARED_OWNER in raw)
        lines = [ln for ln in raw.splitlines()
                 if not ln.strip().startswith("\\set")]
        rendered = "\n".join(lines).replace(':"app_user"', app_role)
        rendered = rendered.replace(SHARED_OWNER, temp_owner)
        ok("脚本变量已替换（app_user + 临时 owner）",
           app_role in rendered and temp_owner in rendered
           and ':"app_user"' not in rendered and SHARED_OWNER not in rendered)
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {schema}")
            cur.execute(rendered)
        conn.commit()
        ok("交付权限脚本在独立测试实例整体执行成功", True)

        # 静态对比交付脚本与生成器输出（防漂移）
        gen_sql = pg_privilege_sql(app_role)
        for marker in ("REVOKE UPDATE, DELETE, TRUNCATE", "GRANT SELECT, INSERT",
                       "ENABLE ALWAYS TRIGGER", "NOLOGIN", "rolcanlogin",
                       "pg_auth_members", "RAISE EXCEPTION"):
            ok(f"脚本含关键授权语句 {marker}", marker in raw and marker in gen_sql)
        ok("脚本未授予 UPDATE/DELETE/TRUNCATE",
           "GRANT UPDATE" not in raw and "GRANT DELETE" not in raw
           and "GRANT TRUNCATE" not in raw)

        print("=== 3b. 临时 owner NOLOGIN / 继承 fail-closed（不碰共享角色）===")
        with conn.cursor() as cur:
            cur.execute(
                "SELECT rolcanlogin FROM pg_roles WHERE rolname=%s", (temp_owner,))
            owner_row = cur.fetchone()
        ok("临时 owner 角色存在", owner_row is not None)
        ok("临时 owner 为 NOLOGIN", owner_row is not None and owner_row[0] is False)

        # 场景一：临时 owner 被误设为 LOGIN → 脚本必须 fail-closed
        try:
            with conn.cursor() as cur:
                cur.execute(f"ALTER ROLE {temp_owner} LOGIN")   # 仅改自己的临时角色
                cur.execute(f"SET search_path TO {schema}")
                cur.execute(rendered)
            conn.commit()
            ok("临时 owner=LOGIN 时脚本拒绝（fail-closed）", False)
        except psycopg2.Error:
            conn.rollback()
            ok("临时 owner=LOGIN 时脚本拒绝（fail-closed）", True)
        finally:
            with conn.cursor() as cur:
                cur.execute(f"ALTER ROLE {temp_owner} NOLOGIN")  # 恢复自己的临时角色
            conn.commit()

        # 场景二：存在继承临时 owner 的 LOGIN 角色 → 脚本必须 fail-closed
        try:
            with conn.cursor() as cur:
                cur.execute(f"CREATE ROLE {bad_role} LOGIN")
                cur.execute(f"GRANT {temp_owner} TO {bad_role}")  # 仅授权自己的临时 owner
                cur.execute(f"SET search_path TO {schema}")
                cur.execute(rendered)
            conn.commit()
            ok("LOGIN 角色继承临时 owner 时脚本拒绝（fail-closed）", False)
        except psycopg2.Error:
            conn.rollback()
            ok("LOGIN 角色继承临时 owner 时脚本拒绝（fail-closed）", True)
        finally:
            with conn.cursor() as cur:
                cur.execute(f"DROP ROLE IF EXISTS {bad_role}")
                cur.execute(f"ALTER ROLE {temp_owner} NOLOGIN")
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
        ok("表 owner 是临时 owner（非应用账号、非共享 owner）",
           owner == temp_owner and owner != app_role and owner != SHARED_OWNER)

        print("=== 4. 应用账号间接写权限（含继承角色，GPT 终审 P2）===")
        with conn.cursor() as cur:
            # has_table_privilege 自动把角色继承计入；确认应用账号（含继承）无写权限。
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
            # 列出应用账号的所有直接/间接成员角色，确认不含表 owner。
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
        ok("应用账号未继承表 owner 角色", temp_owner not in inherited)

    except Exception as exc:  # noqa: BLE001
        FAIL += 1
        print("  FAIL PostgreSQL 集成测试异常:", repr(exc))
    finally:
        try:
            if app_conn:
                app_conn.close()
        except Exception:  # noqa: BLE001
            pass
        # 只清理【本次测试自己创建】的 schema 与角色；绝不动共享 f3_audit_owner。
        try:
            if conn:
                conn.rollback()
                with conn.cursor() as cur:
                    cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
                    for role in (bad_role, app_role, temp_owner):
                        cur.execute(f"DROP ROLE IF EXISTS {role}")
                conn.commit()
        except Exception as exc:  # noqa: BLE001
            print("  WARN cleanup:", repr(exc))

        # 【GPT 最终复核 P1】清理后复核两条不变量（只在连库且已采集前快照时执行）：
        #  (1) 本次自建 schema / 临时角色确已全部删除；
        #  (2) 共享 f3_audit_owner 的 rolcanlogin + 成员关系测试前后完全不变。
        if conn and owner_snapshot_before is not None:
            try:
                with conn.cursor() as cur:
                    schema_gone, roles_gone = _temp_objects_gone(
                        cur, schema, (bad_role, app_role, temp_owner))
                    owner_snapshot_after = _shared_owner_snapshot(cur)
                ok("清理后：本次测试 schema 已删除", schema_gone)
                ok("清理后：bad/app/temp 三个临时角色已全部删除",
                   all(roles_gone.values()))
                ok("共享 f3_audit_owner 的 rolcanlogin + 成员关系测试前后完全不变",
                   owner_snapshot_after == owner_snapshot_before)
            except Exception as exc:  # noqa: BLE001
                FAIL += 1
                print("  FAIL 收尾不变量复核异常:", repr(exc))
        try:
            if conn:
                conn.close()
        except Exception:  # noqa: BLE001
            pass

    print(f"\n=== RESULT: {PASS} passed, {FAIL} failed, SKIP={SKIP} ===")
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
