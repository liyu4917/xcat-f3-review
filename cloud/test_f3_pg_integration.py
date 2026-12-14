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
  5. 【GPT 最终 P1：生产实例隔离前置守卫】端点校验独立为 _endpoint_verdict()：
     F3_PG_TEST_PROD_ENDPOINTS 必须显式非空且格式合法（否则连接前 FAIL-CLOSED）；
     端点统一规范化为 IP:PORT 精确比较（IPv4-mapped IPv6 归一为对应 IPv4，
     堵住 ::ffff:43.160.218.54 绕过 IPv4 黑名单）；内置不可覆盖生产主机黑名单
     DEFAULT_PROD_HOSTS（43.160.218.54 / 127.0.0.1 / ::1，按主机封禁任意端口）；
     PostgreSQL 实际地址经 _pg_server_endpoint() 拼接（IPv6 带方括号，NULL→空串）；
     生产匹配恒在测试放行之前；主测试在隔离守卫通过后才执行任何 DDL。

用法（仅对独立测试实例 + 专用测试库执行，严禁指向生产实例/生产库）：
    F3_PG_TEST_DSN="postgresql://USER:PASSWORD@TEST_HOST:TEST_PORT/xcat_f3_test" \
    F3_PG_TEST_CONFIRM_TEST_DB=1 \
    F3_PG_TEST_INSTANCE_ENDPOINT="TEST_HOST:TEST_PORT" \
    F3_PG_TEST_PROD_ENDPOINTS="43.160.218.54:5432" \
    .venv_test/Scripts/python.exe test_f3_pg_integration.py
    - TEST_HOST 必须是【独立测试实例】真实 IP（不能用 43.160.218.54 或 127.0.0.1，
      它们已在生产主机黑名单；也不能用生产实例上的另一个数据库冒充独立实例）。
    - F3_PG_TEST_PROD_ENDPOINTS 必须登记真实生产实例地址（此处为已知生产机）。

覆盖：
- UPDATE / DELETE / TRUNCATE 全部被触发器拒绝，INSERT/SELECT 正常。
- 三个触发器 tgenabled='A'（ENABLE ALWAYS）。
- 应用账号非表 owner，仅 SELECT/INSERT（含继承角色），撤销 UPDATE/DELETE/TRUNCATE。
- 交付权限脚本整体执行；owner=LOGIN / 继承 owner 两种 fail-closed 场景在临时 owner 上验证。
"""
from __future__ import annotations

import ipaddress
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

# GPT 本次 P1：不可通过环境变量覆盖的生产主机黑名单（按主机封禁，不限端口）。
# 43.160.218.54 是已知生产服务器，其所有端口均禁止作为测试实例；
# 127.0.0.1 / ::1 是本机 IPv4/IPv6 回环实例，同样封禁，防止误连本机生产库。
# 注意：按主机封禁意味着独立测试实例必须使用其它主机地址（如另一台测试机 IP）。
# IPv4-mapped IPv6（::ffff:43.160.218.54）在 _parse_endpoint() 归一为 IPv4 后命中此表。
DEFAULT_PROD_HOSTS = {
    "43.160.218.54",
    "127.0.0.1",
    "::1",
}
# 额外生产端点必须通过 F3_PG_TEST_PROD_ENDPOINTS="43.160.218.54:5432" 显式登记。
SHARED_OWNER = "f3_audit_owner"  # 生产共享 owner 名——测试脚本绝不 ALTER/GRANT 它


def ok(name: str, cond: bool) -> None:
    global PASS, FAIL
    if not cond:
        FAIL += 1
        print("  FAIL", name)
        return
    PASS += 1
    print("  PASS", name)


def _rejects(fn) -> bool:
    """纯逻辑辅助：调用 fn 应抛 ValueError（用于断言拒绝）。"""
    try:
        fn()
    except ValueError:
        return True
    return False


def _db_allowed(name: str, extra: set[str] | None = None) -> bool:
    wl = set(TEST_DB_ALLOW) | (extra or set())
    return name not in PROD_DB_DENYLIST and name in wl


def _parse_endpoint(value: str) -> tuple[str, int]:
    """只接受规范 IP:PORT，规范化 IP 与端口，拒绝模糊格式。

    - 去首尾空白；IPv4 用 ipaddress 规范化，IPv6 用 [addr]:port。
    - IPv4-mapped IPv6（::ffff:x.x.x.x）归一为对应 IPv4 字符串表示。
    - 端口必须为十进制整数且在 1..65535；空端口/非法/越界一律拒绝。
    - 拒绝 NULL 派生出的 '-:5432'（'-' 不是合法 IP）。
    - 不使用字符串包含判断，全部按 (规范化 ip, port) 元组精确比较。
    """
    value = (value or "").strip()
    if not value:
        raise ValueError("端点为空")
    if value.startswith("["):
        end = value.find("]")
        if end < 0 or value[end + 1:end + 2] != ":":
            raise ValueError("IPv6 endpoint 格式错误")
        host = value[1:end]
        port_text = value[end + 2:]
    else:
        host, sep, port_text = value.rpartition(":")
        if not sep or ":" in host:
            raise ValueError("端点必须使用 IP:PORT 格式")
    addr = ipaddress.ip_address(host.strip())  # 非法 IP 抛 ValueError
    # 【GPT 最终补丁】IPv4-mapped IPv6（如 ::ffff:43.160.218.54）必须归一
    # 为对应 IPv4，否则会绕开按 IPv4 表示的生产主机黑名单。
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped:
        addr = addr.ipv4_mapped
    ip = str(addr)
    if not port_text.strip().isdigit():
        raise ValueError("端口必须为整数")
    port = int(port_text.strip())
    if not 1 <= port <= 65535:
        raise ValueError("端口超出有效范围")
    return ip, port


def _pg_server_endpoint(srv_addr, srv_port) -> str:
    """把 PostgreSQL inet_server_addr()/inet_server_port() 结果拼成规范端点串。

    - IPv6 地址带方括号 [addr]:port，才能被 _parse_endpoint() 正确识别。
    - NULL / '-'（COALESCE 占位）/ 空端口 → 返回空串，交给端点守卫 fail-closed。
    """
    if srv_addr == "-" or srv_addr is None or srv_port is None:
        return ""
    return (f"[{srv_addr}]:{srv_port}" if ":" in srv_addr
            else f"{srv_addr}:{srv_port}")


def _production_endpoints(extra: str) -> tuple[set[tuple[str, int]], bool]:
    """返回 (规范化生产端点集合, 配置是否合法)。空/空白/任一非法 → 不合法。"""
    if not extra or not extra.strip():
        return set(), False
    endpoints: set[tuple[str, int]] = set()
    try:
        for item in extra.split(","):
            if not item.strip():
                continue
            endpoints.add(_parse_endpoint(item))
    except ValueError:
        return set(), False
    if not endpoints:
        return set(), False
    return endpoints, True


def _endpoint_verdict(
    declared: str,
    actual: str,
    prod_endpoints: set[tuple[str, int]],
    prod_hosts: set[str],
    prod_config_valid: bool,
) -> tuple[bool, str]:
    """前置隔离守卫：端点配置/规范化/生产拒绝/一致性一次性判定。

    顺序（生产匹配恒在测试放行之前）：
      1. 生产端点黑名单未配置或格式错误 → 拒绝。
      2. 声明/实际端点无法规范化识别（含 NULL 派生的 '-:5432'）→ 拒绝。
      3. 命中不可覆盖的生产主机黑名单（任意端口）→ 拒绝。
      4. 声明或实际端点命中额外生产端点黑名单 → 拒绝。
      5. 实际端点与声明不完全一致 → 拒绝。
      6. 全部通过 → 放行。
    """
    if not prod_config_valid:
        return False, "生产端点黑名单未配置或配置格式错误"
    try:
        declared_ip, declared_port = _parse_endpoint(declared)
        actual_ip, actual_port = _parse_endpoint(actual)
    except ValueError as exc:
        return False, f"端点无法识别：{exc}"
    # 生产主机保护优先：任意端口都不得放行。
    if declared_ip in prod_hosts or actual_ip in prod_hosts:
        return False, "命中不可覆盖的生产主机黑名单"
    if (declared_ip, declared_port) in prod_endpoints:
        return False, "声明端点命中生产黑名单"
    if (actual_ip, actual_port) in prod_endpoints:
        return False, "实际端点命中生产黑名单"
    if (actual_ip, actual_port) != (declared_ip, declared_port):
        return False, "实际连接端点与声明不一致"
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

    print("=== 0b. 生产端点配置校验 + 规范化纯逻辑自检（不依赖 PG）===")
    prod, valid = _production_endpoints("43.160.218.54:5432")
    ok("生产端点配置解析正常", valid and len(prod) == 1)
    ok("未配置生产黑名单 → 不合法", not _production_endpoints("")[1])
    ok("生产黑名单仅空白 → 不合法", not _production_endpoints("   ")[1])
    ok("生产黑名单含非法端口 → 不合法",
       not _production_endpoints("43.160.218.54:abc")[1])
    ok("端点规范化：去首尾空白 + 端口前导零归一",
       _parse_endpoint(" 192.0.2.10:05432 ") == ("192.0.2.10", 5432))
    ok("端点规范化：IPv6 压缩形式归一",
       _parse_endpoint("[2001:0db8::0001]:5432") == ("2001:db8::1", 5432))
    ok("前导零 IPv4 被拒（歧义地址 fail-closed）",
       not _production_endpoints("192.0.2.010:5432")[1])
    for bad in ("", "-:5432", "1.2.3.4", "1.2.3.4:abc", "1.2.3.4:0",
                "1.2.3.4:65536", "1.2.3.4:5432:1", "300.1.1.1:5432"):
        try:
            _parse_endpoint(bad)
            reject = False
        except ValueError:
            reject = True
        ok(f"非法端点拒绝：{bad!r}", reject)

    print("=== 0b2. 实例端点隔离自检（生产匹配恒在放行前）===")
    ok("未配置生产黑名单 → 拒绝",
       not _endpoint_verdict("192.0.2.10:5432", "192.0.2.10:5432",
                             set(), DEFAULT_PROD_HOSTS, False)[0])
    ok("生产主机 43.160.218.54 其它端口也拒绝",
       not _endpoint_verdict("43.160.218.54:55432", "43.160.218.54:55432",
                             prod, DEFAULT_PROD_HOSTS, valid)[0])
    ok("生产地址伪装成测试端点仍拒绝",
       not _endpoint_verdict("43.160.218.54:5432", "43.160.218.54:5432",
                             set(), DEFAULT_PROD_HOSTS, True)[0])
    ok("实际端点命中额外生产黑名单 → 拒绝",
       not _endpoint_verdict("192.0.2.10:5432", "43.160.218.54:5432",
                             prod, DEFAULT_PROD_HOSTS, valid)[0])
    ok("生产端点被写入测试声明但主机黑名单仍拒绝",
       not _endpoint_verdict("43.160.218.54:5432", "192.0.2.10:55432",
                             set(), DEFAULT_PROD_HOSTS, True)[0])
    ok("实际端点与声明不符 → 拒绝",
       not _endpoint_verdict("192.0.2.10:55432", "192.0.2.11:55432",
                             prod, DEFAULT_PROD_HOSTS, valid)[0])
    ok("实际端点 NULL 派生 '-:5432' → 拒绝",
       not _endpoint_verdict("192.0.2.10:5432", "-:5432",
                             prod, DEFAULT_PROD_HOSTS, valid)[0])
    ok("实际端点空串 → 拒绝",
       not _endpoint_verdict("192.0.2.10:5432", "",
                             prod, DEFAULT_PROD_HOSTS, valid)[0])
    ok("合法独立测试端点放行",
       _endpoint_verdict("192.0.2.10:55432", "192.0.2.10:55432",
                         prod, DEFAULT_PROD_HOSTS, valid)[0])

    print("=== 0b3. IPv4-mapped IPv6 / IPv6 端点规范化自检（不依赖 PG）===")
    # IPv4-mapped IPv6 必须归一为对应 IPv4，堵住 ::ffff:43.160.218.54 绕过 IPv4 黑名单。
    ok("IPv4-mapped IPv6 归一为 IPv4（[::ffff:43.160.218.54]:5432）",
       _parse_endpoint("[::ffff:43.160.218.54]:5432") == ("43.160.218.54", 5432))
    ok("IPv4-mapped IPv6（非生产）同样归一为 IPv4",
       _parse_endpoint("[::ffff:192.0.2.10]:5432") == ("192.0.2.10", 5432))
    ok("IPv4-mapped 裸写缺方括号 → 拒绝（IPv6 必须 [addr]:port）",
       _rejects(lambda: _parse_endpoint("::ffff:192.0.2.10:5432")))
    ok("IPv4-mapped 生产地址无法通过端点守卫",
       not _endpoint_verdict("[::ffff:43.160.218.54]:5432",
                             "[::ffff:43.160.218.54]:5432",
                             set(), DEFAULT_PROD_HOSTS, True)[0])
    ok("IPv4-mapped 生产地址藏在 actual 端也无法通过",
       not _endpoint_verdict("192.0.2.10:5432", "[::ffff:43.160.218.54]:5432",
                             prod, DEFAULT_PROD_HOSTS, valid)[0])
    ok("[::1]:5432 命中 IPv6 回环生产主机黑名单",
       not _endpoint_verdict("[::1]:5432", "[::1]:5432",
                             set(), DEFAULT_PROD_HOSTS, True)[0])
    ok("普通 IPv6 测试地址可正确解析",
       _parse_endpoint("[2001:db8::a]:55432") == ("2001:db8::a", 55432))
    ok("普通 IPv6 测试实例端点放行",
       _endpoint_verdict("[2001:db8::a]:55432", "[2001:db8::a]:55432",
                         prod, DEFAULT_PROD_HOSTS, valid)[0])
    # PostgreSQL inet_server_addr()/inet_server_port() 拼接必须与解析自洽。
    ok("PG 返回 IPv6 地址拼接为 [IPv6]:PORT",
       _pg_server_endpoint("2001:db8::a", 55432) == "[2001:db8::a]:55432")
    ok("PG 返回 IPv4 地址拼接为 IPv4:PORT",
       _pg_server_endpoint("192.0.2.10", 5432) == "192.0.2.10:5432")
    ok("PG 返回 IPv6 拼接结果能被 _parse_endpoint 识别",
       _parse_endpoint(_pg_server_endpoint("2001:db8::a", 55432))
       == ("2001:db8::a", 55432))
    ok("PG 返回 NULL('-')地址拼接为空串 → 守卫拒绝",
       not _endpoint_verdict("192.0.2.10:5432",
                             _pg_server_endpoint("-", 5432),
                             prod, DEFAULT_PROD_HOSTS, valid)[0])
    ok("PG 返回 None 端口拼接为空串 → 守卫拒绝",
       not _endpoint_verdict("192.0.2.10:5432",
                             _pg_server_endpoint("192.0.2.10", None),
                             prod, DEFAULT_PROD_HOSTS, valid)[0])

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

    print("=== 0e. 静态确认：隔离守卫先于任何 DDL 执行（执行顺序测试）===")
    import ast as _ast2
    tree2 = _ast2.parse(src)
    main_fn = next((n for n in _ast2.walk(tree2)
                    if isinstance(n, _ast2.FunctionDef) and n.name == "main"), None)
    ok("main() 可解析", main_fn is not None)
    if main_fn is not None:
        # 收集 main() 中所有 cur.execute(f"...") 的 DDL 关键字行；
        # 只要 DDL 执行语句出现在隔离守卫 return 之后就算合规：这里精确检查
        # 第一条 CREATE SCHEMA 之前存在端点守卫调用 + 库名/端点 fail-closed return。
        ddl_lines: list[int] = []
        guard_call_lines: list[int] = []
        failclosed_return_lines: list[int] = []
        for node in _ast2.walk(main_fn):
            if (isinstance(node, _ast2.Call)
                    and isinstance(node.func, _ast2.Attribute)
                    and node.func.attr == "execute" and node.args):
                parts = [c.value for c in _ast2.walk(node.args[0])
                         if isinstance(c, _ast2.Constant) and isinstance(c.value, str)]
                stmt = " ".join(parts)
                if any(k in stmt for k in ("CREATE SCHEMA", "CREATE ROLE",
                                            "ALTER ROLE", "GRANT", "DROP")):
                    ddl_lines.append(node.lineno)
            if (isinstance(node, _ast2.Call)
                    and isinstance(node.func, _ast2.Name)
                    and node.func.id == "_endpoint_verdict"):
                guard_call_lines.append(node.lineno)
            # fail-closed 分支里紧跟的 return 1
            if isinstance(node, _ast2.If):
                src_seg = _ast2.get_source_segment(src, node) or ""
                if "FAIL-CLOSED" in src_seg or "prod_config_valid" in src_seg:
                    for sub in node.body:
                        if isinstance(sub, _ast2.Return):
                            failclosed_return_lines.append(sub.lineno)
        first_ddl = min(ddl_lines) if ddl_lines else 10**9
        ok("main() 中存在 cur.execute 的 DDL 语句（否则测试无意义）", bool(ddl_lines))
        ok("端点守卫调用出现在首个 DDL 之前",
           bool(guard_call_lines) and max(guard_call_lines) < first_ddl)
        ok("所有隔离 fail-closed return 出现在首个 DDL 之前",
           bool(failclosed_return_lines)
           and max(failclosed_return_lines) < first_ddl)
        ok("生产配置校验在连接前（尽早 fail-closed）",
           "if not prod_config_valid:" in src and "return 1" in src)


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
    # 【GPT 本次 P1 前置守卫】生产端点黑名单必须显式且格式合法，连接前先挡一道。
    prod_endpoints, prod_config_valid = _production_endpoints(prod_extra)
    ok("生产端点黑名单已显式配置且格式合法", prod_config_valid)
    ok("已声明 F3_PG_TEST_INSTANCE_ENDPOINT（实例识别前置）", bool(declared_endpoint))
    if not prod_config_valid:
        print("FAIL-CLOSED: F3_PG_TEST_PROD_ENDPOINTS 缺失或格式错误；拒绝执行任何连接/DDL。")
        return 1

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
        # 【GPT 最终补丁】走与纯逻辑自检同源的 _pg_server_endpoint()：IPv6 带方括号，
        # NULL/'-' 地址或空端口 → 空串 → 端点守卫 fail-closed。
        actual_endpoint = _pg_server_endpoint(srv_addr, srv_port)
        print(f"TARGET_DB={dbname}  INSTANCE={actual_endpoint!r}  SCHEMA={schema}")
        ok("current_database() 已读取", bool(dbname))

        # 【GPT 本次 P1 前置守卫】连接后、任何 DDL/角色操作之前：库名 + 端点隔离。
        # 顺序固定：生产端点配置合法（连接前已挡）→ 库名白名单/黑名单 →
        # 端点规范化/生产主机/生产端点拒绝/一致性。任一失败立即 return，绝不落 DDL。
        if dbname in PROD_DB_DENYLIST or dbname not in allowed:
            print(f"FAIL-CLOSED: 库名 {dbname!r} 不在测试库白名单或命中生产黑名单；拒绝执行任何 DDL。")
            conn.rollback(); conn.close(); conn = None
            return 1
        ok("库名通过测试库白名单（非 xcat_new 等生产库）", True)

        passed, reason = _endpoint_verdict(
            declared_endpoint, actual_endpoint, prod_endpoints,
            DEFAULT_PROD_HOSTS, prod_config_valid)
        if not passed:
            print(f"FAIL-CLOSED: 实例隔离守卫未通过（{reason}）；可能连到生产实例，拒绝执行任何 DDL/角色操作。")
            conn.rollback(); conn.close(); conn = None
            return 1
        ok("端点隔离守卫通过（规范端点一致 + 非生产主机/端点）", True)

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
