-- F3 签发审计表 · PostgreSQL 权限分离（GPT 四轮 P1 修订）
--
-- 用法（DBA 在目标库执行）：
--   psql -v app_user=xcatnew -f pg_f3_audit_privileges.sql <database>
--
-- 安全边界：
--   触发器阻止普通 UPDATE/DELETE/TRUNCATE；本脚本让应用账号根本不持有这些权限，
--   且不是表 owner，不能禁用/删除触发器。专用 owner 为 NOLOGIN 角色。
--   本脚本 fail-closed：
--     (a) f3_audit_owner 不存在 → 创建为 NOLOGIN；
--     (b) 已存在但 rolcanlogin=true → RAISE EXCEPTION，拒绝复用（不允许 LOGIN owner）；
--     (c) 任何角色（含应用账号）直接或间接继承 f3_audit_owner → RAISE EXCEPTION。
--   注意：psql 变量 :"app_user" 不在 DO $$ 块内插值，故继承检查覆盖「所有角色」，
--   比只查 app_user 更严格，且不依赖变量插值，保证真实 psql 可执行。
--   这仍不能防 DBA/超级用户；如需防 DBA 篡改，必须另配外部审计或 WORM 留存。
--
\set ON_ERROR_STOP on

DO $$
DECLARE
  v_canlogin boolean;
  v_inheritor text;
BEGIN
  -- (a)+(b) owner 角色必须存在且严格 NOLOGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'f3_audit_owner') THEN
    CREATE ROLE f3_audit_owner NOLOGIN;
  ELSE
    SELECT rolcanlogin INTO v_canlogin FROM pg_roles WHERE rolname = 'f3_audit_owner';
    IF v_canlogin IS DISTINCT FROM false THEN
      RAISE EXCEPTION
        'FAIL-CLOSED: f3_audit_owner already exists with LOGIN; it must be NOLOGIN';
    END IF;
  END IF;

  -- (c) 不得有任何角色（含应用账号）直接或间接继承 owner 权限。
  --     pg_auth_members(roleid, member) 语义：member 继承 roleid，故按 member 方向递归。
  SELECT r.rolname INTO v_inheritor
  FROM pg_roles r
  WHERE r.oid <> (SELECT oid FROM pg_roles WHERE rolname = 'f3_audit_owner')
    AND r.oid IN (
      WITH RECURSIVE inh AS (
        SELECT m.member AS rid
        FROM pg_auth_members m
        JOIN pg_roles rr ON rr.oid = m.roleid
        WHERE rr.rolname = 'f3_audit_owner'
        UNION
        SELECT m.member
        FROM pg_auth_members m
        JOIN inh i ON m.roleid = i.rid
      )
      SELECT rid FROM inh
    )
  LIMIT 1;
  IF v_inheritor IS NOT NULL THEN
    RAISE EXCEPTION
      'FAIL-CLOSED: role % inherits f3_audit_owner; owner privileges must not be inherited',
      v_inheritor;
  END IF;
END$$;

ALTER TABLE f3_credential_issues OWNER TO f3_audit_owner;
ALTER FUNCTION f3_credential_issues_append_only() OWNER TO f3_audit_owner;

REVOKE ALL ON f3_credential_issues FROM PUBLIC;
REVOKE UPDATE, DELETE, TRUNCATE ON f3_credential_issues FROM :"app_user";
GRANT SELECT, INSERT ON f3_credential_issues TO :"app_user";

ALTER TABLE f3_credential_issues ENABLE ALWAYS TRIGGER trg_f3_cred_no_update;
ALTER TABLE f3_credential_issues ENABLE ALWAYS TRIGGER trg_f3_cred_no_delete;
ALTER TABLE f3_credential_issues ENABLE ALWAYS TRIGGER trg_f3_cred_no_truncate;

-- 验收（应返回 app_user 仅有 SELECT/INSERT；仅 f3_audit_owner 为 owner）：
-- SELECT grantee, string_agg(privilege_type, ',') FROM information_schema.role_table_grants
--  WHERE table_name='f3_credential_issues' GROUP BY grantee;
-- 真实应用账号权限（部署阶段 4 必查，预期 true,true,false,false,false）：
-- SELECT
--   has_table_privilege(current_user,'f3_credential_issues','SELECT'),
--   has_table_privilege(current_user,'f3_credential_issues','INSERT'),
--   has_table_privilege(current_user,'f3_credential_issues','UPDATE'),
--   has_table_privilege(current_user,'f3_credential_issues','DELETE'),
--   has_table_privilege(current_user,'f3_credential_issues','TRUNCATE');
