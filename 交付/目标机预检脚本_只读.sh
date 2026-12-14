#!/usr/bin/env bash
# F3 签发接口部署前 · 目标机只读预检（纯检查，不修改任何东西）
# 用法：在老机 43.160.218.54 上以 root 或有 sudo 的账号运行：
#   bash 目标机预检脚本_只读.sh
# 边界：不重启服务、不执行 alembic、不改 .env、不写数据库、不生成密钥。
# 目的：确认服务账号/Python/DB/依赖/备份能力，输出供部署审批使用。
# 脱敏：不打印完整 DATABASE_URL，只输出类型/主机/端口/库名；ps 不显示命令行参数。
#       （GPT 四轮 P2 修订）

set +e
echo "===== F3 部署前只读预检 $(date '+%F %T') ====="

echo; echo "--- 1. 服务运行状态 ---"
systemctl status xcat-member.service --no-pager 2>&1 | head -n 12
echo "服务主进程用户:"
systemctl show -p User xcat-member.service 2>/dev/null
systemctl show -p Group xcat-member.service 2>/dev/null
echo "实际进程账号（仅进程名，不显示命令行参数，防泄露）:"
ps -eo user,pid,comm | grep -iE 'uvicorn|gunicorn|python|xcat' | head -n 5 || echo "(none)"

echo; echo "--- 2. 程序目录与 venv ---"
ls -ld /opt/xcat-new /opt/xcat-new/venv /opt/xcat-new/.venv 2>&1
echo "venv python:"
for p in /opt/xcat-new/venv/bin/python /opt/xcat-new/.venv/bin/python; do
  [ -x "$p" ] && "$p" -c "import sys;print(sys.executable, sys.version.split()[0])"
done
echo "venv 依赖版本:"
for p in /opt/xcat-new/venv/bin/python /opt/xcat-new/.venv/bin/python; do
  if [ -x "$p" ]; then
    "$p" -c "import importlib.metadata as m
for n in ['fastapi','sqlalchemy','alembic','PyJWT','cryptography','aiosqlite','psycopg2','psycopg2-binary']:
    try: print(n, m.version(n))
    except Exception: print(n, 'MISSING')"
    break
  fi
done

echo; echo "--- 3. 数据库类型与连接（只输出类型/主机/端口/库名，不打印密码或完整 URL）---"
DBPY=""
for p in python3 /opt/xcat-new/venv/bin/python /opt/xcat-new/.venv/bin/python; do
  if command -v "$p" >/dev/null 2>&1; then DBPY="$p"; break; fi
  if [ -x "$p" ]; then DBPY="$p"; break; fi
done
if [ -f /opt/xcat-new/.env ] && [ -n "$DBPY" ]; then
  "$DBPY" - <<'PY'
val = None
try:
    with open('/opt/xcat-new/.env', encoding='utf-8') as fh:
        for line in fh:
            if line.startswith('DATABASE_URL='):
                val = line.split('=', 1)[1].strip().strip('"').strip("'")
                break
except Exception as exc:
    print("读取 .env 失败:", type(exc).__name__)
if not val:
    print("DATABASE_URL = (未设置)")
else:
    try:
        from urllib.parse import urlparse
        u = urlparse(val)
        print("数据库类型:", u.scheme or "(未知)")
        print("主机:", u.hostname or "(未指定)")
        print("端口:", u.port if u.port else "(默认)")
        print("库名:", u.path.lstrip('/') or "(未指定)")
    except Exception:
        print("DATABASE_URL = (格式无法安全解析，已隐藏；不输出完整字符串)")
PY
  echo "F3 现有配置项（只列键名与是否已设置，不输出值）:"
  grep -E '^F3_CREDENTIAL_(PRIVATE_KEY_PATH|KEY_ID|TTL_SECONDS)=' /opt/xcat-new/.env \
    | sed -E 's/^([A-Z0-9_]+)=.*$/\1 = (已设置)/' || echo "(none)"
else
  echo "WARN: /opt/xcat-new/.env 不存在或不可读（或找不到可用 python 解析）"
fi
echo "数据库容器/服务:"
systemctl is-active postgresql 2>/dev/null
docker ps --format '{{.Names}} {{.Status}}' 2>/dev/null | grep -iE 'postgres|db' || echo "(no docker or no db container)"

echo; echo "--- 4. 迁移版本（只读查询，不执行升级）---"
cd /opt/xcat-new 2>/dev/null && {
  for p in venv/bin/python .venv/bin/python; do
    [ -x "$p" ] && "$p" -m alembic current 2>&1 | head -n 5 && break
  done
}

echo; echo "--- 5. 备份能力 ---"
echo "磁盘可用:"
df -h /opt/xcat-new /root 2>/dev/null | tail -n +1
echo "既有备份目录:"
ls -ld /root/_backup_* /root/_migration_backup_* 2>/dev/null | tail -n 5
echo "postgres 客户端:"
command -v pg_dump || echo "pg_dump NOT FOUND（容器内可用 docker exec 调）"

echo; echo "--- 6. 私钥安全目录候选（只读，不创建）---"
for d in /opt/xcat-new/keys /etc/xcat /root/.xcat_keys; do
  [ -e "$d" ] && ls -ld "$d" || echo "$d (不存在，部署时创建并 chown 服务账号)"
done

echo; echo "===== 预检结束（未做任何修改）====="
