#!/usr/bin/env bash
# F3 credential deployment verification: READ ONLY.
# Run on 43.160.218.54 after entering the deployed application directory:
#   cd /opt/xcat-new && bash /path/to/F3线上哈希核对_只读.sh
# This script does not read or print private-key contents, does not alter files,
# does not run migrations, does not restart services, and does not write to DB.

set -u
APP_ROOT="${APP_ROOT:-/opt/xcat-new}"
cd "$APP_ROOT" || { echo "FAIL: app root unavailable"; exit 2; }

declare -A EXPECTED=(
  ["app/config.py"]="69e8675ca47c0f4ee26ec39cb037f371e060f01e1147b9981a14b3eb08671d28"
  ["app/f3_credential_guard.py"]="9c3eeb9ae2017cca0baab38905efff578740a75a86c0e32a628aed07d24c4b7a"
  ["app/f3_credential_models.py"]="609ec678d9e5875779d331ac557dd86a72e7a5bf439eddf022be8f2f60f59bab"
  ["app/main.py"]="bb7df0ea9472b49f03d342938254e63c316a0f454645e43c1cccaab515ff64ee"
  ["app/routers/f3_credential.py"]="6bb5abfa0ef5e6c8190ead7a8bc0995c65abc2c8b7cfb58fc55f02874db71a76"
  ["app/services/f3_credential.py"]="e4347441bc6f64a42b240d8a37e21a4d3697abe614ba8fa23fd79fae54379879"
  ["alembic/versions/0005_f3_credential_issues.py"]="4545926ae01bc84d05ea9e270bbc6584366064896fc15d9a6291583285e5f3d3"
)

echo "===== F3 online deployment hash check (READ ONLY) ====="
echo "APP_ROOT=$APP_ROOT"
echo "EXPECTED_SOURCE_COMMIT=cef9ae19aa08a9fc30fd4c7b4cb326347db913f4"
PASS=0
FAIL=0
for path in "${!EXPECTED[@]}"; do
  if [ ! -f "$path" ]; then
    echo "MISSING $path"
    FAIL=$((FAIL+1))
    continue
  fi
  actual="$(sha256sum "$path" | awk '{print $1}')"
  size="$(stat -c '%s' "$path" 2>/dev/null || wc -c < "$path")"
  if [ "$actual" = "${EXPECTED[$path]}" ]; then
    echo "MATCH   $path sha256=$actual bytes=$size"
    PASS=$((PASS+1))
  else
    echo "MISMATCH $path expected=${EXPECTED[$path]} actual=$actual bytes=$size"
    FAIL=$((FAIL+1))
  fi
done

echo
echo "--- F3 key material metadata only (no contents) ---"
python3 - <<'PY'
from pathlib import Path
import os, stat, sys
env_path = Path(".env")
values = {}
if env_path.is_file():
    for line in env_path.read_text(encoding="utf-8", errors="replace").splitlines():
        if line.startswith("F3_CREDENTIAL_PRIVATE_KEY_PATH="):
            values["key_path"] = line.split("=", 1)[1].strip().strip("\"'")
        elif line.startswith("F3_CREDENTIAL_KEY_ID="):
            values["kid_set"] = bool(line.split("=", 1)[1].strip())
        elif line.startswith("F3_CREDENTIAL_TTL_SECONDS="):
            values["ttl_set"] = bool(line.split("=", 1)[1].strip())
key_path = values.get("key_path", "")
print("F3_CREDENTIAL_KEY_ID_SET=" + str(values.get("kid_set", False)))
print("F3_CREDENTIAL_TTL_SET=" + str(values.get("ttl_set", False)))
if not key_path:
    print("PRIVATE_KEY_PATH_CONFIGURED=False")
else:
    p = Path(key_path)
    print("PRIVATE_KEY_PATH_CONFIGURED=True")
    print("PRIVATE_KEY_FILE_EXISTS=" + str(p.is_file()))
    if p.is_file():
        mode = stat.S_IMODE(p.stat().st_mode)
        print("PRIVATE_KEY_MODE=" + oct(mode))
        print("PRIVATE_KEY_MODE_0600=" + str(mode == 0o600))
public_ring = Path("keys/public_keyring.json")
print("PUBLIC_KEYRING_EXISTS=" + str(public_ring.is_file()))
ok = (
    bool(values.get("kid_set")) and bool(values.get("ttl_set"))
    and bool(key_path) and Path(key_path).is_file()
    and stat.S_IMODE(Path(key_path).stat().st_mode) == 0o600
    and public_ring.is_file()
)
sys.exit(0 if ok else 1)
PY
if [ "$?" -ne 0 ]; then
  echo "KEY_METADATA_CHECK=FAIL"
  FAIL=$((FAIL+1))
else
  echo "KEY_METADATA_CHECK=PASS"
fi

echo
echo "--- PostgreSQL migration and audit trigger (read only) ---"
DB_URL=""
if [ -f .env ]; then
  DB_URL="$(python3 - <<'PY'
from pathlib import Path
for line in Path(".env").read_text(encoding="utf-8", errors="replace").splitlines():
    if line.startswith("DATABASE_URL="):
        print(line.split("=",1)[1].strip().strip("\"'"))
        break
PY
)"
fi
if [ -z "$DB_URL" ]; then
  echo "DB_CHECK=FAIL (DATABASE_URL unavailable in .env)"
  FAIL=$((FAIL+1))
else
  DB_URL="${DB_URL/postgresql+asyncpg:\/\//postgresql:\/\/}"
  VERSION="$(psql "$DB_URL" -Atqc "SELECT version_num FROM alembic_version" 2>/dev/null || true)"
  echo "ALEMBIC_VERSION=${VERSION:-UNAVAILABLE}"
  TRIGGERS="$(psql "$DB_URL" -Atqc "SELECT count(*) FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid WHERE c.relname='f3_credential_issues' AND NOT t.tgisinternal AND t.tgenabled='A'" 2>/dev/null || true)"
  echo "F3_ENABLE_ALWAYS_TRIGGER_COUNT=${TRIGGERS:-UNAVAILABLE}"
  if [ "$VERSION" = "0005" ] && [ "$TRIGGERS" = "3" ]; then
    echo "DB_CHECK=PASS"
  else
    echo "DB_CHECK=FAIL"
    FAIL=$((FAIL+1))
  fi
fi

echo
echo "HASH_MATCHES=$PASS"
echo "FAILURES=$FAIL"
if [ "$FAIL" -eq 0 ]; then
  echo "RESULT=HASH_AND_METADATA_CHECK_PASS (does not prove service behavior or deployment history)"
else
  echo "RESULT=FAIL"
  exit 1
fi
