"""Local verification of build_missing_payment_tables DDL generation (no DB needed)."""
import os
import sys

os.environ.setdefault("DATABASE_URL", "sqlite+aiosqlite:///:memory:")
os.environ.setdefault("SECRET_KEY", "test-key")
sys.path.insert(0, ".")

from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable
import build_missing_payment_tables as m

print("ORM_TABLES=", m.ORM_TABLES)
missing = [t for t in m.ORM_TABLES if t not in m.Base.metadata.tables]
print("MISSING_IN_METADATA=", missing)
assert not missing, missing

removed = m.strip_external_fks()
print("STRIPPED=", removed)
assert len(removed) >= 3, removed

dialect = postgresql.dialect()
for name in m.ORM_TABLES:
    t = m.Base.metadata.tables[name]
    ddl = str(CreateTable(t).compile(dialect=dialect))
    # Ensure no leftover external-table references.
    for ext in ("providers", "signal_sources", "provider_agreements"):
        assert ext not in ddl, f"{name} still references {ext}"
    print(f"DDL_OK {name}: {len(t.columns)} cols, {len(ddl)} chars")

# Verify runtime DDL statements parse into sane pieces.
for name, ddl in m.RUNTIME_DDL:
    stmts = m.split_statements(ddl)
    assert stmts and all("CREATE TABLE" in s or "CREATE INDEX" in s for s in stmts), name
    print(f"RUNTIME_DDL_OK {name}: {len(stmts)} statements")

# Verify append-only trigger blob splits into whole DO blocks (no broken semicolons).
trig_stmts = m.split_statements(m.APPEND_ONLY_DDL)
assert len(trig_stmts) == 2, len(trig_stmts)
print("TRIGGER_DDL_OK: %d DO blocks" % len(trig_stmts))
print("VERIFY_BUILD_TABLES_OK")
