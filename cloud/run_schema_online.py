"""Wrapper: build missing payment tables using online .env DATABASE_URL.

Reads DATABASE_URL from /opt/xcat-new/.env, converts asyncpg scheme to psycopg2,
optionally overrides the database name (for a temp validation DB), then invokes
build_missing_payment_tables.main() logic. Never prints the password.
"""
import argparse
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))


def load_env(path="/opt/xcat-new/.env"):
    out = {}
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            out[k.strip()] = v.strip().strip('"').strip("'")
    return out


def redact(url: str) -> str:
    return re.sub(r"(://[^:]+:)[^@]+@", r"\1***@", url)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=None, help="Override database name (temp validation DB)")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--include-triggers", action="store_true")
    args = ap.parse_args()

    env = load_env()
    dsn = env["DATABASE_URL"]
    dsn = dsn.replace("postgresql+asyncpg://", "postgresql+psycopg2://")
    dsn = dsn.replace("postgresql://", "postgresql+psycopg2://")
    if args.db:
        # Replace the trailing /dbname (before any query params) with target DB.
        dsn = re.sub(r"/([^/?]+)(\?|$)", f"/{args.db}\\2", dsn, count=1)
    print("TARGET_DSN=", redact(dsn))

    import build_missing_payment_tables as b
    # Reconstruct argv for the builder.
    argv = ["build_missing_payment_tables.py", "--dsn", dsn]
    if args.apply:
        argv.append("--apply")
    if args.include_triggers:
        argv.append("--include-triggers")
    saved = sys.argv
    sys.argv = argv
    try:
        rc = b.main()
    finally:
        sys.argv = saved
    return rc


if __name__ == "__main__":
    sys.exit(main())
