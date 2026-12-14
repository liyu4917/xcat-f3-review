"""Read-only verification of online payment worker via a self-issued admin token."""
import json
import os
import sys
import urllib.request
import uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from app.config import settings
from app.routers.admin_auth import create_admin_access_token


def main():
    admin_id = sys.argv[1]
    token = create_admin_access_token(uuid.UUID(admin_id))
    base = "http://127.0.0.1:8000"

    def get(path):
        req = urllib.request.Request(base + path, headers={"Authorization": f"Bearer {token}"})
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, json.loads(r.read().decode())

    for path in [
        "/api/admin/payments/worker-status",
        "/api/admin/payments/chain-health",
    ]:
        try:
            status, body = get(path)
            print(path, "->", status)
            print(json.dumps(body, ensure_ascii=False, indent=2)[:800])
        except Exception as e:
            print(path, "ERROR", type(e).__name__, str(e)[:200])
    print("VERIFY_WORKER_DONE")


if __name__ == "__main__":
    main()
