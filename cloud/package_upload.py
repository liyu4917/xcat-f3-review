"""Package the 4th-blade files that need uploading into a single tar.gz."""
import os
import tarfile

ROOT = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(ROOT, "upload_4th_blade.tar.gz")

PY_FILES = [
    "app/config.py",
    "app/main.py",
    "app/routers/payment_admin.py",
    "app/routers/payment_user.py",
    "app/routers/settlement_api.py",
    "app/services/entitlement_sync.py",
    "app/services/payment_credential.py",
    "app/services/payment_intents.py",
    "app/services/payment_orders.py",
    "app/services/payment_worker.py",
    "app/services/poll_schedule.py",
    "app/services/rpc_config.py",
]

# Upload all changed static files (local is authoritative v8).
STATIC_FILES = [
    f for f in os.listdir(os.path.join(ROOT, "app", "static"))
    if os.path.isfile(os.path.join(ROOT, "app", "static", f))
]

with tarfile.open(OUT, "w:gz") as tar:
    for rel in PY_FILES:
        p = os.path.join(ROOT, rel)
        assert os.path.exists(p), rel
        tar.add(p, arcname=rel)
    for fn in STATIC_FILES:
        rel = "app/static/" + fn
        tar.add(os.path.join(ROOT, rel), arcname=rel)

print("PACKAGED=", OUT)
print("PY_FILES=", len(PY_FILES), "STATIC_FILES=", len(STATIC_FILES))
print("SIZE=", os.path.getsize(OUT))
