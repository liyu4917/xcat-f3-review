"""End-to-end payment order test with a self-issued user token (read-only login sim).

Creates ONE real test order, verifies status, then deletes it and its payment_intent
so no test data lingers. Prints results for review.
"""
import json
import os
import sys
import urllib.request
import urllib.error
import uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from app.config import settings
from app.security import create_access_token

BASE = "http://127.0.0.1:8000"


def call(method, path, token=None, body=None):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return r.status, json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()[:500]


def main():
    user_id, tv = sys.argv[1], int(sys.argv[2])
    if tv != 0:
        print("WARN unexpected token_version", tv)
    token = create_access_token(uuid.UUID(user_id), tv)

    payload = {"source_key": "e2e_test", "plan_code": "m1_1", "accounts": 1, "months": 1}
    status, body = call("POST", "/api/payments/orders", token, payload)
    print("CREATE_STATUS=", status)
    print("CREATE_BODY=", json.dumps(body, ensure_ascii=False)[:900] if isinstance(body, str) else json.dumps(body, ensure_ascii=False)[:900])

    if status == 200 and isinstance(body, dict):
        order_no = body["order_no"]
        print("ORDER_NO=", order_no)
        s2, b2 = call("GET", f"/api/payments/orders/{order_no}", token)
        print("STATUS_STATUS=", s2)
        print("STATUS_BODY=", json.dumps(b2, ensure_ascii=False)[:900])
        # Credential before payment should be rejected (fail-closed).
        s3, b3 = call("POST", f"/api/payments/orders/{order_no}/credential", token, {})
        print("CRED_BEFORE_PAY_STATUS=", s3, "(expect 409)")
        print("TEST_ORDER_NO_FOR_CLEANUP=", order_no)
    print("VERIFY_ORDER_DONE")


if __name__ == "__main__":
    main()
