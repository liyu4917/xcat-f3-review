"""License + config encryption unit tests."""
import json
import os
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.security import (
    machine_code, generate_keypair, issue_license, verify_license,
    license_status, LicenseError, check_clock, record_run, load_license_code,
    save_license_code, encrypt_config, decrypt_config,
)
from app.security.config_crypto import encrypt_value, decrypt_value


def test_machine_code_stable_format():
    mc = machine_code()
    assert len(mc) == 19 and mc.count("-") == 3, mc
    assert machine_code() == mc


def test_license_roundtrip():
    priv, pub = generate_keypair()
    mc = machine_code()
    exp = (date.today() + timedelta(days=30)).isoformat()
    code = issue_license(priv, mc, exp)
    info = verify_license(code, pub, mc)
    assert info.expire == exp
    assert license_status(info)[0] is True
    assert "剩余" in license_status(info)[1]


def test_license_wrong_machine():
    priv, pub = generate_keypair()
    code = issue_license(priv, "AAAA-BBBB-CCCC-DDDD", "2030-01-01")
    try:
        verify_license(code, pub, machine_code())
        assert False, "should reject mismatched machine"
    except LicenseError as e:
        assert "不匹配" in str(e)


def test_license_expired():
    priv, pub = generate_keypair()
    mc = machine_code()
    code = issue_license(priv, mc, "2020-01-01", "2019-01-01")
    info = verify_license(code, pub, mc)
    ok, msg = license_status(info)
    assert not ok and "过期" in msg


def test_license_bad_signature():
    _, pub = generate_keypair()
    priv2, _ = generate_keypair()
    code = issue_license(priv2, machine_code(), "2030-01-01")
    try:
        verify_license(code, pub, machine_code())
        assert False, "should reject foreign signature"
    except LicenseError as e:
        assert "签名无效" in str(e)


def test_clock_rollback(tmp_path):
    record_run(str(tmp_path))
    # Tamper state to a future date; today < last should be rejected.
    p = tmp_path / "license_state.json"
    data = json.loads(p.read_text(encoding="utf-8"))
    data["last"] = (date.today() + timedelta(days=5)).isoformat()
    p.write_text(json.dumps(data), encoding="utf-8")
    try:
        check_clock(str(tmp_path))
        assert False, "should reject clock rollback"
    except LicenseError as e:
        assert "调回" in str(e)


def test_license_storage(tmp_path):
    save_license_code(str(tmp_path), "XCAT1.abc.def")
    assert load_license_code(str(tmp_path)) == "XCAT1.abc.def"


def test_config_encrypt_roundtrip():
    v = "wss://203.0.113.10:8766"
    enc = encrypt_value(v)
    assert enc.startswith("ENC:") and v not in enc
    assert decrypt_value(enc) == v
    # decrypt_value passes plaintext through unchanged (idempotent).
    assert decrypt_value("not-secret") == "not-secret"
    # Already-encrypted values are not double-wrapped.
    assert encrypt_value(enc) == enc


def test_config_full():
    data = {"url": "wss://1.2.3.4:8766", "token": "SECRET123",
            "master_login": 40000001, "source_id": "VPS01"}
    enc = encrypt_config(data)
    assert enc["url"].startswith("ENC:") and enc["token"].startswith("ENC:")
    assert enc["master_login"] == 40000001
    assert enc["source_id"] == "VPS01"
    dec = decrypt_config(enc)
    assert dec["url"] == "wss://1.2.3.4:8766" and dec["token"] == "SECRET123"
    assert "_xcat_encrypted" not in dec
