"""XCAT-Cross licensing and configuration protection (machine-bound).

Also re-exports the existing Windows DPAPI helpers used for broker secrets.
"""
from app.security.machine import machine_code, machine_key
from app.security.license import (
    LicenseError, LicenseInfo, verify_license, issue_license, license_status,
    record_run, check_clock, generate_keypair,
    save_license_code, load_license_code,
)
from app.security.config_crypto import (
    encrypt_config, decrypt_config, decrypt_value, encrypt_value,
    load_protected_config, save_protected_config,
)
from app.security.dpapi import protect_to_str, unprotect_from_str
from app.security.gate import (
    licensing_enabled, check_license, public_key_path, bootstrap_license_path,
)

__all__ = [
    "machine_code", "machine_key",
    "LicenseError", "LicenseInfo", "verify_license", "issue_license",
    "license_status", "record_run", "check_clock", "generate_keypair",
    "save_license_code", "load_license_code",
    "encrypt_config", "decrypt_config", "decrypt_value", "encrypt_value",
    "load_protected_config", "save_protected_config",
    "protect_to_str", "unprotect_from_str",
    "licensing_enabled", "check_license", "public_key_path",
    "bootstrap_license_path",
]
