"""Incrementally add 4th-blade payment config to the online .env.

- Never overwrites existing keys.
- Prints only key names / masked values.
- Generates a fresh PAYMENT_CREDENTIAL_SECRET if not present.
"""
import json
import os
import re
import secrets
import sys

ENV_PATH = "/opt/xcat-new/.env"

# Values injected for the TEST deployment. Quotes are handled below.
RPC_ENDPOINTS_JSON = json.dumps([
    {
        "name": "ankr",
        "url": "https://rpc.ankr.com/bsc/{API_KEY}",
        "api_key": os.environ.get("ANKR_KEY", ""),
        "headers": {},
        "enabled": True,
    }
], ensure_ascii=False)

NEW_CONFIG = {
    "BSC_RPC_ENDPOINTS": RPC_ENDPOINTS_JSON,
    "BSC_CHAIN_ID": "56",
    "BSC_WALLET_XPUB": os.environ.get("XPUB", ""),
    "BSC_WALLET_KEY_ID": "xcat_bsc_prod_v1",
    "BSC_PAYMENT_INTENT_TTL_SECONDS": "1800",
    "BSC_REQUIRED_CONFIRMATIONS": "12",
    "BSC_RPC_VERIFY_CACHE_SECONDS": "86400",
    # Phased polling (explicitly written so ops can see/tune them).
    "BSC_POLL_TIMEZONE": "Asia/Shanghai",
    "BSC_POLL_DAY_START_HOUR": "8",
    "BSC_POLL_DAY_END_HOUR": "23",
    "BSC_POLL_DAY_INTERVAL_SECONDS": "6",
    "BSC_POLL_NIGHT_INTERVAL_SECONDS": "18",
    "PAYMENT_CREDENTIAL_TTL_SECONDS": "86400",
}


def read_env(path):
    lines = []
    keys = set()
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            lines.append(line.rstrip("\n"))
            m = re.match(r"^\s*([A-Z_][A-Z0-9_]*)\s*=", line)
            if m:
                keys.add(m.group(1))
    return lines, keys


def mask(v: str) -> str:
    if not v:
        return "<empty>"
    if len(v) <= 8:
        return "***"
    return v[:4] + "***" + v[-4:]


def main():
    # Validate required injected secrets are present.
    if not os.environ.get("ANKR_KEY"):
        print("ERROR: ANKR_KEY env var missing")
        return 2
    if not os.environ.get("XPUB"):
        print("ERROR: XPUB env var missing")
        return 2

    lines, keys = read_env(ENV_PATH)
    added = []

    # PAYMENT_CREDENTIAL_SECRET: fresh strong secret, or keep if already set.
    if "PAYMENT_CREDENTIAL_SECRET" not in keys:
        NEW_CONFIG["PAYMENT_CREDENTIAL_SECRET"] = secrets.token_urlsafe(48)

    # JSON value for BSC_RPC_ENDPOINTS must be single-quoted in .env to preserve JSON.
    for k, v in NEW_CONFIG.items():
        if k in keys:
            print("SKIP_EXISTING", k)
            continue
        if k == "BSC_RPC_ENDPOINTS":
            line = f"{k}='{v}'"
        elif k == "BSC_WALLET_XPUB":
            line = f"{k}={v}"
        else:
            line = f"{k}={v}"
        lines.append(line)
        added.append(k)
        print("ADDED", k, "=", mask(v) if "SECRET" in k or "XPUB" in k or "RPC_ENDPOINTS" in k else v)

    # Ensure trailing newline.
    content = "\n".join(lines).rstrip("\n") + "\n"
    with open(ENV_PATH, "w", encoding="utf-8") as f:
        f.write(content)

    print("ADDED_COUNT=", len(added))
    print("CONFIGURE_ENV_OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
