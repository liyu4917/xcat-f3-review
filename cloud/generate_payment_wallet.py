#!/usr/bin/env python3
"""Offline helper for creating a dedicated BSC payment wallet xpub.

It never connects to the network and never writes the mnemonic to disk.
The server only needs the account-level xpub (public) to derive receiving
addresses. The mnemonic / private key / xprv must stay with the owner.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from bip_utils import (
    Bip39MnemonicGenerator,
    Bip39SeedGenerator,
    Bip39WordsNum,
    Bip44,
    Bip44Changes,
    Bip44Coins,
)

ACCOUNT_PATH = "m/44'/60'/0'"
CHAIN_PATH = "m/44'/60'/0'/0"
BSC_CHAIN_ID = 56
USDT_CONTRACT = "0x55d398326f99059fF775485246999027B3197955"
USDT_DECIMALS = 18


def derive_from_mnemonic(mnemonic: str, count: int = 3) -> tuple[str, list[str]]:
    seed = Bip39SeedGenerator(mnemonic).Generate()
    account = Bip44.FromSeed(seed, Bip44Coins.ETHEREUM).Purpose().Coin().Account(0)
    xpub = account.PublicKey().ToExtended()
    addresses = [
        account.Change(Bip44Changes.CHAIN_EXT).AddressIndex(i).PublicKey().ToAddress()
        for i in range(count)
    ]
    return xpub, addresses


def verify_xpub(account_xpub: str, count: int = 3) -> list[str]:
    from app.services.hd_address_derivation import BscHdAddressDeriver

    deriver = BscHdAddressDeriver(wallet_key="xpub_check", account_xpub=account_xpub)
    return [deriver.derive(i).address for i in range(count)]


def cmd_new(_args: argparse.Namespace) -> int:
    mnemonic = str(Bip39MnemonicGenerator().FromWordsNumber(Bip39WordsNum.WORDS_NUM_24))
    xpub, addresses = derive_from_mnemonic(mnemonic)

    print("=== XCAT BSC 专用收款钱包（本地离线生成，不联网、不写盘）===")
    print()
    print("[1] 助记词：这是钱包所有权，任何人拿到都能转走收款。")
    print("    请按顺序抄在纸上并离线保管。")
    print("    绝对不要：发给我、发微信、截图、存网盘、粘贴到网页。")
    print()
    print(mnemonic)
    print()
    print("[2] xpub：这是公开信息，只用来派生收款地址，不能动用资金。")
    print("    把下面这一串发给我即可：")
    print()
    print(xpub)
    print()
    print("[3] 前 3 个收款地址（用于双方核对，不要转钱进去测试）：")
    for i, address in enumerate(addresses):
        print(f"    m/44'/60'/0'/0/{i}  ->  {address}")
    print()
    print(f"[4] 固定参数：account 级路径 {ACCOUNT_PATH}；主网 Chain ID {BSC_CHAIN_ID}")
    print(f"    USDT 合约 {USDT_CONTRACT}，精度 {USDT_DECIMALS}")
    print()
    print("[5] 正式 wallet_key_id 建议：xcat_bsc_prod_v1（测试：xcat_bsc_test_v1）")
    print("    将来归集资金要用这 24 个词恢复钱包签名；签名必须在独立环境做，不放会员服务器。")
    print()
    print("校验命令：")
    print(f'    python generate_payment_wallet.py verify "{xpub}"')
    return 0


def cmd_verify(args: argparse.Namespace) -> int:
    xpub = (args.xpub or "").strip()
    if not xpub.startswith("xpub"):
        print("XPUB_INVALID=必须是 xpub 开头的 account 级公钥")
        return 2
    try:
        addresses = verify_xpub(xpub)
    except Exception:
        print("XPUB_INVALID=校验失败：需要 m/44'/60'/0' 层级的 account 级 xpub")
        return 2
    print("XPUB_OK")
    print(f"path={CHAIN_PATH}/{{index}}")
    for i, address in enumerate(addresses):
        print(f"{i}={address}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("new", help="generate a dedicated production wallet xpub offline")
    p_verify = sub.add_parser("verify", help="verify an account-level xpub and print addresses")
    p_verify.add_argument("xpub", help="account-level xpub starting with xpub")
    args = parser.parse_args()
    if args.cmd == "new":
        return cmd_new(args)
    return cmd_verify(args)


if __name__ == "__main__":
    raise SystemExit(main())
