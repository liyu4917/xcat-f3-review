"""Watch-only BIP44 Ethereum address derivation for BSC payment intents.

This module accepts an account-level public extended key only. It never accepts
or stores a mnemonic, seed, xprv, or signing key.
"""
from __future__ import annotations

import re
from dataclasses import dataclass

from bip_utils import Bip44, Bip44Changes, Bip44Coins, Bip44Levels


_ADDRESS_RE = re.compile(r"^0x[a-fA-F0-9]{40}$")
_WALLET_KEY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_ACCOUNT_PATH = "m/44'/60'/0'"
_DERIVATION_PATH = "m/44'/60'/0'/0"
_MAX_NON_HARDENED_INDEX = (1 << 31) - 1


class AddressDerivationError(ValueError):
    """Safe, non-secret-bearing address derivation error."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class DerivedBscAddress:
    wallet_key: str
    derivation_path: str
    derivation_index: int
    address: str


class BscHdAddressDeriver:
    """Derive BSC/EVM addresses from an Ethereum account-level xpub.

    Expected xpub depth: m/44'/60'/0' (BIP44 account level).
    Derived path: m/44'/60'/0'/0/{index} (external receiving chain).
    """

    def __init__(self, *, wallet_key: str, account_xpub: str):
        if not isinstance(wallet_key, str) or not _WALLET_KEY_RE.fullmatch(wallet_key):
            raise AddressDerivationError("invalid_wallet_key")
        if not isinstance(account_xpub, str):
            raise AddressDerivationError("invalid_account_xpub")
        # Mainnet account-level xpub only. Explicitly reject xprv and testnet
        # extended keys before passing input to the cryptographic library.
        if not account_xpub.startswith("xpub") or len(account_xpub) > 128:
            raise AddressDerivationError("public_account_xpub_required")

        try:
            account = Bip44.FromExtendedKey(account_xpub, Bip44Coins.ETHEREUM)
            if not account.IsPublicOnly():
                raise AddressDerivationError("public_account_xpub_required")
            if account.Level() != Bip44Levels.ACCOUNT:
                raise AddressDerivationError("account_xpub_depth_mismatch")
        except AddressDerivationError:
            raise
        except Exception:
            # Never include the supplied xpub in exception text or logs.
            raise AddressDerivationError("invalid_account_xpub") from None

        self._wallet_key = wallet_key
        self._account = account

    @property
    def wallet_key(self) -> str:
        return self._wallet_key

    @property
    def derivation_path(self) -> str:
        return _DERIVATION_PATH

    def derive(self, index: int) -> DerivedBscAddress:
        if isinstance(index, bool) or not isinstance(index, int):
            raise AddressDerivationError("invalid_derivation_index")
        if index < 0 or index > _MAX_NON_HARDENED_INDEX:
            raise AddressDerivationError("derivation_index_out_of_range")

        try:
            address = (
                self._account
                .Change(Bip44Changes.CHAIN_EXT)
                .AddressIndex(index)
                .PublicKey()
                .ToAddress()
            )
        except Exception:
            raise AddressDerivationError("address_derivation_failed") from None

        if not isinstance(address, str) or not _ADDRESS_RE.fullmatch(address):
            raise AddressDerivationError("invalid_derived_address")

        return DerivedBscAddress(
            wallet_key=self._wallet_key,
            derivation_path=_DERIVATION_PATH,
            derivation_index=index,
            address=address,
        )

    def __repr__(self) -> str:
        return (
            "BscHdAddressDeriver("
            f"wallet_key={self._wallet_key!r}, account_xpub=[REDACTED])"
        )
