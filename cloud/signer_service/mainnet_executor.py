"""BSC mainnet-only C5 transaction executor.

Chain ID 56 only. No private key is accepted from the environment or caller.
Signing is delegated to an isolated KMS-backed key provider. The database
ledger persists the exact transaction intent/hash/nonce before any broadcast.
"""
from __future__ import annotations

import base64
import json
import os
import re
from dataclasses import dataclass
from typing import Protocol
from uuid import UUID, uuid4

import psycopg2
import psycopg2.extras
from eth_account import Account
from web3 import Web3
from web3.exceptions import TransactionNotFound

from cloud.app.services.bsc_scanner import BSC_BSC_USD_CONTRACT, BSC_CHAIN_ID

_ADDRESS = re.compile(r"^0x[a-fA-F0-9]{40}$")
_HASH = re.compile(r"^0x[a-fA-F0-9]{64}$")
_INTENT_HASH = re.compile(r"^[a-fA-F0-9]{64}$")
_TRANSFER_SELECTOR = bytes.fromhex("a9059cbb")
MAINNET_CHAIN_ID = 56
MIN_MAINNET_CONFIRMATIONS = 15


class MainnetExecutionDenied(RuntimeError):
    """Fail-closed mainnet execution error."""


@dataclass(frozen=True)
class MainnetConfig:
    rpc_url: str
    treasury_address: str
    collector_allowlist: frozenset[str]
    max_gas_amount_wei: int
    max_sweep_amount_atomic: int
    max_fee_wei: int
    min_confirmations: int = MIN_MAINNET_CONFIRMATIONS
    broadcast_enabled: bool = False
    chain_id: int = MAINNET_CHAIN_ID
    token_contract: str = BSC_BSC_USD_CONTRACT

    @classmethod
    def from_environment(cls):
        try:
            config = cls(
                rpc_url=os.environ.get("XCAT_MAINNET_RPC_URL", "").strip(),
                treasury_address=os.environ.get("XCAT_MAINNET_TREASURY_ADDRESS", "").strip(),
                collector_allowlist=frozenset(
                    x.strip().lower()
                    for x in os.environ.get("XCAT_MAINNET_COLLECTOR_ALLOWLIST", "").split(",")
                    if x.strip()
                ),
                max_gas_amount_wei=int(os.environ.get("XCAT_MAINNET_MAX_GAS_AMOUNT_WEI", "0")),
                max_sweep_amount_atomic=int(os.environ.get("XCAT_MAINNET_MAX_SWEEP_AMOUNT_ATOMIC", "0")),
                max_fee_wei=int(os.environ.get("XCAT_MAINNET_MAX_FEE_WEI", "0")),
                min_confirmations=int(os.environ.get("XCAT_MAINNET_MIN_CONFIRMATIONS", "15")),
                broadcast_enabled=os.environ.get("XCAT_MAINNET_BROADCAST_ENABLED", "false").lower() == "true",
                chain_id=int(os.environ.get("XCAT_MAINNET_CHAIN_ID", "56")),
            )
        except ValueError as exc:
            raise MainnetExecutionDenied("invalid_mainnet_configuration") from exc
        config.validate()
        return config

    def validate(self):
        if self.chain_id != MAINNET_CHAIN_ID:
            raise MainnetExecutionDenied("mainnet_executor_only_chain_56")
        if not self.rpc_url:
            raise MainnetExecutionDenied("mainnet_rpc_required")
        if self.rpc_url.startswith("http://") and not any(
            host in self.rpc_url for host in ("127.0.0.1", "localhost")
        ):
            raise MainnetExecutionDenied("mainnet_rpc_requires_https")
        if not _ADDRESS.fullmatch(self.treasury_address or ""):
            raise MainnetExecutionDenied("mainnet_treasury_address_required")
        if not self.collector_allowlist or any(
            not _ADDRESS.fullmatch(x) for x in self.collector_allowlist
        ):
            raise MainnetExecutionDenied("mainnet_collector_allowlist_required")
        if min(self.max_gas_amount_wei, self.max_sweep_amount_atomic, self.max_fee_wei) <= 0:
            raise MainnetExecutionDenied("mainnet_amount_and_fee_caps_required")
        if self.min_confirmations < MIN_MAINNET_CONFIRMATIONS:
            raise MainnetExecutionDenied("mainnet_confirmation_depth_below_policy")
        if self.token_contract.lower() != BSC_BSC_USD_CONTRACT.lower():
            raise MainnetExecutionDenied("mainnet_token_contract_is_fixed")


@dataclass(frozen=True)
class AuthorizedMainnetIntent:
    operation_type: str
    operation_id: UUID
    intent_hash: str
    policy_version: str
    transaction_intent: dict


@dataclass(frozen=True)
class MainnetExecution:
    execution_id: UUID
    tx_hash: str
    nonce: int
    transaction_payload: dict
    status: str


class MainnetLedger(Protocol):
    def get_existing(self, intent: AuthorizedMainnetIntent): ...
    def get_execution(self, execution_id: UUID): ...
    def reserve(self, intent, tx_hash: str, nonce: int, payload: dict): ...
    def mark_broadcast(self, execution_id: UUID): ...
    def mark_receipt(self, execution_id: UUID, status: int, block_number: int, block_hash: str): ...
    def mark_confirmed(self, execution_id: UUID): ...
    def mark_manual_review(self, execution_id: UUID, reason: str, evidence: dict | None = None): ...


class MainnetKeyProvider(Protocol):
    def sign(self, *, operation_type: str, operation_id: UUID, sender: str, tx: dict) -> bytes: ...


class KmsHdKeyProvider:
    """Decrypts KMS-encrypted key material only inside the isolated signer.

    Gas uses a separately encrypted Treasury private key. Sweep derives the
    payment address child key from the KMS-encrypted account-level xprv and the
    persisted payment_intent wallet_key/derivation_index. Plaintext is not
    persisted or logged.
    """
    def __init__(self, *, kms_client, kms_key_id: str, treasury_ciphertext_b64: str,
                 wallet_xprv_ciphertexts: dict[str, str], readonly_connection_factory):
        self.kms = kms_client
        self.kms_key_id = kms_key_id
        self.treasury_ciphertext_b64 = treasury_ciphertext_b64
        self.wallet_xprv_ciphertexts = dict(wallet_xprv_ciphertexts)
        self.readonly_connection_factory = readonly_connection_factory
        if not kms_key_id or not treasury_ciphertext_b64 or not self.wallet_xprv_ciphertexts:
            raise MainnetExecutionDenied("kms_mainnet_key_material_not_configured")

    @classmethod
    def from_environment(cls, readonly_connection_factory):
        try:
            import boto3
            region = os.environ.get("AWS_REGION", "").strip()
            key_id = os.environ.get("XCAT_MAINNET_KMS_KEY_ID", "").strip()
            treasury_cipher = os.environ.get("XCAT_MAINNET_TREASURY_KEY_CIPHERTEXT_B64", "").strip()
            wallet_map = json.loads(os.environ.get("XCAT_MAINNET_WALLET_XPRV_CIPHERTEXTS_JSON", "{}"))
            if not isinstance(wallet_map, dict) or not all(
                isinstance(k, str) and isinstance(v, str) for k, v in wallet_map.items()
            ):
                raise ValueError("invalid_wallet_ciphertext_map")
            return cls(
                kms_client=boto3.client("kms", region_name=region or None),
                kms_key_id=key_id,
                treasury_ciphertext_b64=treasury_cipher,
                wallet_xprv_ciphertexts=wallet_map,
                readonly_connection_factory=readonly_connection_factory,
            )
        except MainnetExecutionDenied:
            raise
        except Exception as exc:
            raise MainnetExecutionDenied("kms_mainnet_key_provider_configuration_invalid") from exc

    def _decrypt(self, encoded: str) -> bytes:
        try:
            ciphertext = base64.b64decode(encoded, validate=True)
            result = self.kms.decrypt(CiphertextBlob=ciphertext, KeyId=self.kms_key_id)
            plaintext = result["Plaintext"]
            if not isinstance(plaintext, bytes) or not plaintext:
                raise ValueError("empty_plaintext")
            return plaintext
        except Exception as exc:
            raise MainnetExecutionDenied("kms_key_decryption_failed") from exc

    def _sweep_key(self, operation_id: UUID, expected_sender: str) -> bytes:
        conn = self.readonly_connection_factory()
        try:
            conn.set_session(readonly=True, autocommit=False)
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT pi.wallet_key, pi.derivation_index, pi.receive_address
                    FROM payment_sweep_jobs j
                    JOIN payment_intents pi ON pi.id=j.payment_intent_id
                    WHERE j.id=%s AND j.status IN ('signing','broadcasting','confirming')
                """, (str(operation_id),))
                row = cur.fetchone()
                if row is None:
                    raise MainnetExecutionDenied("mainnet_sweep_payment_address_missing")
                wallet_key, derivation_index, receive_address = row
                if str(receive_address).lower() != expected_sender.lower():
                    raise MainnetExecutionDenied("mainnet_sweep_sender_payment_address_mismatch")
                ciphertext = self.wallet_xprv_ciphertexts.get(str(wallet_key))
                if not ciphertext:
                    raise MainnetExecutionDenied("mainnet_wallet_xprv_not_configured")
        finally:
            conn.rollback()
            conn.close()

        plaintext = self._decrypt(ciphertext)
        try:
            from bip_utils import Bip44, Bip44Changes, Bip44Coins, Bip44Levels
            xprv = plaintext.decode("ascii")
            if not xprv.startswith("xprv"):
                raise ValueError("not_account_xprv")
            account = Bip44.FromExtendedKey(xprv, Bip44Coins.ETHEREUM)
            if account.IsPublicOnly() or account.Level() != Bip44Levels.ACCOUNT:
                raise ValueError("wrong_xprv_depth")
            child = account.Change(Bip44Changes.CHAIN_EXT).AddressIndex(int(derivation_index))
            private_key = child.PrivateKey().Raw().ToBytes()
            derived = Account.from_key(private_key)
            if derived.address.lower() != expected_sender.lower():
                raise ValueError("derived_address_mismatch")
            return private_key
        except Exception as exc:
            raise MainnetExecutionDenied("mainnet_hd_child_key_derivation_failed") from exc
        finally:
            plaintext = b"\x00" * len(plaintext)

    def _treasury_key(self, expected_sender: str) -> bytes:
        plaintext = self._decrypt(self.treasury_ciphertext_b64)
        try:
            key = plaintext.strip()
            if len(key) == 64:
                key = bytes.fromhex(key.decode("ascii"))
            account = Account.from_key(key)
            if account.address.lower() != expected_sender.lower():
                raise MainnetExecutionDenied("mainnet_treasury_key_address_mismatch")
            return key
        except MainnetExecutionDenied:
            raise
        except Exception as exc:
            raise MainnetExecutionDenied("mainnet_treasury_key_invalid") from exc
        finally:
            plaintext = b"\x00" * len(plaintext)

    def sign(self, *, operation_type: str, operation_id: UUID, sender: str, tx: dict) -> bytes:
        key = (
            self._treasury_key(sender) if operation_type == "gas"
            else self._sweep_key(operation_id, sender)
        )
        try:
            signed = Account.from_key(key).sign_transaction(tx)
            return bytes(signed.raw_transaction)
        except Exception as exc:
            raise MainnetExecutionDenied("mainnet_transaction_signing_failed") from exc
        finally:
            key = b"\x00" * len(key)


class MainnetExecutor:
    def __init__(self, config: MainnetConfig, web3: Web3,
                 ledger: MainnetLedger, key_provider: MainnetKeyProvider):
        config.validate()
        self.config, self.web3, self.ledger, self.key_provider = config, web3, ledger, key_provider

    def _validate(self, intent: AuthorizedMainnetIntent):
        if intent.operation_type not in {"gas", "sweep"}:
            raise MainnetExecutionDenied("unsupported_mainnet_operation")
        if not _INTENT_HASH.fullmatch(intent.intent_hash or ""):
            raise MainnetExecutionDenied("invalid_mainnet_intent_hash")
        payload = intent.transaction_intent
        if not isinstance(payload, dict) or int(payload.get("chain_id", 0)) != MAINNET_CHAIN_ID:
            raise MainnetExecutionDenied("mainnet_intent_chain_mismatch")
        if payload.get("operation_type") != intent.operation_type:
            raise MainnetExecutionDenied("mainnet_intent_operation_mismatch")
        if str(payload.get("operation_id")) != str(intent.operation_id):
            raise MainnetExecutionDenied("mainnet_intent_id_mismatch")
        sender = payload.get("from", "")
        recipient = payload.get("to") if intent.operation_type == "gas" else payload.get("recipient")
        if not _ADDRESS.fullmatch(sender or "") or not _ADDRESS.fullmatch(recipient or ""):
            raise MainnetExecutionDenied("mainnet_intent_address_invalid")
        if intent.operation_type == "gas":
            amount = int(payload.get("value_atomic", "0"))
            if sender.lower() != self.config.treasury_address.lower():
                raise MainnetExecutionDenied("mainnet_gas_sender_not_treasury")
            if amount <= 0 or amount > self.config.max_gas_amount_wei:
                raise MainnetExecutionDenied("mainnet_gas_amount_outside_policy")
        else:
            amount = int(payload.get("amount_atomic", "0"))
            if payload.get("token_contract", "").lower() != self.config.token_contract.lower():
                raise MainnetExecutionDenied("mainnet_sweep_token_mismatch")
            if recipient.lower() not in self.config.collector_allowlist:
                raise MainnetExecutionDenied("mainnet_sweep_collector_not_allowlisted")
            if amount <= 0 or amount > self.config.max_sweep_amount_atomic:
                raise MainnetExecutionDenied("mainnet_sweep_amount_outside_policy")
        fee_limit = int(payload.get("fee_limit_wei", "0"))
        nonce = payload.get("nonce")
        if fee_limit <= 0 or fee_limit > self.config.max_fee_wei:
            raise MainnetExecutionDenied("mainnet_fee_limit_outside_policy")
        if type(nonce) is not int or nonce < 0:
            raise MainnetExecutionDenied("mainnet_nonce_invalid")
        return sender, recipient, amount, fee_limit, nonce

    def _sign(self, intent, tx):
        raw = self.key_provider.sign(
            operation_type=intent.operation_type,
            operation_id=intent.operation_id,
            sender=tx["from"],
            tx={k: v for k, v in tx.items() if k != "from"},
        )
        if not isinstance(raw, bytes) or not raw:
            raise MainnetExecutionDenied("mainnet_signer_returned_empty_raw_transaction")
        return raw

    def _broadcast(self, execution: MainnetExecution, intent: AuthorizedMainnetIntent):
        if execution.status == "manual_review":
            raise MainnetExecutionDenied("manual_review_blocks_mainnet_broadcast")
        if execution.status in {"broadcast", "confirming", "confirmed"}:
            return execution
        tx = dict(execution.transaction_payload["transaction"])
        tx["from"] = execution.transaction_payload["sender"]
        raw = self._sign(intent, tx)
        calculated_hash = Web3.to_hex(Web3.keccak(raw))
        if calculated_hash.lower() != execution.tx_hash.lower():
            raise MainnetExecutionDenied("mainnet_persisted_transaction_hash_mismatch")
        try:
            observed = self.web3.eth.send_raw_transaction(raw)
            if Web3.to_hex(observed).lower() != execution.tx_hash.lower():
                raise MainnetExecutionDenied("mainnet_rpc_returned_different_tx_hash")
        except MainnetExecutionDenied:
            raise
        except Exception:
            try:
                self.web3.eth.get_transaction(execution.tx_hash)
            except TransactionNotFound:
                raise MainnetExecutionDenied("mainnet_broadcast_uncertain_same_hash_retry_only")
            except Exception as exc:
                raise MainnetExecutionDenied("mainnet_broadcast_lookup_failed") from exc
        self.ledger.mark_broadcast(execution.execution_id)
        return self.ledger.get_execution(execution.execution_id)

    def execute(self, intent: AuthorizedMainnetIntent):
        sender, recipient, amount, fee_limit, nonce = self._validate(intent)
        if int(self.web3.eth.chain_id) != MAINNET_CHAIN_ID:
            raise MainnetExecutionDenied("mainnet_rpc_chain_id_mismatch")
        if not self.config.broadcast_enabled:
            raise MainnetExecutionDenied("mainnet_broadcast_disabled")
        existing = self.ledger.get_existing(intent)
        if existing is not None:
            return self._broadcast(existing, intent)

        gas_price = int(self.web3.eth.gas_price)
        if gas_price <= 0:
            raise MainnetExecutionDenied("mainnet_gas_price_invalid")
        if intent.operation_type == "gas":
            tx = {
                "chainId": MAINNET_CHAIN_ID, "nonce": nonce,
                "to": Web3.to_checksum_address(recipient), "value": amount,
                "gas": 21000, "gasPrice": gas_price,
            }
        else:
            data = (
                _TRANSFER_SELECTOR + b"\x00" * 12
                + bytes.fromhex(recipient[2:])
                + amount.to_bytes(32, "big")
            )
            tx = {
                "chainId": MAINNET_CHAIN_ID, "nonce": nonce,
                "to": Web3.to_checksum_address(self.config.token_contract),
                "value": 0, "gas": 65000, "gasPrice": gas_price,
                "data": "0x" + data.hex(),
            }
            tx["gas"] = int(self.web3.eth.estimate_gas({
                "from": sender, "to": tx["to"], "value": 0, "data": tx["data"],
            }))
        if int(tx["gas"]) * gas_price > fee_limit:
            raise MainnetExecutionDenied("mainnet_estimated_fee_exceeds_cap")
        tx["from"] = sender
        raw = self._sign(intent, tx)
        tx_hash = Web3.to_hex(Web3.keccak(raw))
        payload = {
            "chain_id": MAINNET_CHAIN_ID, "sender": sender, "recipient": recipient,
            "amount_atomic": str(amount), "transaction": {
                k: (str(v) if k in {"value", "gasPrice"} else v)
                for k, v in tx.items() if k != "from"
            },
            "fee_limit_wei": str(fee_limit), "policy_version": intent.policy_version,
        }
        reserved = self.ledger.reserve(intent, tx_hash, nonce, payload)
        if reserved.tx_hash.lower() != tx_hash.lower():
            raise MainnetExecutionDenied("mainnet_reserved_tx_hash_mismatch")
        return self._broadcast(reserved, intent)

    def observe_receipt(self, tx_hash: str, execution_id: UUID):
        if not _HASH.fullmatch(tx_hash or ""):
            raise MainnetExecutionDenied("invalid_mainnet_transaction_hash")
        execution = self.ledger.get_execution(execution_id)
        if execution.tx_hash.lower() != tx_hash.lower():
            raise MainnetExecutionDenied("mainnet_receipt_hash_ledger_mismatch")
        if execution.status in {"confirmed", "manual_review"}:
            return {"status": execution.status, "tx_hash": tx_hash}
        if execution.status not in {"broadcast", "confirming"}:
            raise MainnetExecutionDenied("mainnet_execution_not_observable")
        try:
            receipt = self.web3.eth.get_transaction_receipt(tx_hash)
        except TransactionNotFound:
            return {"status": "pending", "tx_hash": tx_hash}
        status = int(receipt["status"])
        block_number = int(receipt["blockNumber"])
        block_hash = Web3.to_hex(receipt["blockHash"])
        self.ledger.mark_receipt(execution_id, status, block_number, block_hash)
        if status != 1:
            return {"status": "manual_review", "reason": "mainnet_receipt_failed", "tx_hash": tx_hash}

        payload = execution.transaction_payload
        transaction = self.web3.eth.get_transaction(tx_hash)
        if str(transaction["from"]).lower() != payload["sender"].lower():
            self.ledger.mark_manual_review(execution_id, "mainnet_transaction_sender_mismatch", {"tx_hash": tx_hash})
            return {"status": "manual_review", "reason": "mainnet_transaction_sender_mismatch"}
        if payload["transaction"].get("data", "0x") != "0x":
            expected = bytes.fromhex(payload["transaction"]["data"][2:])
            if len(expected) != 68 or expected[:4] != _TRANSFER_SELECTOR:
                self.ledger.mark_manual_review(execution_id, "mainnet_transfer_calldata_invalid", {"tx_hash": tx_hash})
                return {"status": "manual_review", "reason": "mainnet_transfer_calldata_invalid"}
            recipient_topic = b"\x00" * 12 + expected[16:36]
            sender_topic = b"\x00" * 12 + bytes.fromhex(payload["sender"][2:])
            expected_amount = int.from_bytes(expected[36:68], "big")
            transfer_topic = Web3.keccak(text="Transfer(address,address,uint256)")
            match = False
            for log in receipt.get("logs", []):
                topics = log.get("topics", [])
                if len(topics) != 3:
                    continue
                as_bytes = lambda x: bytes.fromhex(x[2:]) if isinstance(x, str) else bytes(x)
                log_data = log.get("data", "0x0")
                observed_amount = int(str(log_data), 16) if isinstance(log_data, str) else int.from_bytes(bytes(log_data), "big")
                if (
                    str(log.get("address", "")).lower() == self.config.token_contract.lower()
                    and as_bytes(topics[0]) == transfer_topic
                    and as_bytes(topics[1]) == sender_topic
                    and as_bytes(topics[2]) == recipient_topic
                    and observed_amount == expected_amount
                ):
                    match = True
                    break
            if not match:
                self.ledger.mark_manual_review(execution_id, "mainnet_bep20_transfer_event_mismatch", {"tx_hash": tx_hash})
                return {"status": "manual_review", "reason": "mainnet_bep20_transfer_event_mismatch"}
        else:
            if (
                str(transaction["to"]).lower() != str(payload["transaction"]["to"]).lower()
                or int(transaction["value"]) != int(payload["transaction"]["value"])
            ):
                self.ledger.mark_manual_review(execution_id, "mainnet_native_transfer_mismatch", {"tx_hash": tx_hash})
                return {"status": "manual_review", "reason": "mainnet_native_transfer_mismatch"}

        canonical = Web3.to_hex(self.web3.eth.get_block(block_number)["hash"])
        if canonical.lower() != block_hash.lower():
            self.ledger.mark_manual_review(execution_id, "mainnet_receipt_block_not_canonical", {
                "tx_hash": tx_hash, "receipt_block_hash": block_hash, "canonical_block_hash": canonical,
            })
            return {"status": "manual_review", "reason": "mainnet_receipt_block_not_canonical"}
        confirmations = int(self.web3.eth.block_number) - block_number + 1
        if confirmations >= self.config.min_confirmations:
            self.ledger.mark_confirmed(execution_id)
        return {
            "status": "confirming" if confirmations < self.config.min_confirmations else "confirmed",
            "tx_hash": tx_hash, "block_number": block_number, "confirmations": confirmations,
        }


class PostgresMainnetLedger(MainnetLedger):
    """Atomic mainnet execution ledger + payment job status writeback."""
    def __init__(self, connection_factory, actor="xcat-mainnet-signer"):
        self.connection_factory, self.actor = connection_factory, actor

    def _row(self, cur, execution_id):
        cur.execute("""
            SELECT id,tx_hash,nonce,transaction_payload,status
            FROM signer_mainnet_execution_attempts WHERE id=%s
        """, (str(execution_id),))
        row = cur.fetchone()
        if row is None:
            raise MainnetExecutionDenied("mainnet_execution_ledger_row_missing")
        return MainnetExecution(UUID(str(row[0])), str(row[1]), int(row[2]), row[3], row[4])

    def get_execution(self, execution_id):
        conn = self.connection_factory()
        try:
            with conn.cursor() as cur:
                return self._row(cur, execution_id)
        finally:
            conn.close()

    def get_existing(self, intent):
        conn = self.connection_factory()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT id,tx_hash,nonce,transaction_payload,status
                    FROM signer_mainnet_execution_attempts
                    WHERE operation_type=%s AND operation_id=%s AND intent_hash=%s
                """, (intent.operation_type, str(intent.operation_id), intent.intent_hash))
                row = cur.fetchone()
                return None if row is None else MainnetExecution(
                    UUID(str(row[0])), str(row[1]), int(row[2]), row[3], row[4]
                )
        finally:
            conn.close()

    def reserve(self, intent, tx_hash, nonce, payload):
        conn = self.connection_factory()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT id,tx_hash,nonce,transaction_payload,status
                    FROM signer_mainnet_execution_attempts
                    WHERE operation_type=%s AND operation_id=%s AND intent_hash=%s
                    FOR UPDATE
                """, (intent.operation_type, str(intent.operation_id), intent.intent_hash))
                row = cur.fetchone()
                if row:
                    if str(row[1]).lower() != tx_hash.lower() or int(row[2]) != nonce or row[3] != payload:
                        raise MainnetExecutionDenied("mainnet_execution_idempotency_conflict")
                    conn.commit()
                    return MainnetExecution(UUID(str(row[0])), str(row[1]), int(row[2]), row[3], row[4])
                execution_id = uuid4()
                cur.execute("""
                    INSERT INTO signer_mainnet_execution_attempts
                    (id,operation_type,operation_id,intent_hash,chain_id,sender_address,nonce,
                     tx_hash,transaction_payload,fee_limit_wei,status)
                    VALUES (%s,%s,%s,%s,56,%s,%s,%s,%s,%s,'prepared')
                """, (str(execution_id), intent.operation_type, str(intent.operation_id),
                      intent.intent_hash, payload["sender"], nonce, tx_hash,
                      psycopg2.extras.Json(payload), payload["fee_limit_wei"]))
                cur.execute("""
                    INSERT INTO signer_mainnet_execution_events
                    (execution_id,old_status,new_status,actor,reason,evidence)
                    VALUES (%s,NULL,'prepared',%s,'mainnet_transaction_reserved',%s)
                """, (str(execution_id), self.actor,
                      psycopg2.extras.Json({"tx_hash": tx_hash, "nonce": nonce})))
                table = "payment_gas_jobs" if intent.operation_type == "gas" else "payment_sweep_jobs"
                cur.execute(f"""
                    UPDATE {table}
                    SET status='broadcasting',tx_hash=%s,nonce=%s,broadcast_at=now(),updated_at=now()
                    WHERE id=%s AND status='signing' AND intent_hash=%s
                """, (tx_hash, nonce, str(intent.operation_id), intent.intent_hash))
                if cur.rowcount != 1:
                    raise MainnetExecutionDenied("mainnet_payment_job_not_signing_or_intent_mismatch")
            conn.commit()
            return MainnetExecution(execution_id, tx_hash, nonce, payload, "prepared")
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _transition(self, execution_id, target, reason, evidence=None):
        conn = self.connection_factory()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT status,operation_type,operation_id,intent_hash,tx_hash,nonce
                    FROM signer_mainnet_execution_attempts WHERE id=%s FOR UPDATE
                """, (str(execution_id),))
                row = cur.fetchone()
                if row is None:
                    raise MainnetExecutionDenied("mainnet_execution_ledger_row_missing")
                old, kind, operation_id, intent_hash, tx_hash, nonce = row
                allowed = {
                    "prepared": {"broadcast","manual_review"},
                    "broadcast": {"confirming","manual_review"},
                    "confirming": {"confirmed","manual_review"},
                    "confirmed": set(), "manual_review": set(),
                }
                if target == old:
                    conn.commit()
                    return
                if target not in allowed.get(old, set()):
                    raise MainnetExecutionDenied("invalid_mainnet_execution_transition")
                cur.execute("""
                    UPDATE signer_mainnet_execution_attempts
                    SET status=%s,updated_at=now(),last_error_code=%s
                    WHERE id=%s
                """, (target, reason[:64] if target == "manual_review" else None, str(execution_id)))
                cur.execute("""
                    INSERT INTO signer_mainnet_execution_events
                    (execution_id,old_status,new_status,actor,reason,evidence)
                    VALUES (%s,%s,%s,%s,%s,%s)
                """, (str(execution_id), old, target, self.actor, reason[:128],
                      psycopg2.extras.Json(evidence or {})))
                table = "payment_gas_jobs" if kind == "gas" else "payment_sweep_jobs"
                job_target = {
                    "broadcast": "broadcasting", "confirming": "confirming",
                    "confirmed": "completed", "manual_review": "manual_review",
                }[target]
                if target == "confirming":
                    cur.execute(f"""
                        UPDATE {table} SET status=%s,updated_at=now()
                        WHERE id=%s AND status IN ('broadcasting','confirming') AND intent_hash=%s
                    """, (job_target, str(operation_id), intent_hash))
                elif target == "manual_review":
                    cur.execute(f"""
                        UPDATE {table} SET status='manual_review',last_error_code=%s,updated_at=now()
                        WHERE id=%s AND status IN ('broadcasting','confirming','manual_review') AND intent_hash=%s
                    """, (reason[:64], str(operation_id), intent_hash))
                else:
                    cur.execute(f"""
                        UPDATE {table} SET status=%s,completed_at=now(),updated_at=now()
                        WHERE id=%s AND status IN ('confirming','broadcasting') AND intent_hash=%s
                    """, (job_target, str(operation_id), intent_hash))
                if cur.rowcount != 1:
                    raise MainnetExecutionDenied("atomic_mainnet_payment_job_writeback_failed")
                if target == "confirming" and kind == "sweep":
                    cur.execute("""
                        UPDATE payment_sweep_jobs SET receipt_status=%s,
                            confirmed_block_number=%s,confirmed_block_hash=%s,confirmed_at=now()
                        WHERE id=%s
                    """, (evidence["receipt_status"], evidence["block_number"],
                          evidence["block_hash"], str(operation_id)))
                elif target == "confirmed" and kind == "gas":
                    cur.execute("""
                        UPDATE payment_gas_jobs SET confirmed_block_number=%s,
                            confirmed_block_hash=%s,confirmed_at=now()
                        WHERE id=%s
                    """, (evidence["block_number"], evidence["block_hash"], str(operation_id)))
                elif target == "confirmed" and kind == "sweep":
                    cur.execute("""
                        UPDATE payment_sweep_jobs SET confirmed_block_number=%s,
                            confirmed_block_hash=%s,confirmed_at=now()
                        WHERE id=%s
                    """, (evidence["block_number"], evidence["block_hash"], str(operation_id)))
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def mark_broadcast(self, execution_id):
        self._transition(execution_id, "broadcast", "mainnet_transaction_broadcast")

    def mark_receipt(self, execution_id, status, block_number, block_hash):
        if type(status) is not int or status not in (0,1) or type(block_number) is not int or block_number < 0 or not _HASH.fullmatch(block_hash or ""):
            raise MainnetExecutionDenied("invalid_mainnet_receipt_evidence")
        self._transition(
            execution_id, "confirming" if status == 1 else "manual_review",
            "mainnet_receipt_observed" if status == 1 else "mainnet_receipt_failed",
            {"receipt_status": status, "block_number": block_number, "block_hash": block_hash},
        )

    def mark_confirmed(self, execution_id):
        execution = self.get_execution(execution_id)
        self._transition(execution_id, "confirmed", "mainnet_confirmation_depth_reached", {
            "block_number": execution.transaction_payload.get("receipt_block_number"),
            "block_hash": execution.transaction_payload.get("receipt_block_hash"),
        })

    def mark_manual_review(self, execution_id, reason, evidence=None):
        self._transition(execution_id, "manual_review", reason, evidence or {})


def mainnet_ledger_from_environment():
    dsn = os.environ.get("XCAT_MAINNET_LEDGER_DATABASE_URL", "").strip()
    if not dsn:
        raise MainnetExecutionDenied("mainnet_ledger_database_url_required")
    return PostgresMainnetLedger(lambda: psycopg2.connect(dsn, connect_timeout=5))
