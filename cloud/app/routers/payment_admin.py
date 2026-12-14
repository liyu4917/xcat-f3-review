"""Payment infrastructure diagnostics and audited deep-reorg administration."""
import asyncio
import json
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from ..database import get_db
from ..models import AdminAction
from ..schemas import DeepReorgResolutionRequest

from ..config import settings
from ..services.bsc_scanner import Web3BscRpc
from ..services.bsc_chain import (
    BSC_BSC_USD_CONTRACT,
    BSC_BSC_USD_DECIMALS,
    BSC_BSC_USD_DISPLAY_NAME,
    BSC_BSC_USD_SYMBOL,
    BSC_MAINNET_CHAIN_ID,
    BscAssetVerifier,
    BscRpcError,
    JsonRpcHttpTransport,
)
from .admin_auth import require_roles
from ..services.bsc_scanner import BSC_CHAIN_ID

router = APIRouter(prefix="/api/admin/payments", tags=["支付基础设施"])


@router.get("/worker-status", summary="支付 worker 运行状态（只读）")
async def payment_worker_status(
    _admin=Depends(require_roles("super_admin")),
):
    from ..services.payment_worker import worker_state
    return worker_state()


@router.get("/chain-health", summary="BSC 收款资产只读核验")
async def bsc_chain_health(
    _admin=Depends(require_roles("super_admin")),
):
    """Never returns the RPC URL or credentials and never signs/broadcasts."""
    if not settings.BSC_RPC_URL.strip():
        return {
            "status": "not_configured",
            "chain_id": BSC_MAINNET_CHAIN_ID,
            "token_contract": BSC_BSC_USD_CONTRACT,
            "display_name": BSC_BSC_USD_DISPLAY_NAME,
            "token_symbol": BSC_BSC_USD_SYMBOL,
            "expected_decimals": BSC_BSC_USD_DECIMALS,
        }

    try:
        transport = JsonRpcHttpTransport(
            settings.BSC_RPC_URL,
            timeout_seconds=settings.BSC_RPC_TIMEOUT_SECONDS,
        )
    except ValueError:
        raise HTTPException(
            status_code=503,
            detail={"status": "unhealthy", "reason": "rpc_configuration_invalid"},
        ) from None

    verifier = BscAssetVerifier(transport)
    try:
        return (await verifier.verify()).as_dict()
    except BscRpcError as exc:
        # Keep internal RPC details and endpoint credentials out of API responses.
        raise HTTPException(
            status_code=503,
            detail={"status": "unhealthy", "reason": exc.code},
        ) from None



@router.post("/deep-reorg/resolve", status_code=201, summary="经超级管理员审计解除 BSC 深度重组暂停")
async def resolve_bsc_deep_reorg(
    data: DeepReorgResolutionRequest,
    request: Request,
    admin=Depends(require_roles("super_admin")),
    db: AsyncSession = Depends(get_db),
):
    """Verify the supplied canonical hashes, rewind scanner state, and audit release."""
    if not settings.BSC_RPC_URL.strip():
        raise HTTPException(
            status_code=503,
            detail={"code": "bsc_rpc_not_configured"},
        )

    def verify_canonical_chain():
        rpc = Web3BscRpc(
            settings.BSC_RPC_URL,
            timeout_seconds=settings.BSC_RPC_TIMEOUT_SECONDS,
        )
        rpc.verify_asset()
        current_head = rpc.get_block_number()
        if current_head < data.verified_head_block:
            raise ValueError("verified head is ahead of RPC head")
        ancestor_hash = rpc.get_block_hash(data.common_ancestor_block)
        verified_head_hash = rpc.get_block_hash(data.verified_head_block)
        if ancestor_hash.lower() != data.common_ancestor_hash.lower():
            raise ValueError("common ancestor hash mismatch")
        if verified_head_hash.lower() != data.verified_head_hash.lower():
            raise ValueError("verified head hash mismatch")
        return current_head

    lock_keys = (
        (
            f"xcat:bsc-scanner:{BSC_CHAIN_ID}:{BSC_BSC_USD_CONTRACT.lower()}",
            "bsc_scanner_busy_retry",
        ),
        (
            f"xcat:bsc-confirmation:{BSC_CHAIN_ID}:{BSC_BSC_USD_CONTRACT.lower()}",
            "bsc_confirmation_busy_retry",
        ),
        (
            f"xcat:bsc-settlement:{BSC_CHAIN_ID}:{BSC_BSC_USD_CONTRACT.lower()}",
            "bsc_settlement_busy_retry",
        ),
    )
    # Use the same lock order as scanner/confirmation/settlement so the
    # resolution cannot race a canonical refresh or paid+entitlement commit.
    for lock_key, busy_code in lock_keys:
        lock = await db.execute(
            text("SELECT pg_try_advisory_xact_lock(hashtextextended(:key, 0))"),
            {"key": lock_key},
        )
        if not bool(lock.scalar_one()):
            raise HTTPException(
                status_code=409,
                detail={"code": busy_code},
            )

    # Verify after acquiring the locks; a stale RPC result must not authorize
    # rewinding scanner state after a concurrent scan/confirmation cycle.
    try:
        current_head = await asyncio.to_thread(verify_canonical_chain)
    except Exception:
        raise HTTPException(
            status_code=503,
            detail={"code": "canonical_chain_verification_failed"},
        ) from None

    pause = await db.execute(
        text(
            """
            SELECT id
            FROM payment_scan_events
            WHERE chain_id=:chain_id
              AND lower(token_contract)=lower(:token_contract)
              AND event_type='deep_reorg_pause'
            ORDER BY id DESC
            LIMIT 1
            FOR UPDATE
            """
        ),
        {
            "chain_id": BSC_CHAIN_ID,
            "token_contract": BSC_BSC_USD_CONTRACT,
        },
    )
    latest_pause = pause.scalar_one_or_none()
    if latest_pause is None:
        raise HTTPException(status_code=404, detail={"code": "deep_reorg_pause_not_found"})
    if int(latest_pause) != data.pause_event_id:
        raise HTTPException(status_code=409, detail={"code": "deep_reorg_pause_event_stale"})

    cursor_result = await db.execute(
        text(
            """
            SELECT last_scanned_block,last_scanned_block_hash
            FROM payment_scan_cursors
            WHERE chain_id=:chain_id AND lower(token_contract)=lower(:token_contract)
            FOR UPDATE
            """
        ),
        {"chain_id": BSC_CHAIN_ID, "token_contract": BSC_BSC_USD_CONTRACT},
    )
    cursor_row = cursor_result.first()
    if cursor_row is None:
        raise HTTPException(status_code=409, detail={"code": "scanner_cursor_missing"})
    if data.common_ancestor_block >= int(cursor_row[0]):
        raise HTTPException(status_code=409, detail={"code": "common_ancestor_not_behind_cursor"})

    existing = await db.execute(
        text("SELECT 1 FROM payment_scan_resolutions WHERE pause_event_id=:pause_id"),
        {"pause_id": data.pause_event_id},
    )
    if existing.scalar_one_or_none() is not None:
        raise HTTPException(status_code=409, detail={"code": "deep_reorg_already_resolved"})

    resolution_id = uuid4()
    admin_action_id = uuid4()
    try:
        reorg_update = await db.execute(
            text(
                """
                UPDATE payment_transfers
                SET transfer_status='reorged',
                    confirmations=0,
                    confirmed_at=NULL,
                    reorged_at=COALESCE(reorged_at,now())
                WHERE chain_id=:chain_id
                  AND lower(token_contract)=lower(:token_contract)
                  AND block_number > :ancestor_block
                  AND transfer_status <> 'reorged'
                """
            ),
            {
                "chain_id": BSC_CHAIN_ID,
                "token_contract": BSC_BSC_USD_CONTRACT,
                "ancestor_block": data.common_ancestor_block,
            },
        )
        reorged_transfer_count = int(reorg_update.rowcount or 0)
        await db.execute(
            text(
                """
                UPDATE payment_intents
                SET scan_through_block=CASE
                    WHEN scan_from_block > :ancestor_block THEN NULL
                    WHEN scan_through_block IS NULL THEN NULL
                    ELSE LEAST(scan_through_block,:ancestor_block)
                END,
                updated_at=now()
                WHERE chain_id=:chain_id
                  AND lower(token_contract)=lower(:token_contract)
                """
            ),
            {
                "chain_id": BSC_CHAIN_ID,
                "token_contract": BSC_BSC_USD_CONTRACT,
                "ancestor_block": data.common_ancestor_block,
            },
        )
        await db.execute(
            text(
                """
                UPDATE payment_scan_cursors
                SET last_scanned_block=:ancestor_block,
                    last_scanned_block_hash=:ancestor_hash,
                    updated_at=now()
                WHERE chain_id=:chain_id
                  AND lower(token_contract)=lower(:token_contract)
                """
            ),
            {
                "ancestor_block": data.common_ancestor_block,
                "ancestor_hash": data.common_ancestor_hash.lower(),
                "chain_id": BSC_CHAIN_ID,
                "token_contract": BSC_BSC_USD_CONTRACT,
            },
        )
        await db.execute(
            text(
                """
                DELETE FROM payment_scan_checkpoints
                WHERE chain_id=:chain_id
                  AND lower(token_contract)=lower(:token_contract)
                  AND block_number > :ancestor_block
                """
            ),
            {
                "chain_id": BSC_CHAIN_ID,
                "token_contract": BSC_BSC_USD_CONTRACT,
                "ancestor_block": data.common_ancestor_block,
            },
        )
        action = AdminAction(
            id=admin_action_id,
            admin_id=admin.id,
            action_type="deep_reorg_resolved",
            target_type="payment_scan_resolution",
            target_id=resolution_id,
            payload={
                "pause_event_id": data.pause_event_id,
                "resolution_id": str(resolution_id),
                "common_ancestor_block": data.common_ancestor_block,
                "common_ancestor_hash": data.common_ancestor_hash.lower(),
                "verified_head_block": data.verified_head_block,
                "verified_head_hash": data.verified_head_hash.lower(),
                "rpc_current_head": current_head,
                "resolution_reason": data.resolution_reason,
                "evidence_reference": data.evidence_reference,
            },
            ip_address=request.client.host if request.client else None,
        )
        db.add(action)
        await db.flush()
        await db.execute(
            text(
                """
                INSERT INTO payment_scan_resolutions (
                    id,pause_event_id,admin_action_id,admin_user_id,admin_role,
                    common_ancestor_block,common_ancestor_hash,
                    verified_head_block,verified_head_hash,
                    resolution_reason,evidence_reference
                ) VALUES (
                    :id,:pause_id,:action_id,:admin_id,'super_admin',
                    :ancestor_block,:ancestor_hash,:head_block,:head_hash,
                    :reason,:evidence_reference
                )
                """
            ),
            {
                "id": str(resolution_id),
                "pause_id": data.pause_event_id,
                "action_id": str(admin_action_id),
                "admin_id": str(admin.id),
                "ancestor_block": data.common_ancestor_block,
                "ancestor_hash": data.common_ancestor_hash.lower(),
                "head_block": data.verified_head_block,
                "head_hash": data.verified_head_hash.lower(),
                "reason": data.resolution_reason,
                "evidence_reference": data.evidence_reference,
            },
        )
        details = {
            "operator_action_id": str(admin_action_id),
            "admin_action_id": str(admin_action_id),
            "admin_user_id": str(admin.id),
            "resolution_id": str(resolution_id),
            "resolution_reason": data.resolution_reason,
            "evidence_reference": data.evidence_reference,
            "common_ancestor_block": data.common_ancestor_block,
            "common_ancestor_hash": data.common_ancestor_hash.lower(),
            "verified_head_block": data.verified_head_block,
            "verified_head_hash": data.verified_head_hash.lower(),
            "rpc_current_head": current_head,
            "reorged_transfer_count": reorged_transfer_count,
            "scanner_cursor_reset_to": data.common_ancestor_block,
        }
        await db.execute(
            text(
                """
                INSERT INTO payment_scan_events (
                    chain_id,token_contract,event_type,block_number,details
                ) VALUES (
                    :chain_id,:token_contract,'deep_reorg_resolved',
                    :head_block,CAST(:details AS jsonb)
                )
                """
            ),
            {
                "chain_id": BSC_CHAIN_ID,
                "token_contract": BSC_BSC_USD_CONTRACT,
                "head_block": data.verified_head_block,
                "details": json.dumps(details, separators=(",", ":")),
            },
        )
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(
            status_code=409,
            detail={"code": "deep_reorg_resolution_conflict"},
        ) from None
    except Exception:
        await db.rollback()
        raise

    return {
        "status": "resolution_recorded",
        "pause_event_id": data.pause_event_id,
        "resolution_id": str(resolution_id),
        "admin_action_id": str(admin_action_id),
        "scanner_cursor_reset_to": data.common_ancestor_block,
        "reorged_transfer_count": reorged_transfer_count,
    }
