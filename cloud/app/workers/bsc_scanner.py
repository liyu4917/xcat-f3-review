"""Standalone read-only BSC payment scanner worker.

Run with:
    python -m cloud.app.workers.bsc_scanner

The worker only records verified Transfer evidence. It never signs or broadcasts.
"""
from __future__ import annotations

import logging
import time

import psycopg2
from sqlalchemy.engine import make_url

from ..config import settings
from ..services.bsc_scanner import BscTransferScanner, ScannerConfig, Web3BscRpc


logger = logging.getLogger("xcat.bsc_scanner")


def _sync_database_dsn() -> str:
    url = make_url(settings.DATABASE_URL)
    # The API uses asyncpg; the standalone scanner uses psycopg2 so it can hold
    # a PostgreSQL transaction-scoped advisory lock while processing one range.
    return url.set(drivername="postgresql").render_as_string(hide_password=False)


def run_once() -> dict:
    if not settings.BSC_RPC_URL.strip():
        raise RuntimeError("BSC_RPC_URL is not configured")

    rpc = Web3BscRpc(
        settings.BSC_RPC_URL,
        timeout_seconds=settings.BSC_RPC_TIMEOUT_SECONDS,
    )
    scanner = BscTransferScanner(
        rpc,
        ScannerConfig(
            max_block_range=settings.BSC_SCAN_MAX_BLOCK_RANGE,
            address_batch_size=settings.BSC_SCAN_ADDRESS_BATCH_SIZE,
            checkpoint_interval=settings.BSC_SCAN_CHECKPOINT_INTERVAL,
            max_checkpoints=settings.BSC_SCAN_MAX_CHECKPOINTS,
        ),
    )

    # One bounded scan range per transaction. Always close the connection;
    # psycopg2's connection context manager commits/rolls back but does not close.
    conn = psycopg2.connect(_sync_database_dsn())
    try:
        result = scanner.run_once(conn)
        conn.commit()
        return result
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def run_forever() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    if not settings.BSC_RPC_URL.strip():
        raise SystemExit("BSC_RPC_URL is not configured; scanner will not start")

    while True:
        try:
            result = run_once()
            if result.get("status") in {"rpc_error", "deep_reorg_pause"}:
                logger.warning(
                    "scanner status=%s reason=%s",
                    result.get("status"),
                    result.get("reason", "manual_review_required"),
                )
            else:
                logger.info(
                    "scanner status=%s from=%s to=%s transfers=%s",
                    result.get("status"),
                    result.get("from_block"),
                    result.get("to_block"),
                    result.get("transfers"),
                )
        except Exception:
            # Never print the configured RPC URL or provider request object.
            logger.exception("BSC scanner worker iteration failed")
        time.sleep(settings.BSC_SCAN_INTERVAL_SECONDS)


if __name__ == "__main__":
    run_forever()
