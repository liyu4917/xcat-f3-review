"""Standalone BSC Transfer confirmation worker.

Run with:
    python -m cloud.app.workers.bsc_confirmation

It verifies canonical block evidence and confirmation counts only. It never
marks an order paid, grants a subscription, signs, or broadcasts a transaction.
"""
from __future__ import annotations

import logging
import time

import psycopg2
from sqlalchemy.engine import make_url

from ..config import settings
from ..services.bsc_scanner import Web3BscRpc
from ..services.payment_confirmation import (
    BscPaymentConfirmationProcessor,
    ConfirmationConfig,
)


logger = logging.getLogger("xcat.bsc_confirmation")


def _sync_database_dsn() -> str:
    url = make_url(settings.DATABASE_URL)
    return url.set(drivername="postgresql").render_as_string(hide_password=False)


def run_once() -> dict:
    if not settings.BSC_RPC_URL.strip():
        raise RuntimeError("BSC_RPC_URL is not configured")

    rpc = Web3BscRpc(
        settings.BSC_RPC_URL,
        timeout_seconds=settings.BSC_RPC_TIMEOUT_SECONDS,
    )
    processor = BscPaymentConfirmationProcessor(
        rpc,
        ConfirmationConfig(batch_size=settings.BSC_CONFIRMATION_BATCH_SIZE),
    )

    conn = psycopg2.connect(_sync_database_dsn())
    try:
        result = processor.run_once(conn)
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
        raise SystemExit("BSC_RPC_URL is not configured; confirmation worker will not start")

    while True:
        try:
            result = run_once()
            if result.get("status") == "rpc_error":
                logger.warning(
                    "confirmation status=rpc_error reason=%s",
                    result.get("reason", "confirmation_rpc_failed"),
                )
            else:
                logger.info(
                    "confirmation status=%s intents=%s transfers=%s head=%s",
                    result.get("status"),
                    result.get("intents"),
                    result.get("transfers"),
                    result.get("head"),
                )
        except Exception:
            # Never print RPC credentials or provider request objects.
            logger.exception("BSC confirmation worker iteration failed")
        time.sleep(settings.BSC_CONFIRMATION_INTERVAL_SECONDS)


if __name__ == "__main__":
    run_forever()
