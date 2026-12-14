"""Standalone paid-order reorg recovery worker.

Run with:
    python -m cloud.app.workers.bsc_reorg_recovery

It revokes only the order and subscription whose settled Transfer evidence
was reorged. It never creates refunds or sends blockchain transactions.
"""
from __future__ import annotations

import logging
import time

import psycopg2
from sqlalchemy.engine import make_url

from ..config import settings
from ..services.payment_reorg_recovery import (
    BscPaidOrderReorgRecovery,
    ReorgRecoveryConfig,
)


logger = logging.getLogger("xcat.bsc_reorg_recovery")


def _sync_database_dsn() -> str:
    url = make_url(settings.DATABASE_URL)
    return url.set(drivername="postgresql").render_as_string(hide_password=False)


def run_once() -> dict:
    processor = BscPaidOrderReorgRecovery(
        ReorgRecoveryConfig(batch_size=settings.BSC_REORG_RECOVERY_BATCH_SIZE)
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
    while True:
        try:
            result = run_once()
            if result.get("manual_review"):
                logger.error("paid reorg manual review required: %s", result["manual_review"])
            else:
                logger.info(
                    "paid reorg recovery status=%s revoked=%s checked=%s",
                    result.get("status"),
                    result.get("revoked"),
                    result.get("checked"),
                )
        except Exception:
            logger.exception("BSC paid reorg recovery worker iteration failed")
        time.sleep(settings.BSC_REORG_RECOVERY_INTERVAL_SECONDS)


if __name__ == "__main__":
    run_forever()
