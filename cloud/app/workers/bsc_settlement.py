"""Standalone atomic BSC payment settlement worker.

Run with:
    python -m cloud.app.workers.bsc_settlement

This worker only settles previously verified C4-B evidence in PostgreSQL.
It does not access RPC, sign, broadcast, fund Gas, or sweep tokens.
"""
from __future__ import annotations

import logging
import time

import psycopg2
from sqlalchemy.engine import make_url

from ..config import settings
from ..services.payment_settlement import (
    BscPaymentSettlementProcessor,
    SettlementConfig,
)


logger = logging.getLogger("xcat.bsc_settlement")


def _sync_database_dsn() -> str:
    url = make_url(settings.DATABASE_URL)
    return url.set(drivername="postgresql").render_as_string(hide_password=False)


def run_once() -> dict:
    processor = BscPaymentSettlementProcessor(
        SettlementConfig(batch_size=settings.BSC_SETTLEMENT_BATCH_SIZE)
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
                logger.error(
                    "settlement integrity review required: %s",
                    result["manual_review"],
                )
            else:
                logger.info(
                    "settlement status=%s settled=%s skipped=%s",
                    result.get("status"),
                    result.get("settled"),
                    result.get("skipped"),
                )
        except Exception:
            logger.exception("BSC payment settlement worker iteration failed")
        time.sleep(settings.BSC_SETTLEMENT_INTERVAL_SECONDS)


if __name__ == "__main__":
    run_forever()
