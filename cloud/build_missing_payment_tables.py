"""Build only the payment tables that are missing on the production xcat_new DB.

Usage:
    python build_missing_payment_tables.py --dsn 'postgresql+psycopg://USER:PW@HOST:5432/DB'

Safety:
    - Creates ONLY the 15 tables listed below; never drops or alters existing tables.
    - `orders` is created from the authoritative SQLAlchemy model, but the three
      FKs to external-contract tables (providers / signal_sources /
      provider_agreements) are removed because those tables are maintained by an
      external system and are not part of this project's schema. All columns are
      kept; only the physical FK constraints are dropped.
    - Runtime tables (bare SQL, no ORM model) are created from DDL aligned with
      the local scanner/confirmation/settlement code and the upstream Alembic
      migrations 010/011/013/015.
"""
from __future__ import annotations

import argparse
import sys

from sqlalchemy import create_engine, inspect, text
from sqlalchemy.schema import CreateTable

# Import every model module so the shared metadata is fully populated.
import app.models  # noqa: F401
import app.ledger_models  # noqa: F401
import app.guard_models  # noqa: F401
import app.payment_operation_models  # noqa: F401
from app.db_base import Base

ORM_TABLES = [
    "plans",
    "orders",
    "subscriptions",
    "payment_address_cursors",
    "payment_intents",
    "payment_gas_jobs",
    "payment_sweep_jobs",
    "payment_operation_events",
]

# Bare-SQL runtime tables + their DDL (no ORM model in this project).
RUNTIME_DDL: list[tuple[str, str]] = [
    (
        "payment_transfers",
        """
        CREATE TABLE payment_transfers (
            id BIGSERIAL PRIMARY KEY,
            payment_intent_id UUID NOT NULL REFERENCES payment_intents(id),
            chain_id BIGINT NOT NULL CHECK (chain_id > 0),
            tx_hash VARCHAR(66) NOT NULL CHECK (tx_hash ~ '^0x[a-fA-F0-9]{64}$'),
            log_index BIGINT NOT NULL CHECK (log_index >= 0),
            token_contract VARCHAR(42) NOT NULL CHECK (token_contract ~ '^0x[a-fA-F0-9]{40}$'),
            from_address VARCHAR(42) NOT NULL CHECK (from_address ~ '^0x[a-fA-F0-9]{40}$'),
            to_address VARCHAR(42) NOT NULL CHECK (to_address ~ '^0x[a-fA-F0-9]{40}$'),
            amount_atomic NUMERIC(78,0) NOT NULL CHECK (amount_atomic > 0),
            block_number BIGINT NOT NULL CHECK (block_number >= 0),
            block_hash VARCHAR(66) NOT NULL CHECK (block_hash ~ '^0x[a-fA-F0-9]{64}$'),
            block_timestamp TIMESTAMPTZ NULL
                CHECK (block_timestamp IS NULL OR block_timestamp >= TIMESTAMPTZ '2017-01-01 00:00:00+00'),
            receipt_status SMALLINT NOT NULL CHECK (receipt_status = 1),
            confirmations INT NOT NULL DEFAULT 0 CHECK (confirmations >= 0),
            transfer_status VARCHAR(16) NOT NULL DEFAULT 'observed'
                CHECK (transfer_status IN ('observed','confirming','confirmed','reorged','rejected')),
            observed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            confirmed_at TIMESTAMPTZ NULL,
            reorged_at TIMESTAMPTZ NULL,
            UNIQUE(chain_id, tx_hash, log_index)
        );
        CREATE INDEX idx_payment_transfers_intent ON payment_transfers(payment_intent_id, transfer_status);
        CREATE INDEX idx_payment_transfers_block ON payment_transfers(chain_id, block_number);
        CREATE INDEX idx_payment_transfers_intent_block_time
            ON payment_transfers(payment_intent_id, block_timestamp)
            WHERE block_timestamp IS NOT NULL;
        """,
    ),
    (
        "payment_status_events",
        """
        CREATE TABLE payment_status_events (
            id BIGSERIAL PRIMARY KEY,
            payment_intent_id UUID NOT NULL REFERENCES payment_intents(id),
            old_status VARCHAR(24) NULL,
            new_status VARCHAR(24) NOT NULL,
            actor VARCHAR(64) NOT NULL,
            reason TEXT NULL,
            evidence JSONB NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        CREATE INDEX idx_payment_status_events_intent ON payment_status_events(payment_intent_id, created_at);
        """,
    ),
    (
        "payment_scan_cursors",
        """
        CREATE TABLE payment_scan_cursors (
            chain_id BIGINT NOT NULL CHECK (chain_id > 0),
            token_contract VARCHAR(42) NOT NULL CHECK (token_contract ~ '^0x[a-fA-F0-9]{40}$'),
            last_scanned_block BIGINT NOT NULL CHECK (last_scanned_block >= 0),
            last_scanned_block_hash VARCHAR(66) NULL
                CHECK (last_scanned_block_hash IS NULL OR last_scanned_block_hash ~ '^0x[a-fA-F0-9]{64}$'),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY(chain_id, token_contract)
        );
        """,
    ),
    (
        "payment_scan_checkpoints",
        """
        CREATE TABLE payment_scan_checkpoints (
            chain_id BIGINT NOT NULL CHECK (chain_id > 0),
            token_contract VARCHAR(42) NOT NULL CHECK (token_contract ~ '^0x[a-fA-F0-9]{40}$'),
            block_number BIGINT NOT NULL CHECK (block_number >= 0),
            block_hash VARCHAR(66) NOT NULL CHECK (block_hash ~ '^0x[a-fA-F0-9]{64}$'),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY(chain_id, token_contract, block_number)
        );
        CREATE INDEX idx_payment_scan_checkpoints_recent ON payment_scan_checkpoints(chain_id, token_contract, block_number DESC);
        """,
    ),
    # Final shape = upstream 011 + 014 (deep_reorg_resolved added).
    (
        "payment_scan_events",
        """
        CREATE TABLE payment_scan_events (
            id BIGSERIAL PRIMARY KEY,
            chain_id BIGINT NOT NULL CHECK (chain_id > 0),
            token_contract VARCHAR(42) NOT NULL CHECK (token_contract ~ '^0x[a-fA-F0-9]{40}$'),
            event_type VARCHAR(32) NOT NULL CHECK (event_type IN (
                'scanner_started','scanner_completed','reorg_detected',
                'deep_reorg_pause','deep_reorg_resolved','rpc_error','range_retry'
            )),
            block_number BIGINT NULL CHECK (block_number IS NULL OR block_number >= 0),
            details JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        CREATE INDEX idx_payment_scan_events_recent ON payment_scan_events(chain_id, token_contract, created_at DESC);
        """,
    ),
    # Exact DDL from upstream migration 015 (deep-reorg resolution audit).
    (
        "payment_scan_resolutions",
        """
        CREATE TABLE payment_scan_resolutions (
            id UUID PRIMARY KEY,
            pause_event_id BIGINT NOT NULL UNIQUE REFERENCES payment_scan_events(id),
            admin_action_id UUID NOT NULL UNIQUE REFERENCES admin_actions(id),
            admin_user_id UUID NOT NULL REFERENCES admin_users(id),
            admin_role VARCHAR(16) NOT NULL CHECK (admin_role='super_admin'),
            common_ancestor_block BIGINT NOT NULL CHECK (common_ancestor_block >= 0),
            common_ancestor_hash VARCHAR(66) NOT NULL CHECK (common_ancestor_hash ~ '^0x[a-fA-F0-9]{64}$'),
            verified_head_block BIGINT NOT NULL CHECK (verified_head_block >= common_ancestor_block),
            verified_head_hash VARCHAR(66) NOT NULL CHECK (verified_head_hash ~ '^0x[a-fA-F0-9]{64}$'),
            resolution_reason VARCHAR(1000) NOT NULL CHECK (length(btrim(resolution_reason)) >= 20),
            evidence_reference VARCHAR(512) NOT NULL CHECK (length(btrim(evidence_reference)) > 0),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        CREATE INDEX idx_payment_scan_resolutions_admin ON payment_scan_resolutions(admin_user_id, created_at DESC);
        """,
    ),
]

# Append-only triggers used by the settlement/scanner audit tables. Optional but
# part of the upstream design; create with IF NOT EXISTS-safe DO blocks.
APPEND_ONLY_DDL = """
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_proc WHERE proname='reject_payment_append_only_mutation') THEN
        CREATE FUNCTION reject_payment_append_only_mutation() RETURNS TRIGGER AS $f$
        BEGIN
            RAISE EXCEPTION 'payment evidence/audit table is append-only';
        END;
        $f$ LANGUAGE plpgsql;
    END IF;
END $$;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname='trg_payment_status_events_append_only') THEN
        CREATE TRIGGER trg_payment_status_events_append_only
            BEFORE UPDATE OR DELETE ON payment_status_events
            FOR EACH ROW EXECUTE FUNCTION reject_payment_append_only_mutation();
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname='trg_payment_status_events_no_truncate') THEN
        CREATE TRIGGER trg_payment_status_events_no_truncate
            BEFORE TRUNCATE ON payment_status_events
            FOR EACH STATEMENT EXECUTE FUNCTION reject_payment_append_only_mutation();
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname='trg_payment_scan_events_append_only') THEN
        CREATE TRIGGER trg_payment_scan_events_append_only
            BEFORE UPDATE OR DELETE ON payment_scan_events
            FOR EACH ROW EXECUTE FUNCTION reject_payment_append_only_mutation();
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname='trg_payment_scan_events_no_truncate') THEN
        CREATE TRIGGER trg_payment_scan_events_no_truncate
            BEFORE TRUNCATE ON payment_scan_events
            FOR EACH STATEMENT EXECUTE FUNCTION reject_payment_append_only_mutation();
    END IF;
END $$;
"""

EXTERNAL_FK_TARGETS = {"providers", "signal_sources", "provider_agreements"}


def strip_external_fks():
    """Remove FKs to externally-maintained tables from the orders Table object.

    SQLAlchemy mirrors column-level ForeignKey() definitions as table-level
    ForeignKeyConstraint objects, so both must be cleared: drop the constraint
    from the table and discard the element from its column's foreign_keys set.
    """
    t = Base.metadata.tables["orders"]
    removed = []
    for c in list(t.foreign_key_constraints):
        targets = {(e.target_fullname or "").split(".")[0] for e in c.elements}
        if targets & EXTERNAL_FK_TARGETS:
            for e in list(c.elements):
                try:
                    e.column.foreign_keys.discard(e)
                except Exception:
                    pass
            t.constraints.discard(c)
            removed.append(f"fk->{sorted(targets)}")
    return removed


def split_statements(sql: str) -> list[str]:
    """Split a DDL blob on semicolons, tolerant of $$ ... $$ blocks."""
    stmts, buf = [], []
    in_dollar = False
    i = 0
    while i < len(sql):
        if sql.startswith("$$", i):
            in_dollar = not in_dollar
            buf.append("$$")
            i += 2
            continue
        ch = sql[i]
        if ch == ";" and not in_dollar:
            stmts.append("".join(buf).strip())
            buf = []
        else:
            buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        stmts.append(tail)
    return [s for s in stmts if s]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dsn", required=True)
    ap.add_argument("--apply", action="store_true", help="Actually execute DDL. Without it, dry-run only.")
    ap.add_argument("--include-triggers", action="store_true", help="Also create append-only triggers.")
    args = ap.parse_args()

    engine = create_engine(args.dsn)
    inspector = inspect(engine)
    existing = set(inspector.get_table_names())

    missing_orm = [t for t in ORM_TABLES if t not in existing]
    missing_rt = [(n, ddl) for n, ddl in RUNTIME_DDL if n not in existing]
    print("EXISTING_COUNT=", len(existing))
    print("MISSING_ORM=", missing_orm)
    print("MISSING_RUNTIME=", [n for n, _ in missing_rt])

    if not missing_orm and not missing_rt:
        print("NOTHING_TO_CREATE")
        return 0

    if not args.apply:
        print("DRY_RUN_ONLY (pass --apply to execute)")
        return 0

    removed = strip_external_fks()
    print("STRIPPED_EXTERNAL_FKS=", removed)

    with engine.begin() as conn:
        # 1) ORM tables in an explicit FK-dependency order. Avoid
        # Metadata.sorted_tables: the global metadata still holds the stripped
        # external FKs (signal_sources/providers/provider_agreements) and would
        # raise NoReferencedTableError during sorting.
        ORM_ORDER = [
            "plans",                 # referenced by orders, subscriptions
            "orders",                # referenced by payment_intents, subscriptions
            "subscriptions",         # references plans, orders
            "payment_address_cursors",
            "payment_intents",       # referenced by gas/sweep jobs
            "payment_sweep_jobs",    # referenced by gas jobs (sweep_job_id)
            "payment_gas_jobs",
            "payment_operation_events",
        ]
        for name in [n for n in ORM_ORDER if n in missing_orm]:
            t = Base.metadata.tables[name]
            ddl = str(CreateTable(t).compile(engine)).strip()
            print(f"CREATE_ORM_TABLE {name}")
            conn.execute(text(ddl + ";"))
        # 2) Runtime bare-SQL tables (already in dependency order).
        for name, ddl in missing_rt:
            print(f"CREATE_RUNTIME_TABLE {name}")
            for stmt in split_statements(ddl):
                conn.execute(text(stmt))
        # 3) Optional append-only triggers.
        if args.include_triggers:
            for stmt in split_statements(APPEND_ONLY_DDL):
                conn.execute(text(stmt))
            print("CREATE_APPEND_ONLY_TRIGGERS")

    after = set(inspect(engine).get_table_names())
    created = (set(ORM_TABLES) | {n for n, _ in RUNTIME_DDL}) & after
    print("TABLES_NOW_PRESENT=", sorted(created))
    print("BUILD_MISSING_TABLES_OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
