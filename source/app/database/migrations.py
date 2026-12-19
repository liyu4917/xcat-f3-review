"""Idempotent schema migrations for existing databases.

schema.sql uses CREATE TABLE IF NOT EXISTS, so it creates new tables but
never alters existing ones. This module upgrades older DBs in place:

  V1: copy_mappings UNIQUE(slave_terminal_id, master_position_id)
      -> UNIQUE(slave_terminal_id, master_login, master_position_id)
      (multi-master: two masters can issue the same position ticket)
  V2: slave_sources table (multi-master signal source bindings) - also in
      schema.sql for fresh DBs; ensured here for old DBs.
  V3: terminals.signal_paused flag (per-master pause-signals toggle).
  V4: master_strategy table (per-master copy strategy overrides).
  V5: slave_master_settings table (per follower x signal-source strategy).
  V6: slave_settings.direction column (per-follower SAME/REVERSE default).
  V7: close_on_floating_loss column on slave_settings + slave_master_settings
      (auto-close copied positions when floating loss in USD >= threshold).
  V8: copy_mappings UNIQUE(slave, login, position_id) ->
      UNIQUE(slave, login, position_id, order_id) so multiple pending orders
      (which share position_id=0) can coexist (issue #49).
  V9: batch_close_orders diagnosis columns (last_error/last_deal_count/
      last_submitted/updated_at_ms/attempt_count). F3 daemon exception path
      writes these; without them a handshake timeout triggered a second
      sqlite3.OperationalError and left the batch stuck in CLAIMED forever.
  V10: batch_close_tickets F3 handshake timestamp columns (submit_intent_ms/
      ack_received_ms/ack_persisted_ms/ownership_committed_ms/grant_issued_ms/
      grant_acked_ms). f1_db.FullCloseRepo commits these during the batch
      handshake; a DB created only via schema.sql/migrations.py lacked them and
      the daemon died with "no such column: ack_persisted_ms" on first real run.
  V11: F3 side tables that f1_db.SCHEMA_SQL creates but schema.sql/migrations.py
      never did. Production DB (built via migrations.py) lacked 6 tables used by
      the F3 daemon: position_ticket_history, external_close_events,
      intent_terminal_result_map, close_reauthorization_decisions,
      close_reauthorization_decision_events, position_close_lease_events.
      The daemon crashed with "no such table: intent_terminal_result_map" during
      a real full-close batch. All statements are CREATE TABLE IF NOT EXISTS.
  V12: batch_close_orders MASTER_FLAT barrier columns (barrier_ready/
      barrier_at_ms/barrier_expected). P1 full-close fast path: the local
      controller flips barrier_ready=1 when a valid MASTER_FLAT barrier arrives
      (expected_count matches collected CLOSE_FULL), so the daemon can skip the
      BATCH_SETTLE_MS quiet-window wait. Default 0 => old behavior unchanged.
"""
from __future__ import annotations

import logging

log = logging.getLogger("db.migrations")


def _index_columns(cur, table: str, index_name: str) -> list[str]:
    cur.execute(f'PRAGMA index_info("{index_name}")')
    # rows: (seqno, cid, name)
    return [row[2] for row in cur.fetchall()]


def _unique_index_covers(cur, table: str, required: set[str]) -> bool:
    """True if any UNIQUE index/constraint on `table` includes all required cols."""
    cur.execute(f'PRAGMA index_list("{table}")')
    for row in cur.fetchall():
        # row: (seq, name, unique, origin, partial)
        name, is_unique = row[1], row[2]
        if not is_unique:
            continue
        cols = set(_index_columns(cur, table, name))
        if required.issubset(cols):
            return True
    return False


def migrate(cur) -> None:
    required = {"slave_terminal_id", "master_login", "master_position_id"}

    # ---- V1: rebuild copy_mappings with master_login in UNIQUE ----
    cur.execute("SELECT name FROM sqlite_master "
                "WHERE type='table' AND name='copy_mappings'")
    if cur.fetchone():
        if not _unique_index_covers(cur, "copy_mappings", required):
            log.info("migrating copy_mappings unique key to include master_login")
            # Preserve every column + row; old DBs all have master_login.
            cur.execute("ALTER TABLE copy_mappings RENAME TO copy_mappings_old")
            cur.execute("""
                CREATE TABLE copy_mappings (
                    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
                    master_login        INTEGER NOT NULL DEFAULT 0,
                    master_position_id  INTEGER NOT NULL,
                    master_order_id     INTEGER,
                    master_deal_id      INTEGER,
                    master_symbol       TEXT NOT NULL,
                    master_volume_initial  REAL,
                    master_volume_current  REAL,
                    slave_terminal_id   TEXT NOT NULL REFERENCES terminals(id) ON DELETE CASCADE,
                    slave_symbol        TEXT,
                    slave_position_id   INTEGER,
                    slave_order_id      INTEGER,
                    slave_deal_id       INTEGER,
                    slave_volume_initial REAL,
                    slave_volume_current REAL,
                    status              TEXT NOT NULL DEFAULT 'OPEN',
                    open_price_master   REAL,
                    open_price_slave    REAL,
                    deviation_percent   REAL,
                    error_message       TEXT,
                    created_at_ms       INTEGER NOT NULL,
                    updated_at_ms       INTEGER,
                    UNIQUE(slave_terminal_id, master_login, master_position_id)
                )
            """)
            # Copy common columns from the old table.
            cur.execute("PRAGMA table_info(copy_mappings_old)")
            old_cols = {row[1] for row in cur.fetchall()}
            common = [c for c in (
                "id", "master_login", "master_position_id", "master_order_id",
                "master_deal_id", "master_symbol", "master_volume_initial",
                "master_volume_current", "slave_terminal_id", "slave_symbol",
                "slave_position_id", "slave_order_id", "slave_deal_id",
                "slave_volume_initial", "slave_volume_current", "status",
                "open_price_master", "open_price_slave", "deviation_percent",
                "error_message", "created_at_ms", "updated_at_ms",
            ) if c in old_cols]
            cols_sql = ", ".join(common)
            cur.execute(f"INSERT INTO copy_mappings({cols_sql}) "
                        f"SELECT {cols_sql} FROM copy_mappings_old")
            cur.execute("DROP TABLE copy_mappings_old")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_map_master "
                        "ON copy_mappings(master_position_id, status)")
            log.info("copy_mappings migration done")

    # ---- V2: ensure slave_sources table ----
    cur.execute("""
        CREATE TABLE IF NOT EXISTS slave_sources (
            slave_terminal_id TEXT NOT NULL REFERENCES terminals(id) ON DELETE CASCADE,
            master_terminal_id TEXT NOT NULL REFERENCES terminals(id) ON DELETE CASCADE,
            master_login       INTEGER NOT NULL DEFAULT 0,
            created_at         TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%S','now')),
            PRIMARY KEY (slave_terminal_id, master_terminal_id)
        )
    """)

    # ---- V3: per-master signal pause flag ----
    cur.execute("PRAGMA table_info(terminals)")
    term_cols = {row[1] for row in cur.fetchall()}
    if "signal_paused" not in term_cols:
        cur.execute("ALTER TABLE terminals "
                    "ADD COLUMN signal_paused INTEGER NOT NULL DEFAULT 0")
        log.info("added terminals.signal_paused")

    # ---- V4: per-master strategy overrides ----
    cur.execute("""
        CREATE TABLE IF NOT EXISTS master_strategy (
            master_terminal_id TEXT PRIMARY KEY REFERENCES terminals(id) ON DELETE CASCADE,
            enabled            INTEGER NOT NULL DEFAULT 1,
            direction          TEXT    NOT NULL DEFAULT 'SAME',
            lot_mode           TEXT,
            lot_multiplier     REAL,
            fixed_lot          REAL,
            balance_ratio      REAL,
            equity_ratio       REAL,
            max_lot            REAL,
            copy_sl            INTEGER,
            copy_tp            INTEGER,
            sltp_mode          TEXT,
            copy_partial_close INTEGER,
            max_slippage_points INTEGER,
            allowed_symbols    TEXT,
            note               TEXT,
            updated_at_ms      INTEGER
        )
    """)

    # ---- V5: per (follower, signal-source) strategy ----
    cur.execute("""
        CREATE TABLE IF NOT EXISTS slave_master_settings (
            slave_terminal_id    TEXT NOT NULL REFERENCES terminals(id) ON DELETE CASCADE,
            master_terminal_id   TEXT NOT NULL REFERENCES terminals(id) ON DELETE CASCADE,
            direction            TEXT    NOT NULL DEFAULT 'SAME',
            copy_enabled         INTEGER NOT NULL DEFAULT 1,
            lot_mode             TEXT    NOT NULL DEFAULT 'MULTIPLIER',
            lot_multiplier       REAL    NOT NULL DEFAULT 1.0,
            fixed_lot            REAL    NOT NULL DEFAULT 0.01,
            balance_ratio        REAL    NOT NULL DEFAULT 1.0,
            equity_ratio         REAL    NOT NULL DEFAULT 1.0,
            max_lot              REAL,
            max_positions        INTEGER,
            max_total_volume     REAL,
            max_slippage_points  INTEGER NOT NULL DEFAULT 50,
            max_spread_points    INTEGER,
            min_free_margin      REAL,
            min_margin_level     REAL,
            stop_if_equity_below REAL,
            copy_sl              INTEGER NOT NULL DEFAULT 1,
            copy_tp              INTEGER NOT NULL DEFAULT 1,
            sltp_mode            TEXT    NOT NULL DEFAULT 'ABSOLUTE',
            allow_stops_adjust   INTEGER NOT NULL DEFAULT 0,
            copy_partial_close   INTEGER NOT NULL DEFAULT 1,
            copy_pending         INTEGER NOT NULL DEFAULT 0,
            pending_price_mode   TEXT    NOT NULL DEFAULT 'ABSOLUTE',
            allowed_symbols      TEXT    NOT NULL DEFAULT '',
            allowed_directions   TEXT    NOT NULL DEFAULT 'BUY,SELL',
            max_price_deviation_percent REAL NOT NULL DEFAULT 3.0,
            auto_reconnect       INTEGER NOT NULL DEFAULT 1,
            note                 TEXT,
            updated_at_ms        INTEGER,
            PRIMARY KEY (slave_terminal_id, master_terminal_id)
        )
    """)

    # ---- V6: per-follower follow direction default ----
    cur.execute("PRAGMA table_info(slave_settings)")
    slave_cols = {row[1] for row in cur.fetchall()}
    if "direction" not in slave_cols:
        cur.execute("ALTER TABLE slave_settings "
                    "ADD COLUMN direction TEXT NOT NULL DEFAULT 'SAME'")
        log.info("added slave_settings.direction")

    # ---- V7: auto-close on floating loss threshold ----
    cur.execute("PRAGMA table_info(slave_settings)")
    slave_cols = {row[1] for row in cur.fetchall()}
    if "close_on_floating_loss" not in slave_cols:
        cur.execute("ALTER TABLE slave_settings "
                    "ADD COLUMN close_on_floating_loss REAL NOT NULL DEFAULT 0")
        log.info("added slave_settings.close_on_floating_loss")
    cur.execute("PRAGMA table_info(slave_master_settings)")
    sm_cols = {row[1] for row in cur.fetchall()}
    if "close_on_floating_loss" not in sm_cols:
        cur.execute("ALTER TABLE slave_master_settings "
                    "ADD COLUMN close_on_floating_loss REAL NOT NULL DEFAULT 0")
        log.info("added slave_master_settings.close_on_floating_loss")

    # ---- V8: include master_order_id in copy_mappings UNIQUE ----
    # Pending orders share master_position_id=0; without master_order_id in
    # the key a second pending order collides on INSERT (issue #49).
    v8_required = {"slave_terminal_id", "master_login",
                   "master_position_id", "master_order_id"}
    cur.execute("SELECT name FROM sqlite_master "
                "WHERE type='table' AND name='copy_mappings'")
    if cur.fetchone() and not _unique_index_covers(cur, "copy_mappings", v8_required):
        log.info("migrating copy_mappings unique key to include master_order_id")
        cur.execute("ALTER TABLE copy_mappings RENAME TO copy_mappings_old")
        cur.execute("""
            CREATE TABLE copy_mappings (
                id                  INTEGER PRIMARY KEY AUTOINCREMENT,
                master_login        INTEGER NOT NULL DEFAULT 0,
                master_position_id  INTEGER NOT NULL,
                master_order_id     INTEGER NOT NULL DEFAULT 0,
                master_deal_id      INTEGER,
                master_symbol       TEXT NOT NULL,
                master_volume_initial  REAL,
                master_volume_current  REAL,
                slave_terminal_id   TEXT NOT NULL REFERENCES terminals(id) ON DELETE CASCADE,
                slave_symbol        TEXT,
                slave_position_id   INTEGER,
                slave_order_id      INTEGER,
                slave_deal_id       INTEGER,
                slave_volume_initial REAL,
                slave_volume_current REAL,
                status              TEXT NOT NULL DEFAULT 'OPEN',
                open_price_master   REAL,
                open_price_slave    REAL,
                deviation_percent   REAL,
                error_message       TEXT,
                created_at_ms       INTEGER NOT NULL,
                updated_at_ms       INTEGER,
                UNIQUE(slave_terminal_id, master_login,
                       master_position_id, master_order_id)
            )
        """)
        cur.execute("PRAGMA table_info(copy_mappings_old)")
        old_cols = {row[1] for row in cur.fetchall()}
        copy_cols = [c for c in (
            "id", "master_login", "master_position_id", "master_order_id",
            "master_deal_id", "master_symbol", "master_volume_initial",
            "master_volume_current", "slave_terminal_id", "slave_symbol",
            "slave_position_id", "slave_order_id", "slave_deal_id",
            "slave_volume_initial", "slave_volume_current", "status",
            "open_price_master", "open_price_slave", "deviation_percent",
            "error_message", "created_at_ms", "updated_at_ms",
        ) if c in old_cols]
        cols_sql = ", ".join(copy_cols)
        select_cols = ", ".join(
            f"COALESCE(master_order_id, 0)" if c == "master_order_id" else c
            for c in copy_cols)
        cur.execute(f"INSERT INTO copy_mappings({cols_sql}) "
                    f"SELECT {select_cols} FROM copy_mappings_old")
        cur.execute("DROP TABLE copy_mappings_old")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_map_master "
                    "ON copy_mappings(master_position_id, status)")
        log.info("copy_mappings V8 migration done")

    # ---- V9: batch_close_orders diagnosis columns (F3 exception path) ----
    # Each column added independently and idempotently: an older DB may have
    # a subset (e.g. created during a partial upgrade). PRAGMA check before
    # ALTER avoids "duplicate column name" on re-run.
    cur.execute("SELECT name FROM sqlite_master "
                "WHERE type='table' AND name='batch_close_orders'")
    if cur.fetchone():
        cur.execute("PRAGMA table_info(batch_close_orders)")
        bco_cols = {row[1] for row in cur.fetchall()}
        v9_columns = {
            "last_error":        "TEXT",
            "last_deal_count":   "INTEGER NOT NULL DEFAULT 0",
            "last_submitted":    "INTEGER NOT NULL DEFAULT 0",
            "updated_at_ms":     "INTEGER NOT NULL DEFAULT 0",
            "attempt_count":     "INTEGER NOT NULL DEFAULT 0",
        }
        for col, decl in v9_columns.items():
            if col not in bco_cols:
                cur.execute(f"ALTER TABLE batch_close_orders "
                            f"ADD COLUMN {col} {decl}")
                log.info("added batch_close_orders.%s", col)

    # ---- V10: batch_close_tickets F3 handshake timestamp columns ----
    # f1_db.FullCloseRepo writes these at each handshake stage. DBs created
    # through schema.sql/migrations.py (as opposed to f1_db's own DDL) missed
    # them; the daemon then crashed on ack_persisted_ms during a real batch.
    cur.execute("SELECT name FROM sqlite_master "
                "WHERE type='table' AND name='batch_close_tickets'")
    if cur.fetchone():
        cur.execute("PRAGMA table_info(batch_close_tickets)")
        bct_cols = {row[1] for row in cur.fetchall()}
        v10_columns = {
            "submit_intent_ms":       "INTEGER",
            "ack_received_ms":        "INTEGER",
            "ack_persisted_ms":       "INTEGER",
            "ownership_committed_ms": "INTEGER",
            "grant_issued_ms":        "INTEGER",
            "grant_acked_ms":         "INTEGER",
        }
        for col, decl in v10_columns.items():
            if col not in bct_cols:
                cur.execute(f"ALTER TABLE batch_close_tickets "
                            f"ADD COLUMN {col} {decl}")
                log.info("added batch_close_tickets.%s", col)

    # ---- V11: F3 side tables (mirror f1_db.SCHEMA_SQL) ----
    # Kept verbatim from f1_batch_close/f1_db.py SCHEMA_SQL (F0 §5.1) so a DB
    # built only via migrations.py/schema.sql has the complete F3 surface.
    # DO NOT import f1_db here (app must not depend on f1_batch_close).
    v11_ddl = """
    CREATE TABLE IF NOT EXISTS position_ticket_history (
        terminal_id           TEXT NOT NULL,
        position_identifier   INTEGER NOT NULL,
        position_ticket       INTEGER NOT NULL,
        first_seen_ms         INTEGER NOT NULL,
        last_seen_ms          INTEGER NOT NULL,
        superseded_by_ticket  INTEGER,
        change_reason         TEXT,
        PRIMARY KEY (terminal_id, position_identifier, position_ticket)
    );
    CREATE TABLE IF NOT EXISTS external_close_events (
        id                    INTEGER PRIMARY KEY AUTOINCREMENT,
        terminal_id           TEXT NOT NULL,
        position_identifier   INTEGER NOT NULL,
        position_ticket       INTEGER NOT NULL,
        source                TEXT NOT NULL,
        external_request_id   TEXT,
        order_ticket          INTEGER,
        deal_ticket           INTEGER,
        deal_volume_units     INTEGER NOT NULL,
        observed_at           INTEGER NOT NULL,
        correlation_status    TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_external_ident
        ON external_close_events(terminal_id, position_identifier);
    CREATE UNIQUE INDEX IF NOT EXISTS uq_external_terminal_deal
        ON external_close_events(terminal_id, deal_ticket) WHERE deal_ticket IS NOT NULL;
    CREATE TABLE IF NOT EXISTS intent_terminal_result_map (
        terminal_id           TEXT NOT NULL,
        client_intent_id      TEXT NOT NULL,
        terminal_request_id   INTEGER NOT NULL,
        order_ticket          INTEGER,
        created_at_ms         INTEGER NOT NULL,
        PRIMARY KEY (terminal_id, client_intent_id),
        UNIQUE (terminal_id, terminal_request_id)
    );
    CREATE TABLE IF NOT EXISTS close_reauthorization_decisions (
        decision_id                    TEXT PRIMARY KEY,
        old_batch_id                   TEXT NOT NULL,
        old_client_intent_id           TEXT NOT NULL,
        terminal_id                    TEXT NOT NULL,
        position_ticket                INTEGER NOT NULL,
        position_identifier            INTEGER NOT NULL,
        expected_old_owner_instance_id TEXT NOT NULL,
        expected_old_owner_epoch       INTEGER NOT NULL,
        expected_old_owner_state       TEXT NOT NULL,
        expected_old_lease_version     INTEGER NOT NULL,
        expected_old_grant_seq         INTEGER NOT NULL,
        snapshot_id                    TEXT NOT NULL,
        snapshot_observed_at_ms        INTEGER NOT NULL,
        snapshot_ticket                INTEGER NOT NULL,
        snapshot_identifier            INTEGER NOT NULL,
        snapshot_direction             TEXT NOT NULL,
        snapshot_volume_units          INTEGER NOT NULL,
        snapshot_hash                  TEXT NOT NULL,
        evidence_summary               TEXT NOT NULL,
        evidence_hash                  TEXT NOT NULL,
        requested_by                   TEXT NOT NULL,
        reason                         TEXT,
        created_at_ms                  INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS close_reauthorization_decision_events (
        event_seq         INTEGER PRIMARY KEY AUTOINCREMENT,
        event_id          TEXT NOT NULL UNIQUE,
        decision_id       TEXT NOT NULL REFERENCES close_reauthorization_decisions(decision_id),
        event_type        TEXT NOT NULL,
        actor_id          TEXT NOT NULL,
        event_at_ms       INTEGER NOT NULL,
        evidence_hash     TEXT NOT NULL,
        reason            TEXT,
        new_batch_id      TEXT,
        UNIQUE (decision_id, event_type),
        CHECK (event_type IN ('APPROVED','REJECTED','EXECUTED')),
        CHECK ((event_type = 'EXECUTED' AND new_batch_id IS NOT NULL) OR
               (event_type <> 'EXECUTED' AND new_batch_id IS NULL))
    );
    CREATE INDEX IF NOT EXISTS idx_reauth_decision_events
        ON close_reauthorization_decision_events(decision_id, event_seq);
    CREATE TABLE IF NOT EXISTS position_close_lease_events (
        event_id              TEXT PRIMARY KEY,
        terminal_id           TEXT NOT NULL,
        position_ticket       INTEGER NOT NULL,
        position_identifier   INTEGER NOT NULL,
        old_batch_id          TEXT,
        new_batch_id          TEXT,
        old_lease_version     INTEGER NOT NULL,
        new_lease_version     INTEGER NOT NULL,
        old_owner_instance_id TEXT,
        new_owner_instance_id TEXT,
        old_owner_epoch       INTEGER,
        new_owner_epoch       INTEGER,
        old_grant_seq         INTEGER,
        new_grant_seq         INTEGER,
        old_client_intent_id  TEXT,
        decision_id           TEXT NOT NULL,
        evidence_hash         TEXT NOT NULL,
        event_type            TEXT NOT NULL,
        created_at_ms         INTEGER NOT NULL,
        UNIQUE (terminal_id, position_ticket, event_id)
    );
    """
    for stmt in v11_ddl.strip().split(";"):
        stmt = stmt.strip()
        if stmt:
            cur.execute(stmt)
    log.info("V11: ensured 6 F3 side tables")

    # ---- V12: MASTER_FLAT barrier marker on batch_close_orders ----
    cur.execute("PRAGMA table_info(batch_close_orders)")
    bco_cols_v12 = {row[1] for row in cur.fetchall()}
    v12_columns = {
        "barrier_ready": "INTEGER NOT NULL DEFAULT 0",
        "barrier_at_ms": "INTEGER",
        "barrier_expected": "INTEGER",
    }
    for col, decl in v12_columns.items():
        if col not in bco_cols_v12:
            cur.execute(f"ALTER TABLE batch_close_orders ADD COLUMN {col} {decl}")
            log.info("V12: added batch_close_orders.%s", col)
