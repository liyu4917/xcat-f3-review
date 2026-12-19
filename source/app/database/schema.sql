-- Trading Copier SQLite schema (WAL mode enabled in code)

CREATE TABLE IF NOT EXISTS terminals (
    id                TEXT PRIMARY KEY,
    name              TEXT NOT NULL,
    terminal_path     TEXT NOT NULL,
    login             INTEGER,
    server            TEXT,
    role              TEXT NOT NULL DEFAULT 'UNASSIGNED',
    enabled           INTEGER NOT NULL DEFAULT 1,
    blocked           INTEGER NOT NULL DEFAULT 0,
    signal_paused     INTEGER NOT NULL DEFAULT 0,
    enc_password      BLOB,
    account_currency  TEXT,
    account_name      TEXT,
    leverage          INTEGER,
    margin_mode       TEXT,
    mt5_version       TEXT,
    trade_allowed     INTEGER,
    algo_allowed      INTEGER,
    last_connected_at TEXT,
    last_error        TEXT,
    created_at        TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%S','now'))
);

CREATE TABLE IF NOT EXISTS slave_settings (
    terminal_id        TEXT PRIMARY KEY REFERENCES terminals(id) ON DELETE CASCADE,
    copy_enabled       INTEGER NOT NULL DEFAULT 1,
    direction          TEXT    NOT NULL DEFAULT 'SAME',   -- SAME / REVERSE (follow direction)
    lot_mode           TEXT    NOT NULL DEFAULT 'MULTIPLIER',
    lot_multiplier     REAL    NOT NULL DEFAULT 1.0,
    fixed_lot          REAL    NOT NULL DEFAULT 0.01,
    balance_ratio      REAL    NOT NULL DEFAULT 1.0,
    equity_ratio       REAL    NOT NULL DEFAULT 1.0,
    max_lot            REAL,
    max_positions      INTEGER,
    max_total_volume   REAL,
    max_slippage_points INTEGER NOT NULL DEFAULT 50,
    max_spread_points  INTEGER,
    min_free_margin    REAL,
    min_margin_level   REAL,
    stop_if_equity_below REAL,
    close_on_floating_loss REAL NOT NULL DEFAULT 0,  -- auto close all copied positions when floating loss (USD) >= X; 0=off
    copy_sl            INTEGER NOT NULL DEFAULT 1,
    copy_tp            INTEGER NOT NULL DEFAULT 1,
    sltp_mode          TEXT    NOT NULL DEFAULT 'ABSOLUTE',
    allow_stops_adjust INTEGER NOT NULL DEFAULT 0,
    copy_partial_close INTEGER NOT NULL DEFAULT 1,
    copy_pending       INTEGER NOT NULL DEFAULT 0,
    pending_price_mode TEXT    NOT NULL DEFAULT 'ABSOLUTE',
    allowed_symbols    TEXT    NOT NULL DEFAULT '',
    allowed_directions TEXT    NOT NULL DEFAULT 'BUY,SELL',
    max_price_deviation_percent REAL NOT NULL DEFAULT 3.0,
    auto_reconnect     INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS symbol_map (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    terminal_id   TEXT NOT NULL REFERENCES terminals(id) ON DELETE CASCADE,
    master_symbol TEXT NOT NULL,
    slave_symbol  TEXT,
    status        TEXT NOT NULL DEFAULT 'UNMAPPED',
    note          TEXT,
    updated_at    TEXT,
    UNIQUE(terminal_id, master_symbol)
);

-- Multi-master signal sources: which master account(s) each slave follows.
-- Empty rows for a slave => legacy fallback: follow the single master.
CREATE TABLE IF NOT EXISTS slave_sources (
    slave_terminal_id TEXT NOT NULL REFERENCES terminals(id) ON DELETE CASCADE,
    master_terminal_id TEXT NOT NULL REFERENCES terminals(id) ON DELETE CASCADE,
    master_login       INTEGER NOT NULL DEFAULT 0,
    created_at         TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%S','now')),
    PRIMARY KEY (slave_terminal_id, master_terminal_id)
);

CREATE TABLE IF NOT EXISTS events (
    id                TEXT PRIMARY KEY,
    event_key         TEXT NOT NULL,
    type              TEXT NOT NULL,
    master_login      INTEGER NOT NULL,
    master_symbol     TEXT,
    master_position_id INTEGER,
    master_order_id   INTEGER,
    master_deal_id    INTEGER,
    side              TEXT,
    volume            REAL,
    volume_before     REAL,
    price             REAL,
    sl                REAL,
    tp                REAL,
    profit            REAL,
    payload           TEXT,
    state             TEXT NOT NULL DEFAULT 'DETECTED',
    detected_at_ms    INTEGER NOT NULL,
    processed_at_ms   INTEGER,
    UNIQUE(master_login, event_key)
);
CREATE INDEX IF NOT EXISTS idx_events_pos ON events(master_position_id);

CREATE TABLE IF NOT EXISTS event_actions (
    id             TEXT PRIMARY KEY,
    event_id       TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    terminal_id    TEXT NOT NULL REFERENCES terminals(id) ON DELETE CASCADE,
    state          TEXT NOT NULL DEFAULT 'QUEUED',
    attempts       INTEGER NOT NULL DEFAULT 0,
    params         TEXT,
    result         TEXT,
    error_code     INTEGER,
    error_message  TEXT,
    sent_at_ms     INTEGER,
    completed_at_ms INTEGER,
    latency_detect_us INTEGER,
    latency_total_us  INTEGER,
    UNIQUE(event_id, terminal_id)
);
CREATE INDEX IF NOT EXISTS idx_actions_term ON event_actions(terminal_id, state);

CREATE TABLE IF NOT EXISTS copy_mappings (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    master_login        INTEGER NOT NULL,
    master_position_id  INTEGER NOT NULL,
    master_order_id     INTEGER NOT NULL DEFAULT 0,  -- 0 for position rows; ticket for pending rows (see UNIQUE below)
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
    UNIQUE(slave_terminal_id, master_login, master_position_id, master_order_id)
);
CREATE INDEX IF NOT EXISTS idx_map_master ON copy_mappings(master_position_id, status);

-- Per-master strategy overrides. A master (signal source) can carry its own
-- copy parameters; when dispatching ITS events these override the slave's
-- defaults. Absent row = use the slave's settings (legacy behaviour).
CREATE TABLE IF NOT EXISTS master_strategy (
    master_terminal_id TEXT PRIMARY KEY REFERENCES terminals(id) ON DELETE CASCADE,
    enabled            INTEGER NOT NULL DEFAULT 1,
    direction          TEXT    NOT NULL DEFAULT 'SAME',   -- SAME / REVERSE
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
);

-- Per (follower, signal-source) pair strategy. A follower can carry a
-- distinct parameter set for EACH master it follows. Fields mirror
-- slave_settings plus a direction flag. Absent row = fall back to the
-- master_strategy defaults, then to the follower's own settings.
CREATE TABLE IF NOT EXISTS slave_master_settings (
    slave_terminal_id    TEXT NOT NULL REFERENCES terminals(id) ON DELETE CASCADE,
    master_terminal_id   TEXT NOT NULL REFERENCES terminals(id) ON DELETE CASCADE,
    direction            TEXT    NOT NULL DEFAULT 'SAME',   -- SAME / REVERSE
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
    close_on_floating_loss REAL NOT NULL DEFAULT 0,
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
);

CREATE TABLE IF NOT EXISTS app_settings (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

-- =====================================================================
-- F0/F3 全平统一仲裁表（2026-12-14 接入，依 GPT 裁决）
-- 冻结语义来源于 f1_batch_close/f1_db.py，原样移植；纯追加，不改任何现有表。
-- 用途：copier.db 作为全平业务权威账本 + 单写入者执行权仲裁。
-- F3 独立 WAL 仅作执行器安全记录，不在此库。
-- =====================================================================

-- 全平批次主表：唯一意图身份，trigger_event_key 去重（六条来源统一）
CREATE TABLE IF NOT EXISTS batch_close_orders (
    batch_id            TEXT PRIMARY KEY,
    source_id           TEXT NOT NULL,
    source_path         TEXT NOT NULL DEFAULT '',       -- 六条来源标识
    master_login        INTEGER NOT NULL DEFAULT 0,
    source_epoch        TEXT NOT NULL,
    trigger_event_key   TEXT NOT NULL,
    direction           TEXT NOT NULL DEFAULT 'ALL',
    batch_state         TEXT NOT NULL,
    execution_owner     TEXT NOT NULL DEFAULT 'PENDING', -- PENDING/CLAIMED_BY_F3/RECONCILING/COMPLETED/UNKNOWN/FROZEN
    created_at_ms       INTEGER NOT NULL,
    closed_at_ms        INTEGER,
    last_error          TEXT,
    last_deal_count     INTEGER NOT NULL DEFAULT 0,
    last_submitted      INTEGER NOT NULL DEFAULT 0,
    updated_at_ms       INTEGER NOT NULL DEFAULT 0,
    attempt_count       INTEGER NOT NULL DEFAULT 0,
    barrier_ready       INTEGER NOT NULL DEFAULT 0,      -- P1 MASTER_FLAT 屏障放行标记
    barrier_at_ms       INTEGER,
    barrier_expected    INTEGER,
    UNIQUE(trigger_event_key, source_id, source_epoch)
);

-- 批次内受管仓位快照
CREATE TABLE IF NOT EXISTS batch_close_positions (
    batch_id              TEXT NOT NULL REFERENCES batch_close_orders(batch_id) ON DELETE CASCADE,
    terminal_id           TEXT NOT NULL,
    position_identifier   INTEGER NOT NULL,
    mapping_id            INTEGER NOT NULL,
    symbol                TEXT,
    side                  TEXT,
    snapshot_version      INTEGER NOT NULL,
    PRIMARY KEY (batch_id, terminal_id, position_identifier)
);

-- 批次内 ticket 状态与执行权归属
CREATE TABLE IF NOT EXISTS batch_close_tickets (
    batch_id              TEXT NOT NULL REFERENCES batch_close_orders(batch_id) ON DELETE CASCADE,
    terminal_id           TEXT NOT NULL,
    position_ticket       INTEGER NOT NULL,
    position_identifier   INTEGER NOT NULL,
    mapping_id            INTEGER NOT NULL,
    symbol                TEXT,
    side                  TEXT,
    target_volume         REAL NOT NULL,
    volume_step           REAL NOT NULL,
    target_volume_units   INTEGER NOT NULL,
    baseline_deal_ticket  INTEGER,
    baseline_remaining_units INTEGER,
    filled_units          INTEGER NOT NULL DEFAULT 0,
    remaining_units       INTEGER,
    grant_state           TEXT NOT NULL DEFAULT 'NONE',
    submit_state          TEXT NOT NULL DEFAULT 'NONE',
    submit_intent_ms      INTEGER,
    final_state           TEXT,
    close_owner           TEXT,
    owner_state           TEXT NOT NULL,
    lease_version         INTEGER NOT NULL DEFAULT 0,
    grant_seq             INTEGER,
    emergency_epoch       INTEGER,
    ack_received_ms       INTEGER,
    ack_persisted_ms      INTEGER,
    ownership_committed_ms INTEGER,
    grant_issued_ms       INTEGER,
    grant_acked_ms        INTEGER,
    submitted_ms          INTEGER,
    client_intent_id      TEXT,
    updated_at_ms         INTEGER,
    PRIMARY KEY (batch_id, terminal_id, position_ticket)
);
CREATE INDEX IF NOT EXISTS idx_bct_owner  ON batch_close_tickets(terminal_id, owner_state);
CREATE INDEX IF NOT EXISTS idx_bct_ident  ON batch_close_tickets(terminal_id, position_identifier, owner_state);

-- 平仓租约：PK(terminal,ticket) 保证同一时刻只有一个执行者（单写入者核心）
CREATE TABLE IF NOT EXISTS position_close_leases (
    terminal_id           TEXT NOT NULL,
    position_ticket       INTEGER NOT NULL,
    position_identifier   INTEGER NOT NULL,
    batch_id              TEXT,
    owner_channel         TEXT NOT NULL,
    owner_instance_id     TEXT NOT NULL,
    owner_epoch           INTEGER NOT NULL,
    lease_version         INTEGER NOT NULL DEFAULT 1,
    max_grant_seq         INTEGER NOT NULL DEFAULT 0,
    owner_state           TEXT NOT NULL,
    acquired_at_ms        INTEGER NOT NULL,
    released_at_ms        INTEGER,
    PRIMARY KEY (terminal_id, position_ticket)
);

-- 终端级急停围栏（泄漏号）
CREATE TABLE IF NOT EXISTS terminal_execution_fence (
    terminal_id           TEXT PRIMARY KEY,
    emergency_epoch       INTEGER NOT NULL DEFAULT 0,
    emergency_state       TEXT NOT NULL DEFAULT 'NORMAL',
    updated_at_ms         INTEGER NOT NULL
);

-- 批次级拒绝栅栏（CMD8 永久生效，人工清库才解除）
CREATE TABLE IF NOT EXISTS batch_close_reject_fence (
    batch_id              TEXT PRIMARY KEY,
    terminal_id           TEXT NOT NULL,
    reject_state          TEXT NOT NULL,
    reject_reason         TEXT NOT NULL,
    rejected_at_ms        INTEGER NOT NULL,
    updated_at_ms         INTEGER NOT NULL
);

-- 提交意图登记（call_attempted 条件更新 0→1 才获一次性下单权）
CREATE TABLE IF NOT EXISTS batch_close_submit_intents (
    batch_id              TEXT NOT NULL,
    terminal_id           TEXT NOT NULL,
    position_ticket       INTEGER NOT NULL,
    client_intent_id      TEXT NOT NULL,
    grant_seq             INTEGER NOT NULL,
    lease_version         INTEGER NOT NULL,
    emergency_epoch       INTEGER NOT NULL,
    intent_state          TEXT NOT NULL,
    call_attempted        INTEGER NOT NULL DEFAULT 0 CHECK (call_attempted IN (0,1)),
    call_authorized_at_ms INTEGER,
    created_at_ms         INTEGER NOT NULL,
    submitted_ms          INTEGER,
    submit_retcode        INTEGER,
    PRIMARY KEY (batch_id, terminal_id, position_ticket),
    UNIQUE (terminal_id, client_intent_id)
);
CREATE INDEX IF NOT EXISTS idx_intent_state ON batch_close_submit_intents(terminal_id, intent_state);

-- grant_seq 终端级单调计数器
CREATE TABLE IF NOT EXISTS terminal_grant_counters (
    terminal_id           TEXT PRIMARY KEY,
    last_grant_seq        INTEGER NOT NULL DEFAULT 0,
    updated_at_ms         INTEGER NOT NULL
);

-- 成交归因（六维）
CREATE TABLE IF NOT EXISTS batch_close_deals (
    batch_id            TEXT NOT NULL,
    terminal_id         TEXT NOT NULL,
    position_identifier INTEGER NOT NULL,
    position_ticket     INTEGER NOT NULL,
    client_intent_id    TEXT NOT NULL,
    terminal_request_id INTEGER,
    order_ticket        INTEGER,
    deal_ticket         INTEGER NOT NULL,
    deal_time_msc       INTEGER NOT NULL,
    deal_entry          INTEGER NOT NULL,
    deal_type           INTEGER NOT NULL,
    deal_volume         REAL NOT NULL,
    deal_volume_units   INTEGER NOT NULL,
    deal_position_id    INTEGER NOT NULL,
    lease_version       INTEGER NOT NULL,
    attribution_source  TEXT NOT NULL,
    raw_result          TEXT,
    created_at_ms       INTEGER NOT NULL,
    PRIMARY KEY (batch_id, terminal_id, deal_ticket),
    UNIQUE (terminal_id, deal_ticket)
);

-- F3 side tables (mirror f1_batch_close/f1_db.py SCHEMA_SQL, F0 §5.1).
-- Kept in sync by app/database/migrations.py V11 for existing DBs.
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
CREATE INDEX IF NOT EXISTS idx_external_ident ON external_close_events(terminal_id, position_identifier);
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
