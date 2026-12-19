"""Application controller: owns workers, IPC, engine threads and state.

Threading model:
- main/UI thread: Qt only, never blocks.
- per-terminal listener thread: accepts the worker's pipe connection.
- engine thread: consumes incoming worker messages (queue), runs master
  analysis, copy dispatch, DB writes (single writer -> consistent state).
- watchdog thread: restarts crashed worker processes.
- reconciler thread: periodic reconciliation.

Engine state machine: STOPPED -> RUNNING <-> PAUSED -> EMERGENCY.
PAUSE blocks opening events, keeps managing copied positions.
STOP halts dispatch after in-flight completion. EMERGENCY blocks everything
immediately and reports in-flight operations.
"""
from __future__ import annotations

import logging
import multiprocessing as mp
import os
import queue
import sqlite3
import threading
import time
import uuid
from typing import Optional

from app.core import constants as C
from app.core.utils import now_ms
from app.database.db import Database
from app.database.repository import Repository, default_data_dir
from app.engine.copy_engine import CopyEngine
from app.engine.master_analyzer import MasterAnalyzer
from app.engine.reconciler import Reconciler
from app.engine.state_store import StateStore
from app.engine.symbol_mapper import SymbolMapper
from app.ipc import protocol as P
from app.ipc.transport import (MessageConnection, accept_blocking,
                               create_listener, make_address)

log = logging.getLogger("controller")

RUNNING = True

# VPS 全平聚合窗口：同一终端在该毫秒窗口内到达的多个 CLOSE_FULL 复用一个
# batch_id。实测 VPS 全平 14 笔在 110ms 内到齐，400ms 留足抖动余量，又不至于
# 把后续独立单笔平仓并进来。窗口过期或批次已被 daemon 锁定则开新批次。
FULLCLOSE_MERGE_MS = 400


class TerminalRuntime:
    def __init__(self, row: sqlite3.Row):
        self.terminal_id: str = row["id"]
        self.row: dict = dict(row)
        self.snapshot: Optional[dict] = None
        self.snapshot_ms: int = 0
        self.symbols: list[str] = []
        self.specs_cache: dict[str, dict] = {}
        self.conn: Optional[MessageConnection] = None
        self.listener = None
        self.proc = None
        self.hello: Optional[dict] = None
        self.last_status: str = "DISCONNECTED"
        self.blocked: bool = bool(row["blocked"]) if "blocked" in row.keys() else False
        self.latency_ms: float = 0.0

    @property
    def snapshot_age_ms(self) -> int:
        return now_ms() - self.snapshot_ms if self.snapshot else 10**9

    def is_connected(self) -> bool:
        return (self.conn is not None and self.snapshot is not None
                and self.snapshot_age_ms < 10000)


class AppController:
    def __init__(self, data_dir: Optional[str] = None):
        self.data_dir = data_dir or default_data_dir()
        os.makedirs(self.data_dir, exist_ok=True)
        self.db = Database(os.path.join(self.data_dir, "data", "copier.db"))
        self.repo = Repository(self.db)
        # F3 全平统一仲裁（生产侧）；默认开关 fullclose_arbiter_enabled=0 关闭，
        # 只有 F3 执行器就位并显式开启后才 CLAIM，逐笔跟单冻结基线不受影响。
        from app.fullclose_arbiter import FullCloseIntentSubmitter
        self.fullclose_submitter = FullCloseIntentSubmitter(self.db)
        # PR-1E：CLAIM 前 F3 执行器健康门禁。None=跟随 fullclose_arbiter_enabled;
        # 显式 False 仅供测试/独立开发关闭（生产不得关闭）。
        self.f3_health_gate_enabled = None
        # VPS 全平聚合会话：同一终端在短窗口内到达的多个 CLOSE_FULL 事件复用
        # 一个 batch_id，让 daemon 一次握手并发平全部 ticket，而不是 N 次串行。
        # key=terminal_id -> {"batch_id", "last_ms", "collected_count", "seqs", "master_login"}
        # P1: collected_count/seqs 用于校验 MASTER_FLAT 屏障的 expected_count/seq 连续性。
        self._fullclose_session: dict[str, dict] = {}
        self.store = StateStore()
        self.mapper = SymbolMapper(self.repo)
        self.copy_engine = CopyEngine(self.repo, self.mapper)
        self.reconciler = Reconciler(self.repo, self._send_action)

        self.runtimes: dict[str, TerminalRuntime] = {}
        # 远程主账号资金快照 (cross 模式, 由 relay 低频上报), key=login.
        self._remote_master_snapshots: dict[int, dict] = {}
        self.engine_state: str = C.EngineState.STOPPED.value
        self.sync_existing_on_start: bool = False

        self._incoming: "queue.Queue[dict]" = queue.Queue(maxsize=10000)
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        # Multi-master: one analyzer + one snapshot per master terminal id.
        self._analyzers: dict[str, MasterAnalyzer] = {}
        self._master_snapshots: dict[str, dict] = {}
        # Legacy aliases kept for compatibility with any external references.
        self._analyzer: Optional[MasterAnalyzer] = None
        self._master_snapshot: Optional[dict] = None
        self._latencies_ms: list[float] = []
        # 本次运行期失败计数(重启清零), 供顶部状态栏显示; 不再读数据库累计.
        self._failed_runtime: int = 0
        self._startup_ms = now_ms()
        self._recon_running = threading.Event()
        # floating-loss auto-close cooldown: terminal_id -> last close ms
        self._float_loss_cooldown: dict[str, int] = {}

        # single-instance guard via guard pipe (Windows-only benefit; on other
        # platforms it still works through the address binding)
        self._guard_listener = None

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------

    def initialize(self) -> None:
        self._guard()
        for row in self.repo.get_terminals():
            rt = TerminalRuntime(row)
            rt.row["settings"] = self.repo.get_slave_settings(rt.terminal_id)
            self.runtimes[rt.terminal_id] = rt
        lang = self.repo.get_setting("language", "fa")
        self.engine_state = self.repo.get_setting("engine_state",
                                                  C.EngineState.STOPPED.value)
        if self.engine_state == C.EngineState.RUNNING.value:
            # never auto-resume copying after a restart; require explicit START
            self.engine_state = C.EngineState.STOPPED.value
            # persist the reset so DB state matches UI (else events get
            # misjudged as RUNNING while the engine is really STOPPED)
            self.repo.set_setting("engine_state", self.engine_state)
        self.store.update(language=lang, engine_state=self.engine_state)

        self._start_all_workers()
        self._spawn_thread(self._engine_loop, "engine")
        self._spawn_thread(self._watchdog_loop, "watchdog")
        self._spawn_thread(self._reconcile_loop, "reconciler")
        log.info("controller initialized with %d terminals",
                 len(self.runtimes))

    def _guard(self) -> None:
        """Try to bind a guard address; exit flow if another instance runs."""
        try:
            addr = make_address("__guard__")
            self._guard_listener = create_listener(addr)
        except OSError:
            log.error("another instance is already running")
            raise SystemExit("Trading Copier is already running.")

    def shutdown(self) -> None:
        self._stop.set()
        for rt in self.runtimes.values():
            try:
                if rt.conn is not None:
                    rt.conn.send(P.shutdown())
            except Exception:
                pass
            try:
                if rt.proc is not None and rt.proc.is_alive():
                    rt.proc.join(timeout=2)
                    if rt.proc.is_alive():
                        rt.proc.terminate()
            except Exception:
                pass
            try:
                if rt.listener is not None:
                    rt.listener.close()
            except Exception:
                pass
        try:
            if self._guard_listener:
                self._guard_listener.close()
        except Exception:
            pass
        self.repo.set_setting("engine_state", C.EngineState.STOPPED.value)
        self.db.close()
        log.info("controller shut down")

    # ------------------------------------------------------------------
    # workers management
    # ------------------------------------------------------------------

    def _start_all_workers(self) -> None:
        for rt in self.runtimes.values():
            # XCAT-Cross: remote MASTER signals arrive via the WSS bridge,
            # not a local MT5 terminal. Starting a local worker for it only
            # produces endless "account mismatch" retries against the slave MT5.
            if getattr(self, "cross_mode", False) and \
                    rt.row.get("role") == C.Role.MASTER.value:
                log.info("cross mode: skip local worker for remote MASTER %s",
                         rt.terminal_id)
                continue
            self._start_worker(rt)

    def _start_worker(self, rt: TerminalRuntime) -> None:
        if rt.listener is None:
            try:
                rt.listener = create_listener(make_address(rt.terminal_id))
            except OSError as exc:
                log.error("cannot bind listener for %s: %s", rt.terminal_id, exc)
                return
            self._spawn_thread(lambda rt=rt: self._listener_loop(rt),
                               f"listener-{rt.terminal_id[:8]}")
        self._spawn_worker_process(rt)

    def _spawn_worker_process(self, rt: TerminalRuntime) -> None:
        if rt.proc is not None and rt.proc.is_alive():
            return
        settings = rt.row.get("settings") or self.repo.get_slave_settings(rt.terminal_id)
        password = None
        if rt.row.get("enc_password"):
            try:
                from app.security.dpapi import unprotect_from_str
                password = unprotect_from_str(
                    rt.row["enc_password"] if isinstance(rt.row["enc_password"], str)
                    else rt.row["enc_password"].decode("ascii")).decode("utf-8")
            except Exception as exc:
                log.warning("cannot decrypt stored password: %s", exc)
        cfg = {
            "terminal_id": rt.terminal_id,
            "terminal_path": rt.row["terminal_path"],
            "login": rt.row.get("login"),
            "password": password,
            "server": rt.row.get("server"),
            "is_master": rt.row.get("role") == C.Role.MASTER.value,
            "poll_ms_master": self.repo.get_setting_int("poll_ms_master", 50),
            "poll_ms_slave": self.repo.get_setting_int("poll_ms_slave", 250),
            "deal_window_sec": self.repo.get_setting_int("deal_window_sec", 600),
            "slippage_points": settings.get("max_slippage_points", 50),
            "precheck_margin": bool(self.repo.get_setting_int("precheck_margin", 1)),
            # P2 open-latency switches (default off = legacy behavior).
            "fast_fill_confirm": self.repo.get_setting_int("fast_fill_confirm", 0),
            # Stage A perf switches — set any to 0 in settings to roll back that
            # optimization independently without reverting code.
            "single_exec_queue": self.repo.get_setting_int("single_exec_queue", 1),
            "lazy_deal_history": self.repo.get_setting_int("lazy_deal_history", 1),
            "cache_symbol_specs": self.repo.get_setting_int("cache_symbol_specs", 1),
            "detailed_timing": self.repo.get_setting_int("detailed_timing", 1),
            # F3 全平单写入者：worker 查执行权用的 copier.db 路径。
            # app_settings.fullclose_arbiter_enabled=0 可整开关回退旧逐笔行为。
            "fullclose_db_path": (
                os.path.join(self.data_dir, "data", "copier.db")
                if self.repo.get_setting_int("fullclose_arbiter_enabled", 0) else ""
            ),
        }
        from app.workers.worker_main import worker_process_entry
        ctx = mp.get_context("spawn")
        rt.proc = ctx.Process(target=worker_process_entry,
                              args=(cfg, make_address(rt.terminal_id)),
                              daemon=True, name=f"worker-{rt.terminal_id[:8]}")
        rt.proc.start()
        rt.last_status = "CONNECTING"

    def _listener_loop(self, rt: TerminalRuntime) -> None:
        """Accept worker connections on this terminal's dedicated pipe.

        Keeps accepting forever (a reconnected worker must be able to
        re-attach); unblocked at shutdown by listener.close().
        """
        while not self._stop.is_set():
            try:
                conn = accept_blocking(rt.listener)
            except (OSError, EOFError, AttributeError):
                return  # listener closed -> shutdown
            rt.conn = conn
            self._incoming.put({"type": "_internal", "kind": "pipe_connected",
                                "terminal_id": rt.terminal_id})
            # drain this connection until the pipe dies
            while not self._stop.is_set():
                msg, alive = conn.recv_message(timeout=0.5)
                if not alive:
                    break
                if msg is None:
                    continue
                msg["terminal_id"] = msg.get("terminal_id") or rt.terminal_id
                try:
                    self._incoming.put_nowait(msg)
                except queue.Full:
                    log.error("incoming queue full; dropping %s", msg.get("type"))
            rt.conn = None
            self._incoming.put({"type": "_internal", "kind": "pipe_lost",
                                "terminal_id": rt.terminal_id})
            # loop back to accept the respawned worker's connection

    def _watchdog_loop(self) -> None:
        while not self._stop.is_set():
            for rt in list(self.runtimes.values()):
                # XCAT-Cross: remote MASTER has no local MT5 worker by design;
                # its signals arrive via the WSS bridge.  Keep the watchdog in
                # sync with _start_all_workers(), otherwise it respawns the
                # MASTER worker every 3s forever (account mismatch loop).
                if getattr(self, "cross_mode", False) and \
                        rt.row.get("role") == C.Role.MASTER.value:
                    continue
                if rt.proc is None or not rt.proc.is_alive():
                    settings = rt.row.get("settings") or {}
                    if settings.get("auto_reconnect", 1):
                        log.info("watchdog respawning worker %s",
                                 rt.terminal_id[:8])
                        try:
                            self._spawn_worker_process(rt)
                        except Exception:
                            log.exception("respawn failed for %s",
                                          rt.terminal_id[:8])
            self._stop.wait(3.0)

    # ------------------------------------------------------------------
    # engine loop
    # ------------------------------------------------------------------

    def _spawn_thread(self, target, name: str) -> None:
        t = threading.Thread(target=target, name=name, daemon=True)
        t.start()
        self._threads.append(t)

    def _engine_loop(self) -> None:
        while not self._stop.is_set():
            try:
                msg = self._incoming.get(timeout=0.25)
            except queue.Empty:
                continue
            try:
                self._handle_message(msg)
            except Exception:
                log.exception("engine message handling failed: %r", msg)

    def _handle_message(self, msg: dict) -> None:
        mtype = msg.get("type")
        tid = msg.get("terminal_id")
        if mtype == "_internal":
            rt = self.runtimes.get(tid)
            if rt is not None:
                rt.last_status = ("CONNECTED" if msg["kind"] == "pipe_connected"
                                  else "DISCONNECTED")
                if msg["kind"] == "pipe_lost":
                    self._fail_stale_actions(rt)
            self._publish_state()
            return
        rt = self.runtimes.get(tid)
        if rt is None:
            return

        if mtype == P.MSG_HELLO:
            self._on_hello(rt, msg)
        elif mtype == P.MSG_SNAPSHOT:
            self._on_snapshot(rt, msg)
        elif mtype == P.MSG_ACTION_RESULT:
            self._on_action_result(rt, msg)
        elif mtype == P.MSG_STATUS:
            rt.last_status = msg.get("state", "UNKNOWN")
            if msg.get("state") == "ACCOUNT_RESTORED" and rt.blocked:
                # Worker confirms the configured account is back; do NOT auto
                # resume trading here (UI requires explicit user action).
                self.store.add_activity(
                    now_ms(),
                    f"[{rt.row['name']}] 账号已恢复匹配，可在右键菜单手动恢复",
                    "warn")
            if msg.get("message"):
                self.store.add_activity(now_ms(),
                                        f"[{rt.row['name']}] {msg['message']}",
                                        "warn")
            self._publish_state()
        elif mtype == P.MSG_ACCOUNT_DRIFT:
            self._on_account_drift(rt, msg)
        elif mtype == P.MSG_SYMBOLS_SPECS:
            for spec in msg.get("specs", []):
                rt.specs_cache[spec["symbol"]] = spec

    def _block_on_account_drift(self, rt: TerminalRuntime, expected_login,
                                actual_login, expected_server="",
                                actual_server="") -> None:
        """Safety interlock: the terminal logged into a different account than
        configured. Block the terminal immediately, stop its copying/signals,
        drop its analyzer baseline, and raise a loud Chinese alert."""
        if rt.blocked:
            return
        rt.blocked = True
        self.repo.update_terminal(rt.terminal_id, blocked=1)
        # Stop this account's activity, but keep the account registered.
        role = rt.row.get("role")
        if role == C.Role.SLAVE.value:
            self.repo.update_slave_settings(rt.terminal_id, copy_enabled=0)
            if isinstance(rt.row.get("settings"), dict):
                rt.row["settings"]["copy_enabled"] = 0
        elif role == C.Role.MASTER.value:
            self.repo.update_terminal(rt.terminal_id, signal_paused=1)
            rt.row["signal_paused"] = 1
        # Drop analyzer + snapshot so nothing is replayed from this account.
        self._analyzers.pop(rt.terminal_id, None)
        self._master_snapshots.pop(rt.terminal_id, None)
        exp = f"{expected_login or '—'}"
        act = f"{actual_login or '—'}"
        alert = (f"账号已变更 [{rt.row['name']}]：配置 {exp} → 当前 {act}；"
                 f"已自动停止该账户跟单与发信号，请在 MT5 切回配置账号后"
                 f"右键恢复")
        self.store.add_alert(alert)
        self.store.add_activity(now_ms(), alert, "error")
        log.warning(alert)

    def _on_account_drift(self, rt: TerminalRuntime, msg: dict) -> None:
        """Worker reported a runtime account switch."""
        expected = msg.get("expected_login")
        actual = msg.get("actual_login")
        server = msg.get("server", "")
        self._block_on_account_drift(rt, expected, actual,
                                     rt.row.get("server"), server)
        self._publish_state()

    def resume_account(self, tid: str) -> bool:
        """Right-click recovery: unblock ONLY if the terminal is now on the
        configured account. Re-baselines the analyzer; does not auto-resume
        copying (user must press START / resume signal explicitly)."""
        rt = self.runtimes.get(tid)
        if rt is None or not rt.blocked:
            return False
        reg_login = rt.row.get("login")
        snap = rt.snapshot or {}
        actual = int(snap.get("login", 0) or 0)
        if reg_login and actual and actual != int(reg_login):
            self.store.add_activity(
                now_ms(),
                f"[{rt.row['name']}] 恢复失败：MT5 当前账号仍为 {actual}，"
                f"请先切回 {reg_login}", "error")
            return False
        # Unblock.
        rt.blocked = False
        self.repo.update_terminal(tid, blocked=0)
        rt.row["blocked"] = 0
        self._analyzers.pop(tid, None)
        self._master_snapshots.pop(tid, None)
        # Ask the worker to re-verify too (clears its drift flag).
        if rt.conn:
            try:
                rt.conn.send(P.recheck_account())
            except Exception:
                pass
        self.store.add_activity(
            now_ms(),
            f"[{rt.row['name']}] 账号已核对通过，已解除封锁；请按需重新启动跟单/发信号",
            "warn")
        self._publish_state()
        return True

    def _on_hello(self, rt: TerminalRuntime, msg: dict) -> None:
        rt.hello = msg
        rt.symbols = msg.get("symbols", []) or []
        account = msg.get("account") or {}
        if msg.get("ok"):
            login = int(account.get("login", 0) or 0)
            server = str(account.get("server", ""))
            reg_login = rt.row.get("login")
            reg_server = rt.row.get("server")
            if not reg_login and login:
                # first hello: adopt the terminal's current session identity
                self.repo.update_terminal(rt.terminal_id, login=login, server=server)
                rt.row["login"], rt.row["server"] = login, server
                reg_login, reg_server = login, server
            elif reg_login and not reg_server and server:
                # server was left blank when adding the account (optional):
                # backfill the real server the terminal reports so the UI
                # does not show "None" and future drift checks have it too.
                self.repo.update_terminal(rt.terminal_id, server=server)
                rt.row["server"] = server
                reg_server = server
            # account-change detection: login (+ server when known) must match
            # the registered terminal identity. Route through one handler.
            server_changed = bool(reg_server and server and server != reg_server)
            if reg_login and (login != reg_login or server_changed):
                self._block_on_account_drift(rt, reg_login, login,
                                             reg_server, server)
            else:
                self.repo.update_terminal(
                    rt.terminal_id,
                    account_currency=account.get("currency"),
                    account_name=account.get("name"),
                    leverage=account.get("leverage"),
                    mt5_version=msg.get("mt5_version"),
                    trade_allowed=int(bool(account.get("trade_allowed"))),
                    algo_allowed=int(bool(account.get("terminal_trade_allowed"))),
                    last_connected_at=time.strftime(
                        "%Y-%m-%d %H:%M:%S", time.localtime()),
                    last_error=None,
                )
                rt.row.update({
                    "account_currency": account.get("currency"),
                    "account_name": account.get("name"),
                })
            # proactively cache specs for mapped symbols
            maps = self.repo.list_symbol_maps(rt.terminal_id)
            want = [m["slave_symbol"] for m in maps if m["slave_symbol"]]
            self._send_action(rt.terminal_id, uuid.uuid4().hex,
                              P.ACT_GET_SYMBOL_SPECS, {"symbols": want})
        else:
            err = msg.get("error") or "terminal not logged in"
            self.repo.update_terminal(rt.terminal_id, last_error=err)
            self.store.add_activity(now_ms(),
                                    f"[{rt.row['name']}] connect failed: {err}",
                                    "error")
        self._publish_state()

    def _on_snapshot(self, rt: TerminalRuntime, msg: dict) -> None:
        snap = msg.get("snapshot") or {}
        rt.snapshot = snap
        rt.snapshot_ms = now_ms()
        rt.latency_ms = float((msg.get("latencies") or {}).get("build_ms", 0.0))

        # account drift detection on every snapshot (cheap)
        reg_login = rt.row.get("login")
        if reg_login and snap.get("login") and \
                int(snap["login"]) != int(reg_login):
            if not rt.blocked:
                self._block_on_account_drift(
                    rt, reg_login, int(snap["login"]),
                    rt.row.get("server"), snap.get("server", ""))

        if rt.row.get("role") == C.Role.SLAVE.value:
            self._check_early_pending_fill(rt, snap)

        if rt.row.get("role") == C.Role.MASTER.value:
            self._master_snapshots[rt.terminal_id] = snap
            # legacy aliases point at the most recent master snapshot
            self._master_snapshot = snap
            # Per-master "pause signals": keep the snapshot/telemetry flowing
            # (so the UI stays live) but do not feed the analyzer -> no new
            # events are produced for this master. On resume we re-baseline so
            # trades opened while paused are NOT replayed retroactively.
            if not rt.row.get("signal_paused"):
                self._on_master_snapshot(rt.terminal_id, snap)
        self._publish_state()

    def _on_master_snapshot(self, master_tid: str, snap: dict) -> None:
        master_login = int(snap.get("login", 0) or 0)
        analyzer = self._analyzers.get(master_tid)
        if analyzer is None:
            analyzer = MasterAnalyzer(master_login)
            self._analyzers[master_tid] = analyzer
            self._analyzer = analyzer  # legacy alias
        events = analyzer.analyze(snap)
        if not events:
            return
        # Only dispatch to slaves bound to THIS master. Slaves with no
        # explicit bindings use the legacy fallback (follow the canonical
        # single master), preserving 1-master setups unchanged.
        slave_rts = self._active_slave_runtimes(master_tid)
        for ev in events:
            self._dispatch_event(ev, master_login, slave_rts, snap,
                                 master_tid=master_tid)
        # ask for newly requested specs
        for rt in slave_rts:
            want = rt.pop("request_specs", None)
            if want:
                self._send_action(rt.terminal_id, uuid.uuid4().hex,
                                  P.ACT_GET_SYMBOL_SPECS, {"symbols": want})

    def _slave_follows_master(self, slave_tid: str, master_tid: str) -> bool:
        """True if slave should receive this master's signals."""
        sources = self.repo.get_signal_sources(slave_tid)
        if sources:
            return master_tid in sources
        # legacy fallback: only the canonical (first) master
        master = self.repo.get_master()
        return master is not None and master["id"] == master_tid

    def _master_strategy_override(self, master_tid: Optional[str]) -> dict:
        """Return per-signal-source strategy overrides that should replace a
        follower's defaults when dispatching this master's events. Returns {}
        when the master has no strategy row or it is disabled."""
        if not master_tid:
            return {}
        try:
            st = self.repo.get_master_strategy(master_tid)
        except Exception:
            return {}
        # updated_at_ms==0 means no row was ever saved -> pure defaults.
        if not st or not st.get("enabled") or not st.get("updated_at_ms"):
            return {}
        # Only override fields that were explicitly set (not None/empty).
        skip = {"master_terminal_id", "enabled", "note", "updated_at_ms"}
        out = {}
        for k, v in st.items():
            if k in skip or v is None:
                continue
            if isinstance(v, str) and v.strip() == "":
                continue
            out[k] = v
        return out

    def _effective_slave_settings(self, slave_tid: str,
                                  master_tid: Optional[str]) -> dict:
        """Resolve the settings actually used when this follower copies this
        signal source. Priority: dedicated (slave x master) > master strategy
        > follower's own defaults."""
        settings = dict(self.repo.get_slave_settings(slave_tid))
        # ensure a direction key always exists (engine reads it safely)
        settings.setdefault("direction", "SAME")
        # Account-level master switches are global: the right-click start/stop
        # toggle and the "copy pending orders" checkbox are written to the
        # account-level row and shown by the UI. A per-master dedicated row
        # auto-created by older builds may still carry a stale 0 for these
        # fields (e.g. copy_pending), which would silently override the user's
        # account-level choice. Pin them to the account-level values so the
        # checkbox always wins. Other params still follow dedicated > master
        # strategy > account default.
        account_master_switches = {
            k: settings.get(k)
            for k in ("copy_enabled", "copy_pending")
        }
        if master_tid:
            # layer 2: per-master batch defaults
            st = self._master_strategy_override(master_tid)
            if st:
                settings.update(st)
            # layer 3: dedicated per (slave, master)
            dedicated = None
            try:
                dedicated = self.repo.get_slave_master_settings(
                    slave_tid, master_tid)
            except Exception:
                pass
            if dedicated:
                for k, v in dedicated.items():
                    if k in ("slave_terminal_id", "master_terminal_id",
                             "note", "updated_at_ms"):
                        continue
                    if v is None:
                        continue
                    settings[k] = v
        # reapply account-level master switches after all overlays
        for k, v in account_master_switches.items():
            if v is not None:
                settings[k] = v
        return settings

    def _active_slave_runtimes(self, master_tid: Optional[str] = None) -> list[dict]:
        out = []
        for rt in self.runtimes.values():
            if rt.row.get("role") != C.Role.SLAVE.value or rt.blocked:
                continue
            # Account-level master switch: the right-click "start/stop copy"
            # toggle writes slave_settings.copy_enabled and this is exactly
            # what the UI shows as "未启动/已启动". It must be checked FIRST,
            # before any per-master override: a dedicated slave_master_settings
            # row defaults copy_enabled=1 and would otherwise re-enable a
            # follower the user explicitly stopped (issue #45).
            acct_settings = rt.row.get("settings") or {}
            if not acct_settings.get("copy_enabled"):
                continue
            if master_tid is not None and not self._slave_follows_master(
                    rt.terminal_id, master_tid):
                continue
            settings = self._effective_slave_settings(rt.terminal_id, master_tid)
            # Per-master switch: honour a follower that was stopped for this
            # specific signal source without affecting other masters.
            if not settings.get("copy_enabled"):
                continue
            out.append({
                "terminal_id": rt.terminal_id,
                "settings": settings,
                "snapshot": rt.snapshot,
                "snapshot_age_ms": rt.snapshot_age_ms,
                "symbols": rt.symbols,
                "specs_cache": rt.specs_cache,
                "open_positions_count": len(rt.snapshot.get("positions", []))
                if rt.snapshot else 0,
                "open_total_volume": sum(float(p.get("volume", 0.0))
                                         for p in rt.snapshot.get("positions", []))
                if rt.snapshot else 0.0,
            })
        return out

    def _dispatch_event(self, ev: dict, master_login: int,
                        slave_rts: list[dict], master_snap: dict,
                        master_tid: Optional[str] = None) -> None:
        # Direction (SAME/REVERSE) is resolved per-follower inside the copy
        # engine from each rt's effective settings, so different followers of
        # the same signal source may take opposite sides independently.
        t0 = time.perf_counter()
        state = self.copy_engine.plan_and_dispatch(
            ev, master_snap, slave_rts, self._send_action, self.engine_state,
            master_balance=float(master_snap.get("balance", 0.0)),
            master_equity=float(master_snap.get("equity", 0.0)))
        dur_us = int((time.perf_counter() - t0) * 1_000_000)
        label = (f"MASTER {ev.get('side','')} {ev.get('symbol','')} "
                 f"{ev.get('volume','')} {ev['type'].replace('POSITION_', '')}"
                 + (f" -> {state}" if state != C.EventState.VERIFIED.value else ""))
        self.store.add_activity(ev["detected_at_ms"], label,
                                "info" if state not in (
                                    C.EventState.FAILED.value,) else "error")
        log.info("event %s %s dispatched in %dus", ev["type"],
                 ev["event_key"], dur_us)
        # XCAT-Cross relay 快车道: 与旧扫描路径 _process_snapshot 保持一致,
        # 把 copy_engine 因缺合约规格登记的 request_specs 发给 worker。
        # 否则快车道下 specs_cache 永远为空, 所有开仓被静默跳过 (specs pending)。
        for rt in slave_rts:
            want = rt.pop("request_specs", None)
            if want:
                self._send_action(rt["terminal_id"], uuid.uuid4().hex,
                                  P.ACT_GET_SYMBOL_SPECS, {"symbols": want})

    def _on_action_result(self, rt: TerminalRuntime, msg: dict) -> None:
        action_id = msg["action_id"]
        now = now_ms()
        sent_ms = None
        if action := self.repo.get_action(action_id):
            sent_ms = action["sent_at_ms"]
        total_us = int((now - sent_ms) * 1000) if sent_ms else 0

        # Upstream bug: the worker returns symbol specs inside ACTION_RESULT.data,
        # but the cache was only populated from a standalone MSG_SYMBOLS_SPECS
        # message that the worker never sends. Result: specs_cache stays empty
        # forever and every trade is BLOCKED with "specs pending". Cache them here.
        data = msg.get("data") or {}
        if isinstance(data, dict) and data.get("specs"):
            for spec in data["specs"]:
                if isinstance(spec, dict) and spec.get("symbol"):
                    rt.specs_cache[spec["symbol"]] = spec
                    log.info("cached specs for %s from action result", spec["symbol"])
        self.copy_engine.on_action_result(
            action_id, bool(msg.get("ok")), msg.get("data") or {},
            msg.get("error", ""), int(msg.get("error_code") or 0),
            int(msg.get("retcode") or 0), msg.get("latencies") or {}, total_us)
        ok = bool(msg.get("ok"))
        # 成功跟单记录本次端到端延迟, 供顶部状态栏 avg/P95 显示.
        # 只统计成功的开/平仓动作, 失败的响应耗时不混入.
        if ok and total_us > 0:
            self.note_copy_latency(total_us / 1000.0)
        self.store.add_activity(
            now,
            f"[{rt.row['name']}] {('OK' if ok else 'FAIL: ' + msg.get('error', ''))} "
            f"({total_us/1000:.1f}ms)",
            "info" if ok else "error")
        if not ok:
            self._failed_runtime += 1
            self.store.add_alert(f"Copy action failed on {rt.row['name']}: "
                                 f"{msg.get('error', 'unknown')}")
        self._publish_state()

    def _fail_stale_actions(self, rt: TerminalRuntime) -> None:
        for row in self.repo.fail_stale_sent_actions(rt.terminal_id, 0):
            self.store.add_activity(
                now_ms(),
                f"[{rt.row['name']}] in-flight action lost -> needs reconciliation",
                "warn")

    # ------------------------------------------------------------------
    # floating-loss auto-close
    # ------------------------------------------------------------------

    @staticmethod
    def _is_cent_account(snap: dict, row: dict) -> bool:
        """Detect a cent account so the USD threshold can be converted.
        MT5 cent accounts usually report currency 'USC'/'USD Cent' or carry
        'cent' in the account name / server."""
        parts = [
            str(snap.get("currency") or ""),
            str(snap.get("account_name") or ""),
            str(snap.get("server") or row.get("server") or ""),
        ]
        text = " ".join(parts).lower()
        return "cent" in text or "usc" in text

    def _check_floating_loss_stop(self) -> None:
        """For each active follower, if account floating loss (converted to
        USD) reached the configured threshold, close all its copied positions.
        Only mapped/copied positions are closed; manual trades are untouched.
        A 60s cooldown prevents repeated close orders while the first batch is
        still being confirmed by the worker."""
        now = now_ms()
        for tid, rt in self.runtimes.items():
            if rt.row.get("role") != C.Role.SLAVE.value or rt.blocked:
                continue
            settings = self._effective_slave_settings(tid, None)
            threshold = settings.get("close_on_floating_loss") or 0.0
            try:
                threshold = float(threshold)
            except (TypeError, ValueError):
                threshold = 0.0
            if threshold <= 0:
                continue
            snap = rt.snapshot
            if snap is None or not rt.is_connected():
                continue
            # profit is negative when floating loss. Snap profit is quoted in
            # the account currency; cent accounts need /100 to reach USD.
            profit = float(snap.get("profit", 0.0) or 0.0)
            if profit >= 0:
                continue
            divisor = 100.0 if self._is_cent_account(snap, rt.row) else 1.0
            loss_usd = abs(profit) / divisor
            if loss_usd < threshold:
                continue
            # cooldown guard
            last = self._float_loss_cooldown.get(tid, 0)
            if now - last < 60_000:
                continue
            sent = self.close_slave_positions(tid)
            self._float_loss_cooldown[tid] = now
            acc = f"{rt.row.get('name') or tid}"
            alert = (f"浮亏自动平仓 [{acc}]：当前浮亏 {loss_usd:.2f} 美元 "
                     f"≥ 阈值 {threshold:.2f}，已发出平仓 {sent} 笔")
            self.store.add_alert(alert)
            self.store.add_activity(now, alert, "warn")
            log.warning("floating-loss auto-close on %s: loss=%.2f >= %.2f, sent=%d",
                        tid, loss_usd, threshold, sent)

    # early pending fill: slave pending filled before master (#52)
    # ------------------------------------------------------------------

    def _check_early_pending_fill(self, rt, snap: dict) -> None:
        """A followed pending order on the slave can fill before the master's
        own order (different brokers/feeds). Mark such mappings EARLY_FILL so
        the master fill can CLAIM it instead of opening a duplicate, and the
        reconcile loop can close it if the master never fills."""
        tid = rt.terminal_id
        pending = [m for m in self.repo.list_pending_mappings(tid)
                   if m["status"] == C.MappingStatus.PENDING_ORDER.value]
        if not pending:
            return
        deals = snap.get("deals") or []
        # order ticket -> position id, for opening deals only
        filled_by_order: dict[int, int] = {}
        for d in deals:
            try:
                if int(d.get("entry", -1)) not in (C.DEAL_ENTRY_IN,
                                                   C.DEAL_ENTRY_INOUT):
                    continue
                oid = int(d.get("order", 0) or 0)
                pid = int(d.get("position_id", 0) or 0)
                if oid and pid:
                    filled_by_order[oid] = pid
            except (TypeError, ValueError):
                continue
        if not filled_by_order:
            return
        for m in pending:
            m = dict(m)
            slave_oid = int(m.get("slave_order_id") or 0)
            pos_id = filled_by_order.get(slave_oid, 0)
            if not pos_id:
                continue
            self.repo.update_mapping(
                m["id"], status=C.MappingStatus.EARLY_FILL.value,
                slave_position_id=pos_id)
            acc = rt.row.get("name") or tid
            alert = (f"挂单提前成交 [{acc}]：跟随挂单 {slave_oid} 已先于主账号成交，"
                     f"已登记待确认；约 {C.EARLY_FILL_GRACE_MS // 1000} 秒内主账号"
                     f"若未跟上将自动平掉该仓位。")
            self.store.add_alert(alert)
            self.store.add_activity(now_ms(), alert, "warn")
            log.warning("early pending fill on %s: order=%s pos=%s -> EARLY_FILL",
                        tid, slave_oid, pos_id)

    def _check_early_fill_timeout(self) -> None:
        """Close orphan slave positions whose master never filled in time."""
        now = now_ms()
        for row in self.repo.list_early_fill_mappings():
            m = dict(row)
            changed = int(m.get("updated_at_ms") or now)
            if now - changed < C.EARLY_FILL_GRACE_MS:
                continue
            tid = m["slave_terminal_id"]
            spid = int(m.get("slave_position_id") or 0)
            rt = self.runtimes.get(tid)
            if spid and rt is not None and rt.conn is not None:
                action_id = uuid.uuid4().hex
                ev_id = self.repo.insert_synthetic_event(
                    "EARLY_FILL_TIMEOUT",
                    f"master order {m.get('master_order_id')} never filled")
                # A3: carry mapping_id so the worker result can locate and
                # verify this mapping (synthetic event has master_pos=0).
                # Kimi round 3: atomic reserve replaces check-then-insert;
                # if a close is already in flight, skip this cycle entirely.
                params = {"slave_position_id": spid, "_reconcile": True,
                          "mapping_id": m["id"], "_type": "close_full"}
                if not self.repo.reserve_close_action_if_absent(
                        action_id, ev_id, tid, params):
                    continue
                sent = self._send_action(
                    tid, action_id, "close_full", {"slave_position_id": spid})
                if sent:
                    self.repo.update_action(
                        action_id, state=C.ActionState.SENT.value, sent_at_ms=now)
                    # A3: sending is NOT closing — wait for verified result.
                else:
                    # send failed: reserved action -> reconciliation, no resend.
                    self.repo.update_action(
                        action_id, state=C.ActionState.RECONCILIATION_REQUIRED.value,
                        completed_at_ms=now,
                        error_message="early-fill timeout close: worker unavailable")
            else:
                # A3 (was the worst bug): no worker / no valid position id means
                # NO close was even sent — must never mark CLOSED.
                self.repo.update_mapping(
                    m["id"], status=C.MappingStatus.RECONCILE.value,
                    error_message="early-fill timeout: worker unavailable, not closed")
            acc = (rt.row.get("name") if rt is not None else None) or tid
            alert = (f"挂单提前成交处理 [{acc}]：主账号在 "
                     f"{C.EARLY_FILL_GRACE_MS // 1000} 秒内未成交，"
                     f"已发出平仓请求，等待成交核验。")
            self.store.add_alert(alert)
            self.store.add_activity(now, alert, "warn")
            log.warning("early-fill timeout on %s: closed mapping %s", tid, m["id"])

    # reconcile loop
    # ------------------------------------------------------------------

    def _reconcile_loop(self) -> None:
        while not self._stop.is_set():
            self._stop.wait(30)
            if self._stop.is_set():
                return
            if self._recon_running.is_set():
                continue
            self._recon_running.set()
            try:
                self._check_floating_loss_stop()
                self._check_early_fill_timeout()
                # multi-master: {login: {position_id: pos}}
                master_positions = {}
                for snap in self._master_snapshots.values():
                    m_login = int(snap.get("login", 0) or 0)
                    master_positions[m_login] = {
                        int(p["ticket"]): p
                        for p in snap.get("positions", [])}
                # P2 race fix: pass snapshot freshness so the reconciler can
                # refuse to judge slave-missing from a stale snapshot.
                slave_rts = {tid: {"snapshot": rt.snapshot,
                                   "snapshot_ms": rt.snapshot_ms}
                             for tid, rt in self.runtimes.items()}
                # cross 模式: 主账号在 VPS, 本地无主账号快照, 禁止对账据
                # “快照缺失”误判主账号平仓而自动平掉跟单仓位。
                self.reconciler.cross_mode = bool(
                    getattr(self, "cross_mode", False))
                findings = self.reconciler.run(
                    0, master_positions, slave_rts)
                for f in findings:
                    self.store.add_activity(now_ms(), f, "warn")
            except Exception:
                log.exception("reconciliation cycle failed")
            finally:
                self._recon_running.clear()

    # ------------------------------------------------------------------
    # action sending
    # ------------------------------------------------------------------

    def _batch_locked(self, batch_id: str) -> bool:
        """批次是否已被 daemon 接管或终结——锁定的批次不再接受新 ticket 追加。

        只有 execution_owner 仍为 CLAIMED_BY_F3（尚未被 daemon CAS 到 SUBMITTING）
        时才允许合并新票；一旦进入 SUBMITTING/COMPLETED/UNKNOWN 就必须开新批次，
        避免迟到事件写进已被执行器快照冻结的批次。查询失败时保守返回 True（不开新
        批次反而不安全，这里返回 True 表示"锁定"，强制新批次）。
        """
        try:
            row = self.db.query_one(
                "SELECT execution_owner FROM batch_close_orders WHERE batch_id=?",
                (batch_id,))
        except Exception:
            return True
        if row is None:
            return True  # 批次不存在 -> 当作锁定，触发新批次
        return row["execution_owner"] != "CLAIMED_BY_F3"

    # ---- P1 · MASTER_FLAT 屏障处理 ----
    def on_master_flat_barrier(self, barrier: dict) -> None:
        """主账号受管仓位归零屏障到达：校验有效则提前放行批次，跳过静默窗口。

        安全原则：任何校验不通过都不放行，daemon 退回原 BATCH_SETTLE_MS 静默
        窗口执行（行为与未开屏障完全一致）。只写 DB 标记，不动 daemon 执行主干。
        barrier: {seq, expected_count, flat_epoch, source_id, master_login, detected_at_ms}
        """
        # 1. 开关默认关：不开屏障时完全按旧行为
        try:
            if self.repo.get_setting_int("master_flat_barrier_enabled", 0) != 1:
                log.debug("MASTER_FLAT 屏障收到但开关关闭，忽略(回退静默窗口) seq=%s",
                          barrier.get("seq"))
                return
        except Exception:
            log.debug("MASTER_FLAT 开关读取失败，保守忽略屏障")
            return

        expected = int(barrier.get("expected_count") or 0)
        flat_epoch = int(barrier.get("flat_epoch") or 0)
        seq = int(barrier.get("seq") or 0)
        b_login = int(barrier.get("master_login") or 0)

        # 2. 找匹配的活动聚合会话（按 master_login 匹配终端；单从账号场景取唯一会话）
        sess = None
        sess_tid = None
        for tid, s in self._fullclose_session.items():
            if b_login and int(s.get("master_login", 0)) and \
                    int(s.get("master_login", 0)) != b_login:
                continue
            sess, sess_tid = s, tid
            break
        if sess is None:
            log.warning("MASTER_FLAT 屏障无匹配会话，忽略(回退静默窗口) seq=%s", seq)
            return

        batch_id = sess["batch_id"]
        collected = int(sess.get("collected_count", 0))

        # 3. 有效性校验：批次未被接管 + 数量匹配 + 时序合理
        if self._batch_locked(batch_id):
            log.warning("MASTER_FLAT 屏障到达时批次已被接管，忽略 batch=%s", batch_id)
            return
        if expected <= 0 or collected <= 0 or expected != collected:
            log.warning("MASTER_FLAT 屏障数量不符(expected=%d collected=%d)，"
                        "不放行批次 batch=%s (回退静默窗口)", expected, collected, batch_id)
            self.store.add_activity(
                barrier.get("detected_at_ms", now_ms()),
                f"MASTER_FLAT 屏障数量不符 expected={expected} collected={collected}，"
                f"批次 {batch_id} 回退静默窗口", "warn")
            return

        # 4. 有效：写 DB 放行标记，仅放行仍为 CLAIMED_BY_F3 的批次
        try:
            with self.db.tx() as cur:
                cur.execute(
                    "UPDATE batch_close_orders SET barrier_ready=1, "
                    "barrier_at_ms=?, barrier_expected=? "
                    "WHERE batch_id=? AND execution_owner='CLAIMED_BY_F3'",
                    (barrier.get("detected_at_ms", now_ms()), expected, batch_id))
                changed = cur.rowcount
        except Exception as exc:
            log.error("MASTER_FLAT 放行标记写入失败(回退静默窗口) batch=%s: %s",
                      batch_id, exc)
            return
        if changed > 0:
            log.info("MASTER_FLAT 屏障有效：批次 %s 提前放行 "
                     "(expected=%d epoch=%d seq=%d)，跳过静默窗口",
                     batch_id, expected, flat_epoch, seq)
            self.store.add_activity(
                barrier.get("detected_at_ms", now_ms()),
                f"MASTER_FLAT 屏障放行批次 {batch_id}（{expected} 票到齐）", "info")
        else:
            log.warning("MASTER_FLAT 放行标记未更新(批次状态已变)，batch=%s", batch_id)

    def _send_action(self, terminal_id: str, action_id: str,
                     action_type: str, params: dict) -> bool:
        rt = self.runtimes.get(terminal_id)
        if rt is None or rt.conn is None:
            return False

        # ---- F3 全平统一仲裁入口（六条来源全部经此收敛）----
        # 默认关闭：逐笔跟单冻结基线原样。只有 F3 执行器就位且显式开启开关，
        # 才把 close_full 的平仓权 CLAIM 给 F3 并随 action 下发 batch_id。
        if action_type == "close_full" and \
                self.repo.get_setting_int("fullclose_arbiter_enabled", 0) == 1:
            try:
                # PR-1E【CLAIM 前健康门禁】：必须在 claim_for_f3 之前。
                # 执行器心跳过期/身份不符/不健康 → 拒绝 CLAIM, 事件留在待处理状态
                # （本方法 return False, 不建批、不送 worker, 绝不误转逐笔通道）。
                gate_on = self.f3_health_gate_enabled
                if gate_on is None:
                    gate_on = True  # arbiter 已开启即启用门禁（生产默认）
                if gate_on:
                    from app.f3_executor_daemon import executor_healthy, heartbeat_path_for
                    _db_path = os.path.join(self.data_dir, "data", "copier.db")
                    _hb_path = heartbeat_path_for(_db_path, terminal_id)
                    _ok, _reason = executor_healthy(
                        _hb_path, expected_terminal_id=terminal_id,
                        db_path=_db_path, strict=True)
                    if not _ok:
                        log.error("F3 claim BLOCKED: executor unhealthy terminal=%s reason=%s "
                                  "(action held, not sent to worker)", terminal_id, _reason)
                        return False
                import json as _json
                # GPT P1(六路径统一)：调用方传给 _send_action 的是二次构造的
                # 简化 params（来源标记被吞）。从 event_actions 反查 reserve 时
                # 写入的完整原始 params，来源标记才不会全落 MASTER_SIGNAL。
                origin = params
                act_row = self.repo.get_action(action_id)
                # sqlite3.Row 不支持 .get()：统一转 dict，否则仲裁 fail-closed
                if act_row is not None:
                    act_row = dict(act_row)
                event_type = ""
                if act_row:
                    if act_row.get("params"):
                        try:
                            origin = _json.loads(act_row["params"]) or params
                        except (ValueError, TypeError):
                            origin = params
                    # 精确来源：synthetic event 的 type（MANUAL_CLOSE_ALL /
                    # MANUAL_CLOSE_ACCOUNT / RECONCILE_CLOSE / EARLY_FILL_TIMEOUT）。
                    ev = self.db.query_one(
                        "SELECT type FROM events WHERE id=?", (act_row.get("event_id"),))
                    if ev:
                        event_type = ev["type"] or ""
                src = self._infer_close_source(origin, event_type=event_type)

                ticket = int(origin.get("slave_position_id") or params.get("slave_position_id", 0))
                # identifier 从 mapping 取（F0 六元绑定的身份锚点）
                mp = origin.get("mapping_id") or params.get("mapping_id")
                m = self.repo.get_mapping_by_id(int(mp)) if mp else None
                if m is not None:
                    m = dict(m)  # sqlite3.Row 不支持 .get()
                # F3 身份锚点必须来自从端真实 MT5 持仓，不能把 master_position_id
                # 错当成 slave POSITION_IDENTIFIER。CLOSE_FULL relay 不带 symbol/volume。
                snap = None
                rt_local = self.runtimes.get(terminal_id)
                if rt_local is None or not rt_local.snapshot or rt_local.snapshot_age_ms > 5000:
                    log.error("F3 claim refused: missing/stale slave snapshot terminal=%s age_ms=%s",
                              terminal_id, rt_local.snapshot_age_ms if rt_local else "missing")
                    return False
                for p in rt_local.snapshot.get("positions", []):
                    if int(p.get("ticket", 0) or 0) == ticket:
                        snap = p
                        break
                if snap is None:
                    log.error("F3 claim refused: slave ticket %s absent from live snapshot", ticket)
                    return False
                slave_magic = int(snap.get("magic", -1) or 0)
                if slave_magic != 47110000:
                    log.error("F3 claim refused: ticket=%s magic=%s expected=47110000",
                              ticket, slave_magic)
                    return False
                ident = int(snap.get("identifier") or snap.get("position_identifier") or 0)
                volume = float(snap.get("volume") or 0.0)
                step = 0.01
                spec = rt_local.specs_cache.get(str(snap.get("symbol") or ""), {})
                try:
                    step = float(spec.get("volume_step") or spec.get("volume_min") or 0.01)
                except (TypeError, ValueError):
                    step = 0.01
                if ticket <= 0 or ident <= 0 or volume <= 0 or step <= 0:
                    log.error("F3 claim refused: incomplete slave snapshot ticket=%s identifier=%s volume=%s step=%s",
                              ticket, ident, volume, step)
                    return False
                side = "SELL" if int(snap.get("type", 0)) == 1 else "BUY"
                symbol = str(snap.get("symbol") or "")
                units = max(1, int(round(volume / step)))
                target = {
                    "ticket": ticket, "identifier": ident,
                    "mapping_id": int(mp) if mp else 0,
                    "symbol": symbol, "side": side, "volume": volume,
                    "step": step, "units": units, "remaining_units": units,
                    "snapshot_version": int(rt_local.snapshot_ms or 1),
                }
                # 全平聚合：同一终端短窗口(FULLCLOSE_MERGE_MS)内到达的多个
                # CLOSE_FULL 复用同一个 batch_id -> DB 里一个批次含全部 ticket，
                # daemon 一次握手并发平。实测 VPS 全平 14 笔在 110ms 内到齐。
                # 窗口过期后开新批次，避免把后续独立单笔平仓并进来。
                now_ms_local = now_ms()
                master_login_val = int(m.get("master_login") if m else 0) or \
                    int(origin.get("master_login", 0))
                sess = self._fullclose_session.get(terminal_id)
                if sess and (now_ms_local - sess["last_ms"]) <= FULLCLOSE_MERGE_MS \
                        and not self._batch_locked(sess["batch_id"]):
                    batch_id = sess["batch_id"]
                    sess["last_ms"] = now_ms_local
                else:
                    batch_id = "fc-" + action_id[:16]
                    self._fullclose_session[terminal_id] = {
                        "batch_id": batch_id, "last_ms": now_ms_local,
                        "collected_count": 0, "seqs": [], "master_login": master_login_val,
                    }
                    sess = self._fullclose_session[terminal_id]
                claim = self.fullclose_submitter.claim_for_f3(
                    batch_id=batch_id, terminal_id=terminal_id,
                    master_login=master_login_val,
                    source_path=src, trigger_event_key=action_id, targets=[target])
                if claim.get("ok"):
                    # P1: 累计实际 CLAIM 成功的票数，供 MASTER_FLAT 屏障核对 expected_count。
                    sess["collected_count"] = int(sess.get("collected_count", 0)) + \
                        len(claim.get("claimed", []))
                    sess["master_login"] = master_login_val
                if not claim.get("ok"):
                    # 仲裁失败时绝不把同一 close action 送给 worker；避免 F3/worker
                    # 双执行者或在 F3 已部分接管时产生执行权分裂。
                    log.error("F3 claim failed; action NOT sent (fail-closed): %s",
                              claim.get("reason"))
                    return False
                params = dict(params)
                params["f3_batch_id"] = batch_id
            except Exception as exc:
                log.exception("F3 arbiter error in _send_action; action NOT sent (fail-closed): %s", exc)
                return False

        try:
            rt.conn.send(P.action(action_id, action_type, params))
            return True
        except (OSError, EOFError, ValueError):
            rt.conn = None
            return False

    @staticmethod
    def _infer_close_source(params: dict, event_type: str = "") -> str:
        """判断六条全平路径之一（供 FullCloseIntent 分类）。

        优先用 synthetic event.type（精确、不依赖 params 标记是否被二次构造吞掉），
        params 标记作为回退。
        """
        et = (event_type or "").upper()
        if et == "MANUAL_CLOSE_ALL":
            return "MANUAL_CLOSE_ALL"
        if et == "MANUAL_CLOSE_ACCOUNT":
            return "MANUAL_CLOSE_ONE"
        if et == "EARLY_FILL_TIMEOUT":
            return "EARLY_FILL_TIMEOUT"
        if et == "RECONCILE_CLOSE":
            return "RECONCILER_MASTER_GONE"
        if et == "EA_BATCH_PREPARE":
            return "EA_BATCH_PREPARE"
        # 回退：params 标记
        if params.get("_manual_close_all"):
            return "MANUAL_CLOSE_ALL"
        if params.get("_manual_close_one"):
            return "MANUAL_CLOSE_ONE"
        if params.get("_early_fill"):
            return "EARLY_FILL_TIMEOUT"
        if params.get("_reconciler") or params.get("_reconcile"):
            return "RECONCILER_MASTER_GONE"
        if params.get("_ea_batch"):
            return "EA_BATCH_PREPARE"
        return "MASTER_SIGNAL"

    # ------------------------------------------------------------------
    # public API (called from UI thread)
    # ------------------------------------------------------------------

    def add_terminal(self, name: str, path: str, login=None, server=None,
                     password: Optional[str] = None,
                     role: Optional[str] = None) -> str:
        """Add a terminal. `role` = 'master' or 'slave' from the add dialog.

        New accounts start SAFE: master = signal paused, slave = copy stopped.
        The user enables them explicitly from the per-row right-click menu.
        """
        tid = uuid.uuid4().hex
        if role == "master" or role == C.Role.MASTER.value:
            role = C.Role.MASTER.value
        elif role == "slave" or role == C.Role.SLAVE.value:
            role = C.Role.SLAVE.value
        else:
            role = C.Role.UNASSIGNED.value
        self.repo.add_terminal(tid, name, path, login, server, role)
        if role == C.Role.MASTER.value:
            # default: signal paused; enable from right-click menu
            self.repo.update_terminal(tid, signal_paused=1)
        elif role == C.Role.SLAVE.value:
            # default: not started; enable from right-click menu
            self.repo.update_slave_settings(tid, copy_enabled=0)
        rt = TerminalRuntime(self.repo.get_terminal(tid))
        rt.row["settings"] = self.repo.get_slave_settings(tid)
        if password:
            try:
                from app.security.dpapi import protect_to_str
                self.repo.db.execute(
                    "UPDATE terminals SET enc_password=? WHERE id=?",
                    (protect_to_str(password.encode("utf-8")), tid))
            except Exception as exc:
                log.warning("DPAPI unavailable; password not stored: %s", exc)
        self.runtimes[tid] = rt
        self._start_worker(rt)
        self._publish_state()
        return tid

    def delete_terminal(self, tid: str) -> None:
        rt = self.runtimes.pop(tid, None)
        if rt:
            try:
                if rt.conn:
                    rt.conn.send(P.shutdown())
            except Exception:
                pass
            try:
                if rt.proc and rt.proc.is_alive():
                    rt.proc.terminate()
            except Exception:
                pass
            try:
                if rt.listener:
                    rt.listener.close()
            except Exception:
                pass
        self.repo.delete_terminal(tid)
        self._analyzers.pop(tid, None)
        self._master_snapshots.pop(tid, None)
        if self._analyzer is not None:
            self._analyzer = None
        self._publish_state()

    def set_master(self, tid: str) -> None:
        """Mark a terminal as a MASTER. Multi-master: other masters are kept.
        Copying is stopped so the new master's snapshot gets a clean baseline."""
        self.stop_copying()
        self.repo.update_terminal(tid, role=C.Role.MASTER.value,
                                  signal_paused=0)
        if tid in self.runtimes:
            self.runtimes[tid].row["role"] = C.Role.MASTER.value
            self.runtimes[tid].row["blocked"] = 0
            self.runtimes[tid].row["signal_paused"] = 0
        # drop this master's analyzer so it re-baselines on next snapshot
        self._analyzers.pop(tid, None)
        self._master_snapshots.pop(tid, None)
        # reconfigure workers (master poll rate)
        for rt in self.runtimes.values():
            try:
                if rt.conn:
                    rt.conn.send(P.configure(
                        self.repo.get_setting_int("poll_ms_master", 50),
                        self.repo.get_setting_int("poll_ms_slave", 250),
                        self.repo.get_setting_int("deal_window_sec", 600)))
            except Exception:
                pass
        n = len(self.repo.get_masters())
        self.store.add_activity(now_ms(),
                                f"MASTER added ({n} total); copying stopped "
                                "(press START to begin)", "warn")
        self._publish_state()

    def set_slave(self, tid: str) -> None:
        if self.repo.get_terminal(tid) and \
                self.repo.get_terminal(tid)["role"] == C.Role.MASTER.value:
            # Demote from master: allow it, but drop its analyzer/snapshot.
            self._analyzers.pop(tid, None)
            self._master_snapshots.pop(tid, None)
        self.repo.update_terminal(tid, role=C.Role.SLAVE.value)
        if tid in self.runtimes:
            self.runtimes[tid].row["role"] = C.Role.SLAVE.value
        self._publish_state()

    def unassign(self, tid: str) -> None:
        self._analyzers.pop(tid, None)
        self._master_snapshots.pop(tid, None)
        self.repo.update_terminal(tid, role=C.Role.UNASSIGNED.value)
        if tid in self.runtimes:
            self.runtimes[tid].row["role"] = C.Role.UNASSIGNED.value
        self._publish_state()

    def update_slave_settings(self, tid: str, **fields) -> None:
        self.repo.update_slave_settings(tid, **fields)
        if tid in self.runtimes:
            self.runtimes[tid].row["settings"] = self.repo.get_slave_settings(tid)
        # publish immediately so UI toggles (e.g. the start switch) repaint
        # without waiting for the next periodic snapshot.
        self._publish_state()

    def set_master_signal_paused(self, tid: str, paused: bool) -> None:
        """Pause/resume signal generation for ONE master account only.
        Other masters keep working. Resuming re-baselines the analyzer so
        trades that happened while paused are never back-filled."""
        rt = self.runtimes.get(tid)
        row = self.repo.get_terminal(tid)
        # sqlite3.Row has no .get(); use [] or this silently raised
        # AttributeError and the pause button appeared to do nothing.
        if rt is None or row is None or \
                row["role"] != C.Role.MASTER.value:
            return
        flag = 1 if paused else 0
        self.repo.update_terminal(tid, signal_paused=flag)
        rt.row["signal_paused"] = flag
        # drop analyzer so the next snapshot establishes a fresh baseline
        self._analyzers.pop(tid, None)
        self.store.add_activity(
            now_ms(),
            f"MASTER [{row['name']}] SIGNAL {'PAUSED' if paused else 'RESUMED'}",
            "warn" if paused else "info")
        self._publish_state()

    def set_signal_sources(self, slave_tid: str, master_tids: list[str]) -> None:
        """Set which master account(s) a slave follows. Empty list = legacy
        fallback (follow the single/canonical master)."""
        self.repo.set_signal_sources(slave_tid, master_tids)
        self.store.add_activity(
            now_ms(),
            f"SIGNAL SOURCES [{self.repo.get_terminal(slave_tid)['name'] if self.repo.get_terminal(slave_tid) else slave_tid}]: "
            f"{len(master_tids)} master(s) bound" if master_tids
            else "SIGNAL SOURCES cleared (follow canonical master)",
            "info")
        self._publish_state()

    def set_global_setting(self, key: str, value: str) -> None:
        self.repo.set_setting(key, value)

    # ----- engine controls -----

    def start_copying(self, sync_existing: bool = False) -> None:
        masters = self.repo.get_masters()
        if not masters:
            raise ValueError("no MASTER selected")
        self.sync_existing_on_start = sync_existing
        self.engine_state = C.EngineState.RUNNING.value
        self.repo.set_setting("engine_state", self.engine_state)
        if sync_existing:
            self._sync_existing_master_positions()
        self.store.add_activity(now_ms(), "COPYING STARTED", "info")
        self._publish_state()

    def _sync_existing_master_positions(self) -> None:
        """Copy already-open positions of every master (explicit opt-in)."""
        for master_tid, snap in list(self._master_snapshots.items()):
            m_login = int(snap.get("login", 0) or 0)
            slave_rts = self._active_slave_runtimes(master_tid)
            if not slave_rts:
                continue
            for p in snap.get("positions", []):
                pid = int(p["ticket"])
                already = any(
                    self.repo.get_mapping(pid, rt["terminal_id"],
                                          master_login=m_login)
                    for rt in slave_rts)
                if already:
                    continue
                ev = {
                    "type": C.EventType.POSITION_OPEN.value,
                    "event_key": f"OPEN:{pid}:sync:{self._startup_ms}",
                    "master_login": m_login,
                    "symbol": p.get("symbol"),
                    "position_id": pid,
                    "side": "BUY" if int(p.get("type", 0)) == 0 else "SELL",
                    "volume": float(p.get("volume", 0.0)),
                    "price": float(p.get("price_open", 0.0)),
                    "sl": float(p.get("sl", 0.0) or 0.0),
                    "tp": float(p.get("tp", 0.0) or 0.0),
                    "detected_at_ms": now_ms(),
                    "payload": {"sync_existing": True},
                }
                self._dispatch_event(ev, m_login, slave_rts, snap,
                                     master_tid=master_tid)

    def pause_copying(self) -> None:
        self.engine_state = C.EngineState.PAUSED.value
        self.repo.set_setting("engine_state", self.engine_state)
        self.store.add_activity(now_ms(), "COPYING PAUSED "
                                           "(new trades blocked, management continues)",
                                "warn")
        self._publish_state()

    def resume_copying(self) -> None:
        if self.engine_state != C.EngineState.PAUSED.value:
            return
        self.engine_state = C.EngineState.RUNNING.value
        self.repo.set_setting("engine_state", self.engine_state)
        self.store.add_activity(now_ms(), "COPYING RESUMED", "info")
        self._publish_state()

    def stop_copying(self) -> None:
        self.engine_state = C.EngineState.STOPPED.value
        self.repo.set_setting("engine_state", self.engine_state)
        self.store.add_activity(now_ms(), "COPYING STOPPED", "warn")
        self._publish_state()

    def emergency_stop(self) -> None:
        self.engine_state = C.EngineState.EMERGENCY.value
        self.repo.set_setting("engine_state", self.engine_state)
        self.store.add_activity(now_ms(), "EMERGENCY STOP ENGAGED", "error")
        self._publish_state()

    def clear_emergency(self) -> None:
        """Release EMERGENCY latch. Returns to STOPPED so the user must
        explicitly press START again before any new copying resumes."""
        if self.engine_state != C.EngineState.EMERGENCY.value:
            return
        self.engine_state = C.EngineState.STOPPED.value
        self.repo.set_setting("engine_state", self.engine_state)
        self.store.add_activity(now_ms(), "EMERGENCY CLEARED -> STOPPED", "warn")
        self._publish_state()

    def close_all_copied_positions(self) -> int:
        """Close ONLY positions owned by the copy engine (mapped ones).
        Manual master/slave trades are never touched. Returns count sent."""
        sent = 0
        for m in self.repo.list_open_mappings():
            if not m["slave_position_id"]:
                continue
            tid = m["slave_terminal_id"]
            action_id = uuid.uuid4().hex
            ev_id = self.repo.insert_synthetic_event(
                "MANUAL_CLOSE_ALL", f"mapping {m['id']}")
            params = {"slave_position_id": m["slave_position_id"],
                      "_manual_close_all": True,
                      "mapping_id": m["id"], "_type": "close_full"}
            # Kimi round 3: atomic reserve prevents duplicate close from
            # repeated clicks / concurrent reconciler passes.
            if not self.repo.reserve_close_action_if_absent(
                    action_id, ev_id, tid, params):
                continue
            if self._send_action(tid, action_id, "close_full",
                                 {"slave_position_id": m["slave_position_id"]}):
                self.repo.update_action(action_id, state=C.ActionState.SENT.value,
                                        sent_at_ms=now_ms())
                # A3: sending is NOT closing — verified result writes CLOSED.
                sent += 1
            else:
                self.repo.update_action(
                    action_id, state=C.ActionState.RECONCILIATION_REQUIRED.value,
                    completed_at_ms=now_ms(),
                    error_message="manual close all: worker unavailable")
        self.store.add_activity(now_ms(),
                                f"CLOSE COPIED POSITIONS: {sent} close orders sent",
                                "warn")
        return sent

    def close_slave_positions(self, tid: str) -> int:
        """Close ONLY copy-engine positions on one specific slave terminal.
        Manual trades are never touched. Returns count sent."""
        sent = 0
        for m in self.repo.list_open_mappings():
            if m["slave_terminal_id"] != tid or not m["slave_position_id"]:
                continue
            action_id = uuid.uuid4().hex
            ev_id = self.repo.insert_synthetic_event(
                "MANUAL_CLOSE_ACCOUNT", f"mapping {m['id']}")
            params = {"slave_position_id": m["slave_position_id"],
                      "_manual_close_all": True,
                      "mapping_id": m["id"], "_type": "close_full"}
            # Kimi round 3: atomic reserve against duplicate close.
            if not self.repo.reserve_close_action_if_absent(
                    action_id, ev_id, tid, params):
                continue
            if self._send_action(tid, action_id, "close_full",
                                 {"slave_position_id": m["slave_position_id"]}):
                self.repo.update_action(action_id, state=C.ActionState.SENT.value,
                                        sent_at_ms=now_ms())
                # A3: sending is NOT closing — verified result writes CLOSED.
                sent += 1
            else:
                self.repo.update_action(
                    action_id, state=C.ActionState.RECONCILIATION_REQUIRED.value,
                    completed_at_ms=now_ms(),
                    error_message="manual close account: worker unavailable")
        self.store.add_activity(now_ms(),
                                f"CLOSE ACCOUNT POSITIONS [{tid}]: "
                                f"{sent} close orders sent", "warn")
        self._publish_state()
        return sent

    # ------------------------------------------------------------------
    # state publishing
    # ------------------------------------------------------------------

    def _publish_state(self) -> None:
        master_rt = None
        masters = []
        slaves = []
        connected = 0
        slaves_active = 0
        for rt in self.runtimes.values():
            entry = {
                "terminal_id": rt.terminal_id,
                "name": rt.row.get("name"),
                "login": rt.row.get("login"),
                "server": rt.row.get("server"),
                "role": rt.row.get("role"),
                "blocked": rt.blocked,
                "signal_paused": bool(rt.row.get("signal_paused")),
                "connected": rt.is_connected(),
                "status": rt.last_status,
                "last_error": rt.row.get("last_error"),
                "currency": rt.row.get("account_currency"),
                "snapshot": rt.snapshot,
                "snapshot_age_ms": rt.snapshot_age_ms if rt.snapshot else None,
                "worker_latency_ms": rt.latency_ms,
                "settings": rt.row.get("settings") or {},
                "mt5_version": rt.row.get("mt5_version"),
                "trade_allowed": rt.row.get("trade_allowed"),
                "algo_allowed": rt.row.get("algo_allowed"),
            }
            if rt.row.get("role") == C.Role.MASTER.value:
                # cross 模式: 主账号在 VPS, 本地没有 MT5 worker 快照,
                # is_connected() 恒为 False。改为反映 relay 链路真实状态,
                # 避免 UI 恒显“主账户断开”误导。仅影响显示, 不参与交易逻辑。
                if getattr(self, "cross_mode", False):
                    relay_up = bool(getattr(self, "cross_link_up", False))
                    entry["connected"] = relay_up
                    entry["status"] = ("relay ok" if relay_up
                                       else "relay down")
                    # 远程主账号资金快照: VPS EA 低频上报, 只用于显示.
                    remote = getattr(self, "_remote_master_snapshots", {})
                    master_login = rt.row.get("login")
                    if master_login in remote:
                        entry["snapshot"] = dict(remote[master_login])
                if master_rt is None:
                    master_rt = entry  # legacy: first master
                masters.append(entry)
            else:
                settings = rt.row.get("settings") or {}
                entry["copy_enabled"] = bool(settings.get("copy_enabled"))
                entry["signal_sources"] = self.repo.get_signal_sources(
                    rt.terminal_id)
                slaves.append(entry)
            if rt.is_connected():
                connected += 1
            if rt.row.get("role") == C.Role.SLAVE.value and \
                    (rt.row.get("settings") or {}).get("copy_enabled") and \
                    not rt.blocked:
                slaves_active += 1
        master_open = sum(len(s.get("positions", []))
                          for s in self._master_snapshots.values())
        stats = {
            "accounts_total": len(self.runtimes),
            "accounts_connected": connected,
            "slaves_active": slaves_active,
            "master_open_positions": master_open,
            "master_count": len(masters),
            "copied_total": self._count_copied(),
            "failed_total": self._count_failed(),
            "avg_copy_ms": (round(sum(self._latencies_ms) / len(self._latencies_ms), 1)
                            if self._latencies_ms else None),
            "p95_copy_ms": self._p95(),
            "last_update_ms": now_ms(),
        }
        self.store.update(engine_state=self.engine_state, master=master_rt,
                          masters=masters, slaves=slaves, stats=stats)

    def _count_copied(self) -> int:
        row = self.repo.db.query_one(
            "SELECT COUNT(*) AS c FROM copy_mappings WHERE "
            "status IN ('OPEN','PARTIAL','CLOSED')")
        return row["c"] if row else 0

    def _count_failed(self) -> int:
        # 只统计本次运行期间的失败(重启清零), 不读数据库历史累计.
        return self._failed_runtime

    def _p95(self) -> Optional[float]:
        if len(self._latencies_ms) < 10:
            return None
        data = sorted(self._latencies_ms)
        idx = int(len(data) * 0.95) - 1
        return round(data[max(0, idx)], 1)

    def note_copy_latency(self, ms: float) -> None:
        self._latencies_ms.append(ms)
        if len(self._latencies_ms) > 200:
            self._latencies_ms.pop(0)

    # ------------------------------------------------------------------
    # helpers for UI
    # ------------------------------------------------------------------

    def list_symbol_maps(self, tid: str):
        return self.repo.list_symbol_maps(tid)

    def set_symbol_map(self, tid: str, master_symbol: str,
                       slave_symbol, verified: bool = True) -> None:
        self.mapper.set_manual(tid, master_symbol, slave_symbol, verified)
        rt = self.runtimes.get(tid)
        if rt is not None and slave_symbol:
            self._send_action(tid, uuid.uuid4().hex, P.ACT_GET_SYMBOL_SPECS,
                              {"symbols": [slave_symbol]})

    def get_positions_view(self) -> list[dict]:
        """Live positions across all accounts for the UI table."""
        out = []
        mappings_by_slave: dict[tuple, dict] = {}
        for m in self.repo.list_open_mappings():
            mappings_by_slave[(m["slave_terminal_id"], m["slave_position_id"])] = dict(m)
        for rt in self.runtimes.values():
            snap = rt.snapshot
            if not snap:
                continue
            role = rt.row.get("role")
            for p in snap.get("positions", []):
                mapping = mappings_by_slave.get((rt.terminal_id,
                                                 int(p.get("ticket", 0))))
                out.append({
                    "terminal_id": rt.terminal_id,
                    "account": rt.row.get("name"),
                    "role": role,
                    "symbol": p.get("symbol"),
                    "ticket": p.get("ticket"),
                    "type": "BUY" if int(p.get("type", 0)) == 0 else "SELL",
                    "volume": p.get("volume"),
                    "price_open": p.get("price_open"),
                    "price_current": p.get("price_current"),
                    "sl": p.get("sl"),
                    "tp": p.get("tp"),
                    "profit": p.get("profit"),
                    "swap": p.get("swap"),
                    "is_copied": mapping is not None,
                    "master_position_ref":
                        mapping["master_position_id"] if mapping else None,
                })
        return out
