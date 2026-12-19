"""Dedicated MT5 worker per terminal.

Design rules enforced here:
- One MetaTrader5 Python connection per process (API limitation) -> one
  process per terminal gives fully independent sessions.
- All mt5.* calls serialized by a lock; action execution never blocks the
  controller and never blocks other workers.
- Fast polling for master (positions + incremental history deals with
  overlapping window), moderate polling for slaves (UI data).
- Order execution: symbol validation, filling-mode detection, margin
  pre-check (order_check), sane-stop validation, INVALID_STOPS single
  retry (only when allow_stops_adjust), post-fill verification.
"""
from __future__ import annotations

import logging
import os
import threading
import time
from dataclasses import dataclass
from typing import Optional

from app.core import constants as C
from app.core.utils import now_ms
from app.ipc import protocol as P
from app.ipc.transport import MessageConnection, connect_client

log = logging.getLogger("worker.mt5")

# values mirrored from MetaTrader5 docs (kept here to avoid importing the
# native module at import time on non-Windows dev machines)
TRADE_ACTION_DEAL = 1
TRADE_ACTION_PENDING = 5
TRADE_ACTION_SLTP = 6
TRADE_ACTION_MODIFY = 7
TRADE_ACTION_REMOVE = 8

ORDER_FILLING_FOK = 0
ORDER_FILLING_IOC = 1
ORDER_FILLING_RETURN = 2

SYMBOL_FILLING_FOK = 1
SYMBOL_FILLING_IOC = 2

TRADE_RETCODE_DONE = 10009
TRADE_RETCODE_DONE_PARTIAL = 10010
TRADE_RETCODE_PLACED = 10008
TRADE_RETCODE_NO_MONEY = 10019
TRADE_RETCODE_INVALID_STOPS = 10016
TRADE_RETCODE_MARKET_CLOSED = 10018
TRADE_RETCODE_TRADE_DISABLED = 10017

SLTP_SANITY_RATIO = 0.5  # reject stops more than 50% away from price


@dataclass
class WorkerConfig:
    terminal_id: str
    terminal_path: str
    login: Optional[int] = None
    password: Optional[str] = None
    server: Optional[str] = None
    is_master: bool = False
    poll_ms_master: int = 50
    poll_ms_slave: int = 250
    deal_window_sec: int = 600
    slippage_points: int = 50
    precheck_margin: bool = True
    # ---- Stage A performance switches (rollback: set any to 0) ----
    # single_exec_queue: use one FIFO executor thread instead of one thread
    #   per action (A4). 0 = legacy thread-per-action.
    # lazy_deal_history: skip/reduce the 30h history_deals_get on slaves (A5).
    # cache_symbol_specs: cache static symbol specs (A6).
    single_exec_queue: bool = True
    lazy_deal_history: bool = True
    cache_symbol_specs: bool = True
    # stage A7: emit per-phase monotonic timings in action_result latencies.
    detailed_timing: bool = True
    # P2 fast fill confirm: after order_send returns DONE with a valid order
    # ticket, trust it as the position id (hedging accounts: order == position
    # ticket) and skip the extra positions_get verify roundtrip. 0 = legacy
    # verify (rollback switch).
    fast_fill_confirm: bool = False
    # F3 全平单写入者：copier.db 路径，用于 close_full 前查执行权。
    # 空字符串 = 禁用仲裁（回退旧行为，便于逐笔跟单冻结基线回滚）。
    fullclose_db_path: str = ""
    # PR-1A：EA NDJSON 成交证据路径（主归因）。空字符串 = 按 terminal_path 推导
    # <terminal_path>/MQL5/Files/xcat_f3_deal_evidence.ndjson（每个终端独立，不共用）。
    f3_evidence_path: str = ""

    @staticmethod
    def from_dict(d: dict) -> "WorkerConfig":
        return WorkerConfig(
            terminal_id=d["terminal_id"],
            terminal_path=d["terminal_path"],
            login=d.get("login"),
            password=d.get("password"),
            server=d.get("server"),
            is_master=bool(d.get("is_master", False)),
            poll_ms_master=int(d.get("poll_ms_master", 50)),
            poll_ms_slave=int(d.get("poll_ms_slave", 250)),
            deal_window_sec=int(d.get("deal_window_sec", 600)),
            slippage_points=int(d.get("slippage_points", 50)),
            precheck_margin=bool(d.get("precheck_margin", True)),
            single_exec_queue=bool(int(d.get("single_exec_queue", 1))),
            lazy_deal_history=bool(int(d.get("lazy_deal_history", 1))),
            cache_symbol_specs=bool(int(d.get("cache_symbol_specs", 1))),
            detailed_timing=bool(int(d.get("detailed_timing", 1))),
            fast_fill_confirm=bool(int(d.get("fast_fill_confirm", 0))),
            fullclose_db_path=str(d.get("fullclose_db_path", "") or ""),
            f3_evidence_path=str(d.get("f3_evidence_path", "") or ""),
        )


def _nt_to_dict(nt) -> dict:
    """Convert a MetaTrader5 namedtuple to a plain dict (safe getattr)."""
    if nt is None:
        return {}
    try:
        return nt._asdict()
    except AttributeError:
        return dict(nt)


class Mt5Worker:
    def __init__(self, cfg: WorkerConfig, pipe_address: str):
        self.cfg = cfg
        self.address = pipe_address
        self.conn: Optional[MessageConnection] = None
        self.mt5 = None  # native module, imported lazily on Windows
        self.mt5_lock = threading.RLock()
        self.stop_event = threading.Event()
        self.connected_terminal = False
        self.poll_rate = cfg.poll_ms_master if cfg.is_master else cfg.poll_ms_slave
        self.deal_window_sec = cfg.deal_window_sec
        self.slippage_points = cfg.slippage_points
        self.precheck_margin = cfg.precheck_margin
        self.fast_fill_confirm = cfg.fast_fill_confirm
        self._reader_thread: Optional[threading.Thread] = None
        self._idle_cycles = 0
        # account identity guard: if configured login is set, the terminal
        # MUST stay logged into that account or all trading is refused.
        self.account_drifted = False
        self._init_error_detail: Optional[str] = None
        self._drift_notified = False

        # ---- F3 全平单写入者：只读执行权查询（不写库、不抢锁）----
        self._close_right_reader = None
        if cfg.fullclose_db_path:
            try:
                from app.fullclose_arbiter import CloseRightReader
                self._close_right_reader = CloseRightReader(cfg.fullclose_db_path)
            except Exception as _arb_exc:
                log.warning("fullclose arbiter init failed (fallback legacy): %s", _arb_exc)

        # ---- Stage A4: single FIFO executor ----
        # Legacy path (single_exec_queue=0) spawns one thread per action.
        # New path: reader only enqueues; ONE fixed thread consumes in order.
        import queue as _queue
        self._action_queue: "_queue.Queue[dict]" = _queue.Queue()
        self._exec_thread: Optional[threading.Thread] = None
        # A5: signal to the poll loop that trading work is pending so it can
        # yield the mt5 lock sooner. Incremented on enqueue, cleared by exec.
        self._pending_actions = 0
        self._pending_lock = threading.Lock()
        # A6: cache of static symbol specs; invalidated on reconnect / errors.
        self._symbol_spec_cache: dict = {}
        # A7: per-thread per-phase timings (thread-local so the legacy
        # thread-per-action rollback path is also race-free).
        import threading as _th
        self._phase_local = _th.local()
        # A5: slave deal-history throttle counter (query 1 in N cycles).
        self._deal_poll_counter = 0
        self.slave_deal_stride = 8  # ~2s at 250ms; well inside early-fill grace

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------

    def run(self) -> None:
        self.conn = connect_client(self.address)
        try:
            import MetaTrader5 as mt5  # official MetaTrader5 package (Windows)
            self.mt5 = mt5
        except Exception as exc:
            self.conn.send(P.hello(self.cfg.terminal_id, ok=False,
                                   error=f"MetaTrader5 module unavailable: {exc}"))
            return

        if not self._initialize_terminal():
            self.conn.send(P.hello(self.cfg.terminal_id, ok=False,
                                   error=self._last_error()))
            # keep trying to initialize in background loop
            self._reconnect_loop(initial_failed=True)
            return

        self._send_hello()
        self._reader_thread = threading.Thread(
            target=self._reader_loop, name="worker-reader", daemon=True)
        self._reader_thread.start()

        # ---- PR-1/1.1: F3 执行器内嵌到 worker（不再依赖独立 daemon 常驻）----
        # 从账号 + 配了 fullclose_db_path 才启动；MT5 查询复用 worker 连接 + 锁。
        self.f3_service = None
        if (not self.cfg.is_master) and self.cfg.fullclose_db_path:
            try:
                from app.f3_executor_daemon import F3ExecutorService, Mt5ReconcileContext
                # PR-1A：NDJSON 证据路径，优先显式配置，否则按终端目录推导（终端隔离）。
                ev_path = self.cfg.f3_evidence_path or os.path.join(
                    self.cfg.terminal_path or "", "MQL5", "Files",
                    "xcat_f3_deal_evidence.ndjson")
                # PR-1D：offset 持久化到 fullclose_db 同目录, 按 evidence 文件名隔离, 重启严格续传。
                ev_offsets_path = ""
                if self.cfg.fullclose_db_path:
                    db_dir = os.path.dirname(self.cfg.fullclose_db_path)
                    safe_name = "".join(c if (c.isalnum() or c in "-_") else "_"
                                        for c in os.path.basename(ev_path))
                    ev_offsets_path = os.path.join(db_dir, f"xc_f3_offsets_{safe_name}.json")
                # PR-1E：真实 terminal_id 显式注入 ctx 与 service —— 心跳门禁身份绑定源头。
                real_tid = str(self.cfg.terminal_id or "")
                mt5_ctx = Mt5ReconcileContext(self.mt5, self.mt5_lock,
                                              evidence_path=ev_path,
                                              evidence_offsets_path=ev_offsets_path,
                                              terminal_id=real_tid)
                # PR-1E：心跳路径用统一规则推导（与 controller CLAIM 前门禁同源）。
                from app.f3_executor_daemon import heartbeat_path_for
                hb_path = heartbeat_path_for(self.cfg.fullclose_db_path, real_tid)
                self.f3_service = F3ExecutorService(
                    db_path=self.cfg.fullclose_db_path,
                    stop_event=self.stop_event,
                    mt5_ctx=mt5_ctx,
                    heartbeat_path=hb_path,
                    terminal_id=real_tid)
                self.f3_service.start()
                log.info("F3 executor service embedded in worker (db=%s)",
                         self.cfg.fullclose_db_path)
            except Exception as _f3_exc:
                # 内嵌失败不阻断正常跟单；记录明确错误供健康门禁/告警读取
                log.exception("F3 executor service embed failed: %s", _f3_exc)

        if self.cfg.single_exec_queue:
            self._exec_thread = threading.Thread(
                target=self._exec_loop, name="worker-exec", daemon=True)
            self._exec_thread.start()
        try:
            self._poll_loop()
        finally:
            self.stop_event.set()
            with self.mt5_lock:
                try:
                    self.mt5.shutdown()
                except Exception:
                    pass

    def _build_init_kwargs(self) -> dict:
        """Build initialize() args.

        MQL5 initialize() REQUIRES login+password+server together to switch
        accounts. Passing login alone is rejected with (-2, "Invalid params"),
        which caused endless reconnect retries. So:
          - all three filled -> pass all three (explicit account login)
          - otherwise       -> attach to the terminal's CURRENT logged-in
                              session (path only); account_info() verification
                              below still checks the account when login is set.
        """
        kwargs = {"path": self.cfg.terminal_path}
        if self.cfg.login and self.cfg.password and self.cfg.server:
            kwargs.update(login=int(self.cfg.login),
                          password=self.cfg.password,
                          server=self.cfg.server)
        return kwargs

    def _initialize_terminal(self) -> bool:
        """Attach to the terminal, then verify the logged-in account.

        Verification only happens when a login was explicitly configured:
        after initialize() the actual account_info().login must equal it.
        A mismatch refuses the connection so we never copy the wrong account.
        """
        mt5 = self.mt5
        self._init_error_detail = None
        with self.mt5_lock:
            ok = mt5.initialize(**self._build_init_kwargs())
            if not ok:
                return False
            acc = mt5.account_info()
            if acc is None:
                self.connected_terminal = False
                self._init_error_detail = (
                    "终端未登录任何账号（请先手动登录 MT5）")
                return False
            actual_login = int(getattr(acc, "login", 0) or 0)
            if self.cfg.login and actual_login and \
                    actual_login != int(self.cfg.login):
                # Wrong account logged in -> refuse, never copy from it.
                self.connected_terminal = False
                self._init_error_detail = (
                    f"账号不符：配置 {self.cfg.login}，终端当前 {actual_login}；"
                    f"请在 MT5 切换至配置账号后重试")
                try:
                    mt5.shutdown()
                except Exception:
                    pass
                return False
            self.connected_terminal = True
            self.account_drifted = False
            self._drift_notified = False
            return True

    def _last_error(self) -> str:
        if self._init_error_detail:
            return self._init_error_detail
        try:
            return str(self.mt5.last_error())
        except Exception:
            return "unknown mt5 error"

    def _send_hello(self) -> None:
        mt5 = self.mt5
        with self.mt5_lock:
            acc = mt5.account_info()
            term = mt5.terminal_info()
            version = ".".join(str(v) for v in mt5.version())
            symbols = []
            if acc is not None:
                try:
                    all_symbols = mt5.symbols_get()
                    symbols = [s.name for s in (all_symbols or [])]
                except Exception:
                    symbols = []
            account = _nt_to_dict(acc)
            if term is not None:
                td = _nt_to_dict(term)
                account["terminal_trade_allowed"] = bool(td.get("trade_allowed", False))
                account["terminal_connected"] = bool(td.get("connected", False))
                account["data_path"] = td.get("data_path", "")
        self.conn.send(P.hello(
            self.cfg.terminal_id, ok=account.get("login") is not None
            and account.get("login", 0) != 0,
            account=account, symbols=symbols[:20000], mt5_version=version))

    def shutdown(self) -> None:
        self.stop_event.set()

    # ------------------------------------------------------------------
    # reader thread: controller -> worker actions
    # ------------------------------------------------------------------

    def _reader_loop(self) -> None:
        while not self.stop_event.is_set():
            msg = self.conn.recv(timeout=0.25)
            if msg is None:
                continue
            mtype = msg.get("type")
            if mtype == P.MSG_SHUTDOWN:
                self.stop_event.set()
                return
            if mtype == P.MSG_CONFIGURE:
                self.poll_rate = (msg.get("poll_ms_master") if self.cfg.is_master
                                  else msg.get("poll_ms_slave")) or self.poll_rate
                self.deal_window_sec = msg.get("deal_window_sec", self.deal_window_sec)
                continue
            if mtype == P.MSG_RECHECK_ACCOUNT:
                if self.cfg.single_exec_queue:
                    # Kimi round 3: keep the reader free of MT5 calls. Route
                    # account recheck through the single executor as well so a
                    # restore message cannot block incoming actions.
                    with self._pending_lock:
                        self._pending_actions += 1
                    self._action_queue.put({"type": "__recheck__"})
                else:
                    with self.mt5_lock:
                        self._recheck_account()
                continue
            if mtype == P.MSG_ACTION:
                if self.cfg.single_exec_queue:
                    # A4: FIFO enqueue only — no MT5 call on the reader thread,
                    # no thread explosion under a 30-order close burst.
                    with self._pending_lock:
                        self._pending_actions += 1
                    self._action_queue.put(msg)
                else:
                    # Legacy rollback path: one thread per action.
                    threading.Thread(target=self._execute_action, args=(msg,),
                                     daemon=True).start()

    def _exec_loop(self) -> None:
        """A4: the only thread allowed to execute trading actions.

        Keeps a single FIFO order (never reorders close ahead of an earlier
        open for the same terminal), so martingale step ordering is intact.
        Poll loop still uses the same mt5_lock; it just yields when actions
        are pending (see _poll_loop)."""
        while not self.stop_event.is_set():
            try:
                msg = self._action_queue.get(timeout=0.25)
            except __import__("queue").Empty:
                continue
            try:
                if msg.get("type") == "__recheck__":
                    with self.mt5_lock:
                        self._recheck_account()
                else:
                    self._execute_action(msg)
            finally:
                with self._pending_lock:
                    self._pending_actions = max(0, self._pending_actions - 1)
                self._action_queue.task_done()

    # ------------------------------------------------------------------
    # polling loop
    # ------------------------------------------------------------------

    def _poll_loop(self) -> None:
        mt5 = self.mt5
        while not self.stop_event.is_set():
            cycle_start = time.perf_counter()
            # A4: if trading actions are queued, yield the snapshot poll so the
            # executor can grab mt5_lock first. Prevents UI polling from
            # competing with a close burst. Master is never throttled (it is
            # the signal source).
            if (not self.cfg.is_master and self.cfg.single_exec_queue and
                    self._pending_actions > 0):
                time.sleep(0.005)
                continue
            try:
                with self.mt5_lock:
                    acc = mt5.account_info()
                    if acc is None:
                        self._handle_connection_lost()
                        continue
                    self._check_account_drift(acc)
                    positions = mt5.positions_get() or []
                    orders = mt5.orders_get() or []
                    deals = []
                    window_from = 0
                    # history_deals_get() expects BROKER-server local time.
                    # Using UTC makes the window land hours away from the
                    # real deals on most brokers (GMT+2/+3 etc), which is
                    # why no deal events were ever produced and partial
                    # closes vanished. Query a +/-15h window - wide enough
                    # for any real timezone offset - then keep only the
                    # most recent deals; MasterAnalyzer dedups by ticket.
                    # Slaves also need deals: to detect a copied pending
                    # order filling before the master (early-fill claim).
                    import datetime as _dt
                    to_time = time.time()
                    # A5: master always queries every cycle (signal source).
                    # Slave: skip most cycles — early-fill detection tolerates
                    # ~2s; reuse the last known deals on skipped cycles.
                    do_query = True
                    if not self.cfg.is_master and self.cfg.lazy_deal_history:
                        self._deal_poll_counter += 1
                        do_query = (self._deal_poll_counter % self.slave_deal_stride == 0)
                    if do_query:
                        d_from = _dt.datetime.utcfromtimestamp(
                            to_time - 15 * 3600)
                        d_to = _dt.datetime.utcfromtimestamp(
                            to_time + 15 * 3600)
                        raw = mt5.history_deals_get(d_from, d_to)
                        keep = 200 if self.cfg.is_master else 50
                        deals = sorted(
                            list(raw or []),
                            key=lambda d: int(getattr(d, "time_msc", 0) or
                                              getattr(d, "time", 0) or 0),
                            reverse=True)[:keep]
                        if not self.cfg.is_master and self.cfg.lazy_deal_history:
                            self._last_deals = deals  # reuse on skipped cycles
                    elif self.cfg.lazy_deal_history and not self.cfg.is_master:
                        deals = getattr(self, "_last_deals", [])
                    if self.cfg.is_master:
                        window_from = int(
                            (to_time - self.deal_window_sec) * 1000)

                snap = self._build_snapshot(acc, positions, orders, deals, window_from)
                # adaptive slowdown for slaves: nothing changed for many cycles
                rate = self.poll_rate
                if not self.cfg.is_master:
                    if self._snapshot_signature(snap) != getattr(self, "_last_sig", None):
                        self._idle_cycles = 0
                        rate = self.poll_rate
                    else:
                        self._idle_cycles += 1
                        if self._idle_cycles > 40:       # ~10s idle at 250ms
                            rate = min(self.poll_rate * 3, 1000)
                    self._last_sig = self._snapshot_signature(snap)
                build_ms = (time.perf_counter() - cycle_start) * 1000.0
                self.conn.send(P.snapshot(
                    self.cfg.terminal_id, snap,
                    {"build_ms": round(build_ms, 1)}))
            except (OSError, EOFError):
                log.info("controller pipe closed for %s; exiting poll loop",
                         self.cfg.terminal_id)
                return
            except Exception:
                log.exception("poll cycle error for %s", self.cfg.terminal_id)
                self._handle_connection_lost()
                continue

            elapsed = time.perf_counter() - cycle_start
            sleep_s = max(0.003, rate / 1000.0 - elapsed)
            # wake up in small steps so actions grab the mt5 lock quickly
            end_t = time.perf_counter() + sleep_s
            while time.perf_counter() < end_t and not self.stop_event.is_set():
                time.sleep(min(0.005, max(0.0, end_t - time.perf_counter())))

    def _check_account_drift(self, acc) -> None:
        """Detect a runtime account switch (user logged into another account
        in the same MT5 terminal). Only applies when a login is configured.
        Once drifted we notify the controller once and refuse all actions."""
        if not self.cfg.login:
            return
        actual = int(getattr(acc, "login", 0) or 0)
        if not actual or actual == int(self.cfg.login):
            return
        if not self.account_drifted:
            self.account_drifted = True
            self._drift_notified = False
        if not self._drift_notified:
            try:
                self.conn.send(P.account_drift(
                    self.cfg.terminal_id, int(self.cfg.login), actual,
                    str(getattr(acc, "server", "") or "")))
                self._drift_notified = True
            except (OSError, EOFError):
                pass

    def _recheck_account(self) -> None:
        """Controller asked us to re-verify the account after the user
        switched back. Clear the drift flag only if the account now matches."""
        if not self.cfg.login:
            self.account_drifted = False
            self._drift_notified = False
            return
        try:
            acc = self.mt5.account_info()
        except Exception:
            return
        actual = int(getattr(acc, "login", 0) or 0) if acc else 0
        if actual == int(self.cfg.login):
            self.account_drifted = False
            self._drift_notified = False
            try:
                self.conn.send(P.status(self.cfg.terminal_id, "ACCOUNT_RESTORED"))
            except (OSError, EOFError):
                pass

    def _snapshot_signature(self, snap: dict) -> tuple:
        pos = tuple(
            (p["ticket"], round(p["volume"], 8), p["sl"], p["tp"],
             round(p["profit"], 2))
            for p in snap["positions"]
        )
        return (snap["equity"], snap["balance"], pos, len(snap["orders"]))

    def _build_snapshot(self, acc, positions, orders, deals, window_from: int) -> dict:
        term = None
        with self.mt5_lock:
            term = self.mt5.terminal_info()
        term_d = _nt_to_dict(term)
        acc_d = _nt_to_dict(acc)
        return {
            "terminal_id": self.cfg.terminal_id,
            "login": int(acc_d.get("login", 0) or 0),
            "account_name": acc_d.get("name", ""),
            "server": acc_d.get("server", ""),
            "currency": acc_d.get("currency", ""),
            "leverage": int(acc_d.get("leverage", 0) or 0),
            "margin_mode": int(acc_d.get("margin_mode", 0) or 0),
            "trade_allowed": bool(acc_d.get("trade_allowed", False)),
            "terminal_trade_allowed": bool(term_d.get("trade_allowed", False)),
            "connected_to_broker": bool(term_d.get("connected", False)),
            "balance": float(acc_d.get("balance", 0.0)),
            "equity": float(acc_d.get("equity", 0.0)),
            "margin": float(acc_d.get("margin", 0.0)),
            "margin_free": float(acc_d.get("margin_free", 0.0)),
            "margin_level": float(acc_d.get("margin_level", 0.0)),
            "profit": float(acc_d.get("profit", 0.0)),
            "positions": [_nt_to_dict(p) for p in positions],
            "orders": [_nt_to_dict(o) for o in orders],
            "deals": [_nt_to_dict(d) for d in deals],
            "deal_window_from_ms": window_from,
            "ts_utc_ms": now_ms(),
            "ts_monotonic": time.perf_counter(),
        }

    def _handle_connection_lost(self) -> None:
        self._invalidate_symbol_cache()  # A6: specs may change after reconnect
        self.conn.send(P.status(self.cfg.terminal_id, "DISCONNECTED",
                                self._last_error()))
        self._reconnect_loop()

    def _reconnect_loop(self, initial_failed: bool = False) -> None:
        attempt = 0
        while not self.stop_event.is_set():
            attempt += 1
            time.sleep(min(10.0, 1.0 + attempt * 0.5))
            try:
                with self.mt5_lock:
                    if self._initialize_terminal():
                        self.conn.send(P.status(self.cfg.terminal_id, "CONNECTED"))
                        self._send_hello()
                        if initial_failed:
                            self._reader_thread = threading.Thread(
                                target=self._reader_loop, name="worker-reader",
                                daemon=True)
                            self._reader_thread.start()
                        return
            except Exception:
                pass
            self.conn.send(P.status(self.cfg.terminal_id, "CONNECTING",
                                    f"retry {attempt}: {self._last_error()}"))

    # ------------------------------------------------------------------
    # action execution
    # ------------------------------------------------------------------

    def _execute_action(self, msg: dict) -> None:
        action_id = msg["action_id"]
        action_type = msg["action_type"]
        params = msg.get("params", {})
        # SAFETY: once the configured account has drifted, refuse every
        # trade action. Query-only actions stay allowed for diagnostics.
        read_only = {P.ACT_GET_SYMBOL_SPECS, P.ACT_VERIFY_POSITION}
        if self.account_drifted and action_type not in read_only:
            self.conn.send(P.action_result(
                self.cfg.terminal_id, action_id, ok=False,
                error="账号已变更（ACCOUNT DRIFT），已拒绝下单；请在 MT5 切回配置账号",
                error_code=-99))
            return
        t0 = time.perf_counter()
        try:
            handler = getattr(self, f"_act_{action_type}", None)
            if handler is None:
                self.conn.send(P.action_result(
                    self.cfg.terminal_id, action_id, ok=False,
                    error=f"unknown action {action_type}"))
                return
            if self.cfg.detailed_timing:
                self._phase_local.t = {"dequeue_us": 0}
            data = handler(params)
            latency_us = int((time.perf_counter() - t0) * 1_000_000)
            # A7: per-phase monotonic timings ride on the existing latencies
            # dict — no IPC protocol change, no cross-machine clock dependency.
            lat = {"worker_exec_us": latency_us}
            if self.cfg.detailed_timing:
                for k, v in getattr(self._phase_local, "t", {}).items():
                    lat[k] = v
                # verify outcome travels back for controller-side state machine
                if "verify" in data:
                    data.setdefault("_verify", data["verify"])
            self.conn.send(P.action_result(
                self.cfg.terminal_id, action_id, ok=data.pop("ok", True),
                data=data, error=data.pop("error", ""),
                error_code=data.pop("error_code", 0),
                retcode=data.pop("retcode", 0),
                latencies=lat))
        except (OSError, EOFError):
            log.warning("pipe closed while answering action %s", action_id)
        except Exception as exc:
            log.exception("action %s failed", action_type)
            try:
                self.conn.send(P.action_result(
                    self.cfg.terminal_id, action_id, ok=False,
                    error=str(exc), error_code=-1))
            except Exception:
                pass

    # ---------------- helpers ----------------

    def _choose_filling(self, symbol_info) -> int:
        fm = int(getattr(symbol_info, "filling_mode", 0) or 0)
        if fm & SYMBOL_FILLING_IOC:
            return ORDER_FILLING_IOC
        if fm & SYMBOL_FILLING_FOK:
            return ORDER_FILLING_FOK
        return ORDER_FILLING_RETURN

    def _get_symbol(self, symbol: str):
        # A6: cache STATIC symbol specs (filling/digits/point/volume/stops).
        # Tick is never cached — callers fetch symbol_info_tick fresh.
        if self.cfg.cache_symbol_specs:
            cached = self._symbol_spec_cache.get(symbol)
            if cached is not None:
                return cached
        info = self.mt5.symbol_info(symbol)
        if info is None:
            # try to select the symbol in Market Watch first
            self.mt5.symbol_select(symbol, True)
            info = self.mt5.symbol_info(symbol)
        if info is not None and self.cfg.cache_symbol_specs:
            self._symbol_spec_cache[symbol] = info
        return info

    def _invalidate_symbol_cache(self, symbol: Optional[str] = None) -> None:
        """A6: drop cached specs on reconnect / INVALID_FILL / spec errors."""
        if symbol:
            self._symbol_spec_cache.pop(symbol, None)
        else:
            self._symbol_spec_cache.clear()

    def _validate_stops(self, side_buy: bool, price: float, sl: float, tp: float) -> Optional[str]:
        """Reject absurd stops before hitting the broker."""
        if sl and price and abs(price - sl) / max(price, 1e-9) > SLTP_SANITY_RATIO:
            return "SL_UNREASONABLE_DISTANCE"
        if tp and price and abs(tp - price) / max(price, 1e-9) > SLTP_SANITY_RATIO:
            return "TP_UNREASONABLE_DISTANCE"
        return None

    def _result_common(self, res) -> dict:
        return {
            "retcode": int(getattr(res, "retcode", 0) or 0),
            "order": int(getattr(res, "order", 0) or 0),
            "deal": int(getattr(res, "deal", 0) or 0),
            "volume": float(getattr(res, "volume", 0.0) or 0.0),
            "price": float(getattr(res, "price", 0.0) or 0.0),
            "comment": str(getattr(res, "comment", "") or ""),
        }

    def _send_order(self, request: dict) -> tuple:
        res = self.mt5.order_send(request)
        res_d = _nt_to_dict(res)
        # A6: INVALID_FILL (10030) means the broker rejected our filling mode —
        # the cached static spec is now suspect. Drop it so the next attempt
        # re-queries and re-chooses filling (controlled recovery).
        if int(res_d.get("retcode", 0) or 0) == 10030:
            sym = request.get("symbol")
            if sym:
                self._invalidate_symbol_cache(sym)
        return res, res_d

    # ---------------- action handlers ----------------

    def _act_open_position(self, p: dict) -> dict:
        # P2 timing probe: per-phase monotonic marks ride on _phase_local.t
        # (same channel as A7) so each MT5 roundtrip is visible in the DB.
        ph = getattr(self._phase_local, "t", None)
        if ph is None:
            ph = {}
        with self.mt5_lock:
            mt5 = self.mt5
            symbol = p["symbol"]
            is_buy = str(p["side"]).upper() == "BUY"
            volume = float(p["volume"])
            t = time.perf_counter()
            info = self._get_symbol(symbol)
            ph["spec_us"] = int((time.perf_counter() - t) * 1_000_000)
            if info is None:
                return {"ok": False, "error": f"symbol not found: {symbol}",
                        "error_code": -2}
            if info.trade_mode == 0:
                return {"ok": False, "error": "trading disabled for symbol",
                        "error_code": -3}
            t = time.perf_counter()
            tick = mt5.symbol_info_tick(symbol)
            ph["tick_us"] = int((time.perf_counter() - t) * 1_000_000)
            if tick is None:
                return {"ok": False, "error": "no tick data", "error_code": -4}
            price = float(tick.ask) if is_buy else float(tick.bid)

            sl = p.get("sl") or 0.0
            tp = p.get("tp") or 0.0
            # DISTANCE mode: resolve absolute levels from own tick
            if p.get("sltp_mode") == "DISTANCE":
                sl_dist = float(p.get("sl_distance") or 0.0)
                tp_dist = float(p.get("tp_distance") or 0.0)
                if sl_dist > 0:
                    sl = price - sl_dist if is_buy else price + sl_dist
                if tp_dist > 0:
                    tp = price + tp_dist if is_buy else price - tp_dist
            insane = self._validate_stops(is_buy, price, sl, tp)
            if insane:
                return {"ok": False, "error": insane, "error_code": -5}
            digits = int(getattr(info, "digits", 5))
            sl = round(sl, digits) if sl else 0.0
            tp = round(tp, digits) if tp else 0.0

            request = {
                "action": TRADE_ACTION_DEAL,
                "symbol": symbol,
                "volume": volume,
                "type": C.ORDER_TYPE_BUY if is_buy else C.ORDER_TYPE_SELL,
                "price": price,
                "sl": sl,
                "tp": tp,
                "deviation": int(p.get("deviation_points", self.slippage_points)),
                "magic": int(p.get("magic", C.MAGIC_BASE)),
                "comment": str(p.get("comment", ""))[:31],
                "type_time": mt5.ORDER_TIME_GTC,
                "type_filling": self._choose_filling(info),
            }

            # margin pre-check (optional, adds one local roundtrip).
            # P2: skip when precheck_margin=0 — order_send itself validates
            # margin and returns a retcode, so this is a redundant IPC.
            t = time.perf_counter()
            if self.precheck_margin:
                check = mt5.order_check(request)
                if check is None or int(getattr(check, "retcode", 0)) not in (
                        0, TRADE_RETCODE_PLACED, TRADE_RETCODE_DONE,
                        TRADE_RETCODE_DONE_PARTIAL):
                    ph["check_us"] = int((time.perf_counter() - t) * 1_000_000)
                    return {"ok": False, "error": "order_check rejected",
                            "error_code": int(getattr(check, "retcode", 0) or -6),
                            "retcode": int(getattr(check, "retcode", 0) or 0)}
            ph["check_us"] = int((time.perf_counter() - t) * 1_000_000)

            t = time.perf_counter()
            res, res_d = self._send_order(request)
            ph["send_us"] = int((time.perf_counter() - t) * 1_000_000)
            retcode = res_d.get("retcode", 0)

            # single controlled retry on INVALID_STOPS, only when allowed:
            if retcode == TRADE_RETCODE_INVALID_STOPS and sl == 0.0 and tp == 0.0:
                pass  # stops were already empty; nothing to relax
            elif retcode == TRADE_RETCODE_INVALID_STOPS and p.get("allow_stops_adjust"):
                stops_level = int(getattr(info, "trade_stops_level", 0)) * \
                    float(getattr(info, "point", 0.00001))
                if is_buy:
                    if sl and sl > price - stops_level:
                        sl = round(price - stops_level, digits)
                    if tp and tp < price + stops_level:
                        tp = round(price + stops_level, digits)
                else:
                    if sl and sl < price + stops_level:
                        sl = round(price + stops_level, digits)
                    if tp and tp > price - stops_level:
                        tp = round(price - stops_level, digits)
                request.update({"sl": sl, "tp": tp})
                res, res_d = self._send_order(request)
                retcode = res_d.get("retcode", 0)

            if retcode not in (TRADE_RETCODE_DONE, TRADE_RETCODE_DONE_PARTIAL,
                               TRADE_RETCODE_PLACED):
                # IMPORTANT: no blind resend on timeout-like codes
                return {"ok": False, "retcode": retcode,
                        "error_code": retcode,
                        "error": C.RETCODES.get(retcode, f"retcode {retcode}")}

            order_ticket = res_d.get("order", 0)
            deal_ticket = res_d.get("deal", 0)
            # P2 fast path: order_send already returned DONE with a real
            # order/deal ticket. On hedging accounts the position ticket equals
            # the deal ticket; trusting it avoids one more positions_get IPC.
            # Fall back to the full verify whenever the ticket is missing or
            # the switch is off (rollback = 0).
            t = time.perf_counter()
            if self.fast_fill_confirm and retcode in (
                    TRADE_RETCODE_DONE, TRADE_RETCODE_DONE_PARTIAL) and \
                    (int(deal_ticket or 0) > 0 or int(order_ticket or 0) > 0):
                position_id = int(deal_ticket or order_ticket)
                ph["verify_us"] = 0
                ph["verify_fast"] = 1
            else:
                position_id = self._verify_position_exists(symbol, order_ticket)
                ph["verify_us"] = int((time.perf_counter() - t) * 1_000_000)
            if position_id is None:
                return {"ok": False, "retcode": retcode, "error_code": retcode,
                        "error": "FILL_UNVERIFIED",
                        **{k: res_d.get(k) for k in ("order", "volume", "price")}}
            out = self._result_common(type("R", (), res_d))
            out.update({
                "ok": True,
                "position_id": position_id,
                "symbol_info": {
                    "digits": digits,
                    "point": float(getattr(info, "point", 0.0)),
                    "volume_min": float(getattr(info, "volume_min", 0.0)),
                    "volume_max": float(getattr(info, "volume_max", 0.0)),
                    "volume_step": float(getattr(info, "volume_step", 0.0)),
                },
            })
            return out

    def _verify_position_exists(self, symbol: str, order_ticket: int) -> Optional[int]:
        """After DONE: confirm the position really exists before reporting
        success (Order Reconciliation / Slave Position Verification)."""
        if not order_ticket:
            return None
        poss = self.mt5.positions_get(symbol=symbol) or []
        for pos in poss:
            if int(getattr(pos, "ticket", 0)) == order_ticket:
                return order_ticket
            if int(getattr(pos, "identifier", 0)) == order_ticket:
                return int(pos.ticket)
        # hedging: position ticket == order ticket in most cases; fallback scan:
        for pos in poss:
            if pos.magic == C.MAGIC_BASE:
                return int(pos.ticket)
        return None

    def _act_modify_sltp(self, p: dict) -> dict:
        with self.mt5_lock:
            mt5 = self.mt5
            ticket = int(p["slave_position_id"])
            poss = mt5.positions_get(ticket=ticket) or []
            if not poss:
                return {"ok": False, "error": "position not found",
                        "error_code": -7}
            pos = poss[0]
            sl = float(p.get("sl") or 0.0)
            tp = float(p.get("tp") or 0.0)
            request = {
                "action": TRADE_ACTION_SLTP,
                "symbol": pos.symbol,
                "position": ticket,
                "sl": round(sl, int(p.get("digits", 5))),
                "tp": round(tp, int(p.get("digits", 5))),
            }
            res, res_d = self._send_order(request)
            retcode = res_d.get("retcode", 0)
            ok = retcode in (TRADE_RETCODE_DONE, TRADE_RETCODE_PLACED)
            return {"ok": ok, "retcode": retcode,
                    "error_code": retcode if not ok else 0,
                    "error": C.RETCODES.get(retcode) if not ok else ""}

    def _close_request(self, pos, volume: float) -> dict:
        mt5 = self.mt5
        is_buy = int(pos.type) == C.ORDER_TYPE_BUY
        tick = mt5.symbol_info_tick(pos.symbol)
        price = float(tick.bid) if is_buy else float(tick.ask)
        info = self._get_symbol(pos.symbol)
        return {
            "action": TRADE_ACTION_DEAL,
            "symbol": pos.symbol,
            "volume": round(volume, 8),
            "type": C.ORDER_TYPE_SELL if is_buy else C.ORDER_TYPE_BUY,
            "position": int(pos.ticket),
            "price": price,
            "deviation": self.slippage_points,
            "magic": C.MAGIC_BASE,
            "comment": f"{C.COMMENT_PREFIX}:close"[:31],
            "type_time": mt5.ORDER_TIME_GTC,
            "type_filling": self._choose_filling(info),
        }

    def _act_close_full(self, p: dict) -> dict:
        """A1: three-state position verification.

        positions_get() returns:
          []    -> position genuinely gone (safe to verify closed)
          list  -> position still there (partial / not filled -> reconcile)
          None  -> query FAILED / unknown -> NEVER report success (reconcile)

        Legacy bug: `positions_get(...) or []` collapsed None into [], and
        `still is None or len(still)==0` treated a failed post-close query as
        success. Same None meant "no position" before close but "closed" after
        close — contradictory. Now both pre and post queries distinguish None.
        """
        timing = getattr(self._phase_local, "t", None) if self.cfg.detailed_timing else None
        t_enter = time.perf_counter()

        # ---- F3 全平单写入者仲裁（GPT 2026-12-14 裁决）----
        # 同一 (terminal, ticket) 若已被 F3/EA 接管，worker 绝不提交平仓，
        # 防止双执行体竞争；FROZEN/UNKNOWN 一律 fail-closed，不自动回退逐笔。
        # 空 reader = 未启用仲裁，保持冻结基线逐笔行为。
        if self._close_right_reader is not None:
            try:
                ticket_for_arb = int(p["slave_position_id"])
                verdict = self._close_right_reader.close_right_owner(
                    self.cfg.terminal_id, ticket_for_arb)
                if verdict.action == "SKIP":
                    # 关键：绝不报 verify=closed（会让 controller 误标 mapping CLOSED）。
                    # 报 ok=False + verify=unknown → controller 进入 RECONCILIATION_REQUIRED，
                    # mapping 保持可见，等 F3 实际成交后由对账收口（禁止提前宣布完成）。
                    return {"ok": False, "verify": "unknown",
                            "error": f"FULLCLOSE_HANDED_TO_F3: {verdict.reason}",
                            "error_code": -92, "skipped_by": "F3",
                            "arb_reason": verdict.reason}
                if verdict.action == "FAIL_CLOSED":
                    return {"ok": False, "error": f"FULLCLOSE_FAIL_CLOSED: {verdict.reason}",
                            "error_code": -90, "verify": "unknown"}
            except Exception as _arb_exc:
                # 查库异常一律 fail-closed：宁可不平，不可双平
                return {"ok": False, "error": f"FULLCLOSE_ARBITER_ERROR: {_arb_exc}",
                        "error_code": -91, "verify": "unknown"}

        with self.mt5_lock:
            if timing is not None:
                timing["lock_wait_us"] = int((time.perf_counter() - t_enter) * 1e6)
            ticket = int(p["slave_position_id"])

            # ---- pre-close query: None is UNKNOWN, not "no position" ----
            t_q = time.perf_counter()
            poss = self.mt5.positions_get(ticket=ticket)
            if timing is not None:
                timing["pre_query_us"] = int((time.perf_counter() - t_q) * 1e6)
            if poss is None:
                return {"ok": False, "error": "positions_get returned None before close (unknown)",
                        "error_code": -8, "verify": "unknown"}
            if len(poss) == 0:
                return {"ok": False, "error": "position not found",
                        "error_code": -7, "verify": "absent"}
            pos = poss[0]

            t_req = time.perf_counter()
            request = self._close_request(pos, pos.volume)
            if timing is not None:
                timing["build_request_us"] = int((time.perf_counter() - t_req) * 1e6)
            t_send = time.perf_counter()
            res, res_d = self._send_order(request)
            if timing is not None:
                timing["order_send_us"] = int((time.perf_counter() - t_send) * 1e6)
            retcode = res_d.get("retcode", 0)

            # order_send itself returned None -> unknown, never claim success
            if res is None:
                return {"ok": False, "retcode": retcode, "error": "order_send returned None (unknown)",
                        "error_code": -10, "verify": "unknown",
                        "closed_volume": res_d.get("volume", 0.0)}

            done = retcode in (TRADE_RETCODE_DONE, TRADE_RETCODE_DONE_PARTIAL)

            # ---- post-close query: strict three-state ----
            t_v = time.perf_counter()
            still = self.mt5.positions_get(ticket=ticket)
            if timing is not None:
                timing["post_query_us"] = int((time.perf_counter() - t_v) * 1e6)
            if still is None:
                # unknown -> MUST go to reconciliation, never success
                return {"ok": False, "retcode": retcode,
                        "error": "positions_get returned None after close (unknown)",
                        "error_code": -9, "verify": "unknown",
                        "closed_volume": res_d.get("volume", 0.0)}
            if retcode == C.POSITION_CLOSED_RETCODE:
                # Kimi round 4: 10036 POSITION_CLOSED means the ticket is
                # already gone. It is an idempotent SUCCESS only when the
                # follow-up query confirms an empty list. If the ticket is
                # still visible the order result contradicts broker state:
                # never claim success, go to reconciliation instead.
                if len(still) == 0:
                    return {"ok": True, "retcode": retcode, "error_code": 0,
                            "error": "", "closed_volume": res_d.get("volume", 0.0),
                            "verified": True, "verify": "closed"}
                remaining = float(getattr(still[0], "volume", 0.0) or 0.0)
                return {"ok": False, "retcode": retcode,
                        "error": "POSITION_CLOSED but position still present (state conflict)",
                        "error_code": retcode, "verify": "unknown",
                        "remaining_volume": remaining,
                        "closed_volume": res_d.get("volume", 0.0)}
            if len(still) == 0:
                verify = "closed"
                verified = True
            else:
                # Position still present. Kimi review: classify the outcome,
                # do NOT blanket-label everything "partial":
                #   - explicit reject (MARKET_CLOSED/NO_MONEY/...) -> "rejected"
                #     with ok=False; controller records FAILED, mapping unchanged.
                #   - DONE/DONE_PARTIAL but residual volume remains -> "partial"
                #     (partial fill or stale state) -> reconciliation.
                #   - anything else (timeout/requote/unknown) -> "unknown".
                remaining = float(getattr(still[0], "volume", 0.0) or 0.0)
                verified = False
                if retcode in C.EXPLICIT_REJECT_RETCODES:
                    verify = "rejected"
                    return {"ok": False, "retcode": retcode,
                            "error": "close rejected: " + C.RETCODES.get(retcode, str(retcode)),
                            "error_code": retcode, "verify": "rejected",
                            "remaining_volume": remaining,
                            "closed_volume": res_d.get("volume", 0.0)}
                if retcode in (TRADE_RETCODE_DONE, TRADE_RETCODE_DONE_PARTIAL):
                    verify = "partial"
                else:
                    verify = "unknown"
                return {"ok": False, "retcode": retcode,
                        "error": "position still present after close (" + verify + ")",
                        "error_code": retcode, "verify": verify,
                        "remaining_volume": remaining,
                        "closed_volume": res_d.get("volume", 0.0)}
            return {"ok": done and verified, "retcode": retcode,
                    "error_code": retcode if not (done and verified) else 0,
                    "error": C.RETCODES.get(retcode) if not done else "",
                    "closed_volume": res_d.get("volume", 0.0),
                    "verified": verified, "verify": verify}

    def _act_close_partial(self, p: dict) -> dict:
        with self.mt5_lock:
            ticket = int(p["slave_position_id"])
            volume = float(p["volume"])
            poss = self.mt5.positions_get(ticket=ticket) or []
            if not poss:
                return {"ok": False, "error": "position not found",
                        "error_code": -7}
            pos = poss[0]
            if volume >= pos.volume - C.VOLUME_EPS:
                return self._act_close_full({"slave_position_id": ticket})
            res, res_d = self._send_order(self._close_request(pos, volume))
            retcode = res_d.get("retcode", 0)
            ok = retcode in (TRADE_RETCODE_DONE, TRADE_RETCODE_DONE_PARTIAL)
            return {"ok": ok, "retcode": retcode,
                    "error_code": retcode if not ok else 0,
                    "error": C.RETCODES.get(retcode) if not ok else "",
                    "closed_volume": res_d.get("volume", 0.0)}

    @staticmethod
    def _pending_min_gap(info) -> float:
        """Broker minimum distance for pending orders, in price units."""
        point = float(getattr(info, "point", 0.0) or 0.0)
        if point <= 0:
            point = 0.00001
        stops = int(getattr(info, "trade_stops_level", 0) or 0) * point
        freeze = int(getattr(info, "trade_freeze_level", 0) or 0) * point
        gap = max(stops, freeze, point)
        return gap

    @staticmethod
    def _sanitize_pending_price(otype: int, price: float, tick, point: float,
                                digits: int, gap: float) -> float:
        """Keep the master's absolute price AS-IS unless it violates the
        broker's minimum distance from the current market. If it does, push
        it to the nearest compliant price (one extra point outside the gap).

        Reference price follows the order type (MT5 convention):
          BUY_LIMIT  -> below Bid;  SELL_LIMIT -> above Ask
          BUY_STOP   -> above Ask;  SELL_STOP  -> below Bid
        """
        ask = float(getattr(tick, "ask", 0.0) or 0.0)
        bid = float(getattr(tick, "bid", 0.0) or 0.0)
        eps = point if point > 0 else 0.00001
        if otype == C.ORDER_TYPE_BUY_LIMIT:
            cap = bid - gap
            if price >= cap:
                price = cap - eps
        elif otype == C.ORDER_TYPE_SELL_LIMIT:
            floor_ = ask + gap
            if price <= floor_:
                price = floor_ + eps
        elif otype == C.ORDER_TYPE_BUY_STOP:
            floor_ = ask + gap
            if price <= floor_:
                price = floor_ + eps
        elif otype == C.ORDER_TYPE_SELL_STOP:
            cap = bid - gap
            if price >= cap:
                price = cap - eps
        # unknown/stop-limit types: leave price untouched
        return round(price, digits)

    @staticmethod
    def _sanitize_pending_stops(otype: int, sl: float, tp: float, tick,
                                point: float, digits: int, gap: float):
        """Push a pending order's SL/TP to broker-compliant distances.

        BUY orders become long positions: SL below Bid, TP above Ask.
        SELL orders become short positions: SL above Ask, TP below Bid.
        A zero (unset) value is kept as zero.
        """
        ask = float(getattr(tick, "ask", 0.0) or 0.0)
        bid = float(getattr(tick, "bid", 0.0) or 0.0)
        eps = point if point > 0 else 0.00001
        is_buy = otype in (C.ORDER_TYPE_BUY_LIMIT, C.ORDER_TYPE_BUY_STOP)
        sl = float(sl or 0.0)
        tp = float(tp or 0.0)
        if sl > 0:
            if is_buy:
                cap = bid - gap
                if sl > cap:
                    sl = cap - eps
            else:
                floor_ = ask + gap
                if sl < floor_:
                    sl = floor_ + eps
        if tp > 0:
            if is_buy:
                floor_ = ask + gap
                if tp < floor_:
                    tp = floor_ + eps
            else:
                cap = bid - gap
                if tp > cap:
                    tp = cap - eps
        return round(sl, digits), round(tp, digits)

    def _act_place_pending(self, p: dict) -> dict:
        with self.mt5_lock:
            mt5 = self.mt5
            symbol = p["symbol"]
            otype = int(p["order_type"])
            info = self._get_symbol(symbol)
            if info is None:
                return {"ok": False, "error": f"symbol not found: {symbol}",
                        "error_code": -2}
            master_price = float(p["price"])
            sl = float(p.get("sl") or 0.0)
            tp = float(p.get("tp") or 0.0)
            digits = int(getattr(info, "digits", 5))
            point = float(getattr(info, "point", 0.0) or 0.0)
            if point <= 0:
                point = 0.00001
            gap = self._pending_min_gap(info)

            def build_request(price: float) -> dict:
                return {
                    "action": TRADE_ACTION_PENDING,
                    "symbol": symbol,
                    "volume": float(p["volume"]),
                    "type": otype,
                    "price": price,
                    "sl": round(sl, digits) if sl else 0.0,
                    "tp": round(tp, digits) if tp else 0.0,
                    "magic": int(p.get("magic", C.MAGIC_BASE)),
                    "comment": str(p.get("comment", ""))[:31],
                    "type_time": mt5.ORDER_TIME_GTC,
                    "type_filling": ORDER_FILLING_RETURN,
                }

            # First choice: copy master's absolute price. Only adjust when it
            # violates the broker's minimum distance on THIS account.
            tick = mt5.symbol_info_tick(symbol)
            if tick is None:
                return {"ok": False, "error": "no tick data for pending",
                        "error_code": -4}
            price = self._sanitize_pending_price(
                otype, master_price, tick, point, digits, gap)
            price_adjusted = abs(price - round(master_price, digits)) > 1e-12

            res, res_d = self._send_order(build_request(price))
            retcode = res_d.get("retcode", 0)

            # Broker still rejected on stops (e.g. stricter hidden rule or the
            # market moved): one controlled retry with a fresh tick.
            if retcode == TRADE_RETCODE_INVALID_STOPS:
                tick2 = mt5.symbol_info_tick(symbol)
                if tick2 is not None:
                    price2 = self._sanitize_pending_price(
                        otype, master_price, tick2, point, digits, gap * 1.5)
                    res, res_d = self._send_order(build_request(price2))
                    retcode = res_d.get("retcode", 0)
                    price = price2
                    price_adjusted = True

            if retcode != TRADE_RETCODE_PLACED and retcode != TRADE_RETCODE_DONE:
                return {"ok": False, "retcode": retcode, "error_code": retcode,
                        "error": C.RETCODES.get(retcode, f"retcode {retcode}")}
            # verify order exists
            orders = mt5.orders_get(ticket=res_d.get("order", 0)) or []
            verified = len(orders) > 0
            return {"ok": verified, "order": res_d.get("order", 0),
                    "price": price, "price_adjusted": price_adjusted,
                    "error": "" if verified else "PENDING_UNVERIFIED"}

    def _act_modify_pending(self, p: dict) -> dict:
        with self.mt5_lock:
            mt5 = self.mt5
            ticket = int(p["slave_order_id"])
            # read the real slave order: symbol, type, digits, point, stops
            orders = mt5.orders_get(ticket=ticket) or []
            if not orders:
                return {"ok": False, "error": "pending order not found",
                        "error_code": -7}
            order = orders[0]
            symbol = getattr(order, "symbol", None) or p.get("symbol", "")
            otype = int(getattr(order, "type", p.get("order_type", 0)))
            info = self._get_symbol(symbol)
            if info is None:
                return {"ok": False, "error": f"symbol not found: {symbol}",
                        "error_code": -2}
            digits = int(getattr(info, "digits", 5))
            point = float(getattr(info, "point", 0.0) or 0.0)
            if point <= 0:
                point = 0.00001
            gap = self._pending_min_gap(info)

            master_price = float(p.get("price") or 0.0)
            master_sl = float(p.get("sl") or 0.0)
            master_tp = float(p.get("tp") or 0.0)
            mode = str(p.get("sltp_mode") or C.SlTpMode.ABSOLUTE.value)

            # anchor for DISTANCE: use the slave order's own price (the price
            # that was actually placed, possibly pushed for compliance), not
            # the master's absolute price (issue #50).
            anchor = float(getattr(order, "price_open", 0.0) or 0.0)
            if not anchor:
                anchor = master_price

            def build_request(price: float, sl: float, tp: float) -> dict:
                return {
                    "action": TRADE_ACTION_MODIFY,
                    "order": ticket,
                    "price": price,
                    "sl": round(sl, digits) if sl else 0.0,
                    "tp": round(tp, digits) if tp else 0.0,
                }

            def compute(tick) -> tuple:
                # price: copy master's absolute value, push only if it
                # violates broker minimum distance on this account.
                price = self._sanitize_pending_price(
                    otype, master_price, tick, point, digits, gap)
                sl, tp = master_sl, master_tp
                if mode == C.SlTpMode.DISTANCE.value:
                    is_buy = otype in (C.ORDER_TYPE_BUY_LIMIT,
                                       C.ORDER_TYPE_BUY_STOP)
                    if master_sl > 0:
                        dist = abs(master_price - master_sl)
                        sl = anchor - dist if is_buy else anchor + dist
                    else:
                        sl = 0.0
                    if master_tp > 0:
                        dist = abs(master_tp - master_price)
                        tp = anchor + dist if is_buy else anchor - dist
                    else:
                        tp = 0.0
                sl, tp = self._sanitize_pending_stops(
                    otype, sl, tp, tick, point, digits, gap)
                return price, sl, tp

            tick = mt5.symbol_info_tick(symbol)
            if tick is None:
                return {"ok": False, "error": "no tick for pending modify",
                        "error_code": -4}
            price, sl, tp = compute(tick)
            res, res_d = self._send_order(build_request(price, sl, tp))
            retcode = res_d.get("retcode", 0)

            # controlled retry on INVALID_STOPS with a wider gap and fresh
            # tick, mirroring the place_pending path (unconditional so the
            # master's modification is never silently dropped).
            if retcode == TRADE_RETCODE_INVALID_STOPS:
                tick2 = mt5.symbol_info_tick(symbol)
                if tick2 is not None:
                    price2 = self._sanitize_pending_price(
                        otype, master_price, tick2, point, digits, gap * 1.5)
                    sl2, tp2 = self._sanitize_pending_stops(
                        otype, sl, tp, tick2, point, digits, gap * 1.5)
                    res, res_d = self._send_order(
                        build_request(price2, sl2, tp2))
                    retcode = res_d.get("retcode", 0)

            ok = retcode in (TRADE_RETCODE_DONE, TRADE_RETCODE_PLACED)
            return {"ok": ok, "retcode": retcode,
                    "error_code": retcode if not ok else 0,
                    "error": C.RETCODES.get(retcode) if not ok else ""}

    def _act_remove_pending(self, p: dict) -> dict:
        with self.mt5_lock:
            request = {"action": TRADE_ACTION_REMOVE,
                       "order": int(p["slave_order_id"])}
            res, res_d = self._send_order(request)
            retcode = res_d.get("retcode", 0)
            ok = retcode in (TRADE_RETCODE_DONE, TRADE_RETCODE_PLACED)
            return {"ok": ok, "retcode": retcode,
                    "error_code": retcode if not ok else 0,
                    "error": C.RETCODES.get(retcode) if not ok else ""}

    def _act_get_symbol_specs(self, p: dict) -> dict:
        with self.mt5_lock:
            out = []
            for symbol in p.get("symbols", []):
                info = self._get_symbol(symbol)
                if info is None:
                    continue
                out.append({
                    "symbol": symbol,
                    "digits": int(getattr(info, "digits", 5)),
                    "point": float(getattr(info, "point", 0.0)),
                    "tick_size": float(getattr(info, "trade_tick_size",
                                               getattr(info, "tick_size", 0.0)) or 0.0),
                    "spread_points": int(getattr(info, "spread", 0) or 0),
                    "trade_mode": int(getattr(info, "trade_mode", 0) or 0),
                    "trade_stops_level": int(getattr(info, "trade_stops_level", 0) or 0),
                    "trade_freeze_level": int(getattr(info, "trade_freeze_level", 0) or 0),
                    "filling_mode": int(getattr(info, "filling_mode", 0) or 0),
                    "volume_min": float(getattr(info, "volume_min", 0.0) or 0.0),
                    "volume_max": float(getattr(info, "volume_max", 0.0) or 0.0),
                    "volume_step": float(getattr(info, "volume_step", 0.0) or 0.0),
                    "contract_size": float(getattr(info, "contract_size", 0.0) or 0.0),
                    "trade_exec_mode": int(getattr(info, "trade_exemode", 0) or 0),
                })
            return {"ok": True, "specs": out}

    def _act_verify_position(self, p: dict) -> dict:
        with self.mt5_lock:
            ticket = int(p.get("slave_position_id", 0) or 0)
            order_ticket = int(p.get("slave_order_id", 0) or 0)
            poss = self.mt5.positions_get() or []
            for pos in poss:
                if ticket and int(pos.ticket) == ticket:
                    return {"ok": True, "found": True, "position": _nt_to_dict(pos)}
                if order_ticket and (int(pos.ticket) == order_ticket or
                                     int(getattr(pos, "identifier", 0)) == order_ticket):
                    return {"ok": True, "found": True, "position": _nt_to_dict(pos)}
            return {"ok": True, "found": False}


def run_worker(cfg: WorkerConfig, pipe_address: str) -> None:
    worker = Mt5Worker(cfg, pipe_address)
    worker.run()
