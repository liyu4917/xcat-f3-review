"""Periodic reconciliation: master positions vs copy_mappings vs slave
positions. Safety net for missed events, reconnects, manual closes.

Policy:
- mapping OPEN but master position gone  -> close slave copy (safety-first)
- mapping OPEN but slave position gone   -> mark RECONCILE (manual close?
  never reopen on our own)
- volume drift beyond epsilon            -> mark RECONCILE + report
- master position exists, no mapping, opened AFTER engine start, engine
  running -> missed copy candidate -> only flagged (auto-copy requires
  explicit sync mode at START)
"""
from __future__ import annotations

import logging

from app.core import constants as C
from app.core.utils import now_ms

log = logging.getLogger("engine.reconciler")


class Reconciler:
    def __init__(self, repo, send_fn):
        self.repo = repo
        self.send_fn = send_fn
        # cross 模式: 主账号在 VPS, 信号走 relay, 本地没有主账号 MT5 快照。
        # 因此不能用“快照里找不到主账号仓位”来判定主账号已平仓, 否则会
        # 每 30 秒把所有跟单仓位误平。平仓完全由 VPS EA 推送的事件驱动。
        self.cross_mode = False
        # P2 reconciler race fix: tolerance for snapshot propagation lag.
        # Both overridable via app_settings (0 disables -> legacy behaviour).
        try:
            self.slave_grace_ms = int(
                self.repo.get_setting_int("reconcile_slave_grace_ms",
                                          C.RECONCILE_SLAVE_GRACE_MS))
        except Exception:
            self.slave_grace_ms = C.RECONCILE_SLAVE_GRACE_MS
        try:
            self.snapshot_max_age_ms = int(
                self.repo.get_setting_int("reconcile_snapshot_max_age_ms",
                                          C.RECONCILE_SNAPSHOT_MAX_AGE_MS))
        except Exception:
            self.snapshot_max_age_ms = C.RECONCILE_SNAPSHOT_MAX_AGE_MS

    def run(self, master_login: int, master_positions: dict,
            slave_runtimes: dict) -> list[str]:
        """master_positions: either {position_id: {...}} (legacy, single master)
        or {login: {position_id: {...}}} (multi-master). Auto-detected.
        slave_runtimes: {terminal_id: {snapshot: dict|None, ...}}
        Returns list of human-readable findings (also shown in UI)."""
        findings: list[str] = []
        now = now_ms()
        # Detect multi-master shape: values are dicts whose values are dicts.
        multi = bool(master_positions) and all(
            isinstance(v, dict) for v in master_positions.values())

        def positions_for(m_login: int) -> dict:
            if multi:
                return master_positions.get(m_login, {})
            return master_positions  # legacy single snapshot

        mappings = self.repo.list_open_mappings()
        for m in mappings:
            mapping = dict(m)
            tid = mapping["slave_terminal_id"]
            rt = slave_runtimes.get(tid)
            m_login = int(mapping["master_login"] or 0)
            master_pos = positions_for(m_login).get(mapping["master_position_id"])

            # 1) master closed but mapping still open -> close slave copy
            # cross 模式跳过此分支: 本地没有主账号快照, master_pos 永远为 None,
            # 据此平仓会误杀所有跟单仓位。远程平仓由 EA 的 FULL/CLOSE 事件驱动。
            master_gone = (master_pos is None and not self.cross_mode)
            if master_gone and \
                    mapping["status"] in (C.MappingStatus.OPEN.value,
                                          C.MappingStatus.PARTIAL.value):
                if mapping.get("slave_position_id") and rt is not None:
                    # Kimi round 3: atomic reserve replaces check-then-insert
                    # so concurrent passes cannot both enqueue a close.
                    import uuid
                    action_id = uuid.uuid4().hex
                    ev_id = self.repo.insert_synthetic_event(
                        "RECONCILE_CLOSE",
                        f"master pos {mapping['master_position_id']} closed")
                    params = {"slave_position_id": mapping["slave_position_id"],
                              "_reconcile": True,
                              "mapping_id": mapping["id"], "_type": "close_full"}
                    if not self.repo.reserve_close_action_if_absent(
                            action_id, ev_id, tid, params):
                        continue
                    sent = self.send_fn(tid, action_id, "close_full",
                                        {"slave_position_id":
                                         mapping["slave_position_id"]})
                    if sent:
                        self.repo.update_action(
                            action_id, state=C.ActionState.SENT.value,
                            sent_at_ms=now)
                        # A3: sending is NOT closing — verified result writes
                        # CLOSED. Keep mapping visible to the reconciler.
                        findings.append(
                            f"RECONCILE: master pos {mapping['master_position_id']} "
                            f"closed -> close sent to {tid}, pending verification")
                    else:
                        self.repo.update_action(
                            action_id, state=C.ActionState.RECONCILIATION_REQUIRED.value,
                            completed_at_ms=now,
                            error_message="reconcile close: worker unavailable")
                else:
                    self.repo.update_mapping(
                        mapping["id"], status=C.MappingStatus.RECONCILE.value,
                        error_message="master closed; no slave link")
                    findings.append(
                        f"RECONCILE: mapping {mapping['id']} needs review "
                        "(master closed, slave unknown)")
                continue

            # 2) slave snapshot available: verify slave position exists
            if rt is not None and rt.get("snapshot"):
                # P2 race fix — snapshot freshness guard. A stale snapshot is
                # NOT proof that a position vanished. When snapshot_ms is not
                # provided (legacy callers / tests) treat it as fresh so old
                # behaviour is preserved unless explicitly opted in.
                snap_ms = rt.get("snapshot_ms") or 0
                if snap_ms and self.snapshot_max_age_ms > 0 and \
                        (now - snap_ms) > self.snapshot_max_age_ms:
                    continue  # unknown truth: skip ALL slave-based judgements
                slave_positions = {int(p["ticket"]): p
                                   for p in rt["snapshot"].get("positions", [])}
                spid = mapping.get("slave_position_id")
                if spid and spid not in slave_positions:
                    # P2 race fix — grace window for freshly opened copies.
                    # Snapshot propagation lags a fast open-then-flat burst;
                    # within the grace window, absence in snapshot is not
                    # reliable. Skip instead of marking RECONCILE, so the
                    # position stays OPEN and can join the close batch.
                    created = int(mapping.get("created_at_ms") or 0)
                    age = now - created if created else None
                    if self.slave_grace_ms > 0 and age is not None and \
                            0 <= age < self.slave_grace_ms:
                        findings.append(
                            f"RECONCILE-SKIP: slave {spid} not in snapshot yet "
                            f"but mapping age={age}ms < grace "
                            f"{self.slave_grace_ms}ms on {tid}")
                        continue
                    self.repo.update_mapping(
                        mapping["id"], status=C.MappingStatus.RECONCILE.value,
                        error_message="slave position missing (closed manually?)")
                    findings.append(
                        f"RECONCILE: slave position {spid} missing on {tid}")
                elif spid and spid in slave_positions:
                    drift = abs(float(slave_positions[spid]["volume"]) -
                                float(mapping.get("slave_volume_current") or 0.0))
                    if drift > C.VOLUME_EPS:
                        self.repo.update_mapping(
                            mapping["id"],
                            slave_volume_current=float(
                                slave_positions[spid]["volume"]),
                            error_message=f"volume drift corrected ({drift})")
                        findings.append(
                            f"RECONCILE: volume drift {drift} on {tid} corrected")
        return findings
