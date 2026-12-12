# -*- coding: utf-8 -*-
"""
F3 联调 · 模拟从端执行 EA（独立进程，真实读写共享内存）

用 F2 的 CommandReader / AckWriter 模拟 MQL5 EA 侧逻辑：
  - EXECUTE_BATCH → 生成每 ticket 的 client_intent_id，回 ACK_PERSISTED
  - GRANT         → 持久化 grant（含签发时 emergency_epoch），回 ACK_GRANTED
  - CALL_AUTHORIZED（=7）→ 只有收到它才 "下单"，回 ACK_RESULT（terminal_request_id）
  - EMERGENCY_NOTICE → FROZEN，旧 grant 不复活，回 ACK_FENCE_REJECT
  - command_seq 旧序号拒绝；未授权绝不产生 ACK_RESULT

安全不变量（与真机 MQL5 EA 一致，按 GPT 方案 C 整改）：
  1. client_intent_id 由 "EA" 生成（本模拟器 uuid4）；
  2. EA 到"下单临界点"才主动发 ACK_CALL_AUTH_REQUEST(11)（调用权消耗由 EA 触发）；
  3. 只有收到 CALL_AUTHORIZED 且逐条核验绑定字段匹配才 "下单"（orders_placed 计数）；
  4. EMERGENCY 后冻结，旧 grant 失效，绝不发请求、绝不下单；
  5. 同一 intent 的 CALL_AUTH_REQUEST/CALL_AUTHORIZED 只认一次（重复不下单）。

两种运行方式：
  A) 跨进程实测（补 F2 WindowsBackend 缺口）：worker 用 WindowsBackend 创建映射，
     本进程用 WindowsBackend(open) 打开同名 Global 映射，真实跨进程收发。
  B) 同进程回环（test_f3_link.py 用 MemoryBackend 直接驱动，无子进程）。

本文件主入口用于方式 A；方式 B 由 test_f3_link.py 直接 import SimEA 类。
"""
from __future__ import annotations

import argparse
import sys
import time
import uuid

from f2_shm_channel import (
    WindowsBackend, MemoryBackend, BatchChannel,
    CommandReader, AckWriter, ShmError,
)
from xc_batch_shm import (
    CMD_EXECUTE_BATCH, CMD_GRANT, CMD_REVOKE, CMD_EMERGENCY_NOTICE,
    ACK_RECEIVED, ACK_PERSISTED, ACK_GRANTED, ACK_RESULT, ACK_FENCE_REJECT,
)
from f3_link import (
    CMD_CALL_AUTHORIZED, CMD_CALL_AUTH_REJECTED, ACK_CALL_AUTH_REQUEST,
)

CMD_WAIT_MS = 20


class SimEA:
    """模拟 EA 状态机：读命令、回 ACK；只有 CALL_AUTHORIZED 才下单。"""

    def __init__(self, channel: BatchChannel, verbose: bool = False, wal_path: str | None = None):
        self.ch = channel
        self.verbose = verbose
        # GPT三轮：真实文件 WAL 路径——若提供, 身份持久化到 CSV 文件, 重启从文件恢复
        #（而非仅内存镜像）, 用于验证 MQL5 WAL 文件断电恢复语义。None=纯内存模式。
        self.wal_path = wal_path
        self.cr = CommandReader(channel.cmd_region)
        self.aw = AckWriter(channel.backend, channel.ack_region, channel.event)
        self.last_seq = -1
        self.frozen = False
        self.grant = None            # (batch_id, grant_seq, emergency_epoch)
        self.grant_lease: dict[tuple[str, int], int] = {}  # (batch_id, ticket) -> lease_version
        self.intents: dict[tuple[str, int], str] = {}  # (batch_id, ticket) -> client_intent_id
        # GPT P0-2/P0-3：逐票身份绑定（模拟 EA 本地持久化 WAL），不再用 identifier=ticket
        self.intent_identity: dict[tuple[str, int], dict] = {}  # (bid,tk) -> {identifier,lease,grant_seq,epoch,cid}
        self.orders_placed = 0
        self.acked_types: list[int] = []
        self.auth_requests_sent: set = set()   # 已发过 CALL_AUTH_REQUEST 的 (batch_id, ticket)
        self.call_authorized_seen: set = set() # 已消费过 CALL_AUTHORIZED 的 (batch_id, ticket) —— 重复只认一次
        self.result_rejected = False
        self.running = True
        self.paused = False           # GPT P1-3：可控屏障——暂停 poll 以确定性制造 CMD 覆盖
        self.unknown_recovering = False
        self._tri = 9_000_000        # 模拟 MqlTradeResult.request_id 起点
        self.auto_request = True     # 收到 GRANT 后是否自动进入临界点发请求（测试可关，手工控制时序）

    def _log(self, msg):
        if self.verbose:
            print(f"[SimEA] {msg}", flush=True)

    def poll_once(self) -> bool:
        """读一条命令并处理。返回是否处理了命令。"""
        if self.paused:
            return False
        try:
            cmd = self.cr.read()
        except ShmError:
            return False
        if cmd is None:
            return False
        seq = cmd["command_seq"]
        if seq <= self.last_seq:
            self._log(f"stale seq={seq} <= {self.last_seq}, skip")
            return False
        self.last_seq = seq
        self._handle(cmd)
        return True

    def _ack(self, ack_type, batch_id, items):
        self.aw.write(ack_type=ack_type, batch_id=batch_id, items=items)
        self.acked_types.append(ack_type)
        self._log(f"ACK type={ack_type} batch={batch_id} items={len(items)}")

    def preflight_batch(self, batch_id: str) -> bool:
        """GPT P1-1：整批执行前预检——逐票确认本地有 intent/身份，GRANT 匹配，未冻结。
        全部通过才允许发一次 CALL_AUTH_REQUEST。预检失败整批 fail-closed。"""
        if self.frozen:
            self._log("预检失败：FROZEN")
            return False
        if self.grant is None or self.grant[0] != batch_id:
            self._log("预检失败：无匹配 GRANT")
            return False
        keys = [k for k in self.intents if k[0] == batch_id]
        if not keys:
            self._log("预检失败：无 intent")
            return False
        for key in keys:
            ident = self.intent_identity.get(key)
            if not ident or not ident.get("cid"):
                self._log(f"预检失败：ticket={key[1]} 无持久化身份")
                return False
            # GPT P0-3：逐票 grant_seq/epoch/lease 各不相同，不得与批次 max（self.grant）比对。
            # 这里只校验逐票身份已随 GRANT 落定（grant_seq>0 且 epoch 与 GRANT 围栏一致）。
            if (int(ident.get("grant_seq", 0)) <= 0
                    or int(ident.get("epoch", -1)) != self.grant[2]):
                self._log(f"预检失败：ticket={key[1]} 身份未随 GRANT 落定")
                return False
        return True

    def enter_critical_and_request(self, batch_id: str):
        """模拟 EA 到达下单临界点：先整批预检（P1-1），再主动发 CALL_AUTH_REQUEST(11)。"""
        if not self.preflight_batch(batch_id):
            return False
        bid, grant_seq, grant_epoch = self.grant
        items = []
        for (b, tk), cid in list(self.intents.items()):
            if b != batch_id:
                continue
            key = (batch_id, tk)
            if key in self.auth_requests_sent:
                continue  # 同一 intent 不发第二次请求
            self.auth_requests_sent.add(key)
            ident = self.intent_identity.get(key, {})
            items.append({
                "position_ticket": tk,
                "position_identifier": ident.get("identifier", tk),  # 真实 identifier，非 ticket
                "client_intent_id": cid,
                "grant_seq": ident.get("grant_seq", grant_seq),       # 逐票真实 grant_seq
                "fence_epoch_checked": ident.get("epoch", grant_epoch),
                "lease_version": ident.get("lease", self.grant_lease.get(key, 0)),
                "submit_intent_state": 1,  # SUBMIT_INTENT_GRANTED，不等于可下单
            })
        if not items:
            self._log("临界点无可请求的 ticket")
            return False
        # GPT三轮 P0-1：先 WAL 落盘成功, 才发 ACK11；失败则不发（fail-closed）
        if not self._wal_persist(batch_id, "GRANTED"):
            self._log("CALL_AUTH_REQUEST 前 WAL 落盘失败, 拒绝发 ACK11（fail-closed）")
            return False
        self._ack(ACK_CALL_AUTH_REQUEST, batch_id, items)
        self._log(f"临界点发出 CALL_AUTH_REQUEST items={len(items)} (WAL 已先落盘)")
        return True

    # ---- GPT三/四轮：真实文件级 WAL（临时文件+完整快照校验+原子替换）----
    # 格式与 MQL5 v2.20 同构：
    #   首行 WAL2|batch|state|expected|count|checksum
    #   数据 batch|ticket|identifier|cid|lease|grant_seq|epoch|requested|authorized
    #   checksum = sha256(首行去校验位 + 全部数据行)[:16]，覆盖 batch/state/expected/count。
    WAL_STATES = {"PREPARED", "GRANTED", "FROZEN", "REJECTED", "UNKNOWN", "SUBMITTED"}

    @staticmethod
    def _wal_checksum(head: str, body: str) -> str:
        import hashlib
        return hashlib.sha256((head + body).encode("utf-8")).hexdigest()[:16]

    def _wal_persist(self, batch_id: str, state: str):
        """把该批次的逐票身份+状态写入文件 WAL（模拟 MQL5 WalPersistAll 的原子快照）。
        GPT四轮：checksum 覆盖完整快照；写 tmp→fsync→回读整体校验→os.replace 原子替换。
        返回 True=落盘成功；False=失败（调用方须 fail-closed）。"""
        if not self.wal_path:
            return True  # 纯内存模式：视为成功
        import os
        if state not in self.WAL_STATES:
            return False
        keys = sorted([k for k in self.intent_identity if k[0] == batch_id], key=lambda x: x[1])
        rows = []
        for k in keys:
            ident = self.intent_identity[k]
            requested = 1 if k in self.auth_requests_sent else 0
            authorized = 1 if k in self.call_authorized_seen else 0
            rows.append("|".join([
                batch_id, str(k[1]), str(ident["identifier"]), ident["cid"], str(ident["lease"]),
                str(ident["grant_seq"]), str(ident["epoch"]), str(requested), str(authorized),
            ]))
        body = "".join(r + "\n" for r in rows)
        head = f"WAL2|{batch_id}|{state}|{len(rows)}|{len(rows)}|"
        checksum = self._wal_checksum(head, body)
        snapshot = head + checksum + "\n" + body
        tmp = self.wal_path + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8", newline="\n") as f:
                f.write(snapshot)
                f.flush()
                os.fsync(f.fileno())          # 等价于 FileFlush 强制落盘
            # 回读整体校验（首行 batch/state/expected/count + 全部逐票行）
            if self._wal_validate(tmp, batch_id) is None:
                return False
            os.replace(tmp, self.wal_path)    # 同卷原子替换（等价 MoveFileExW REPLACE_EXISTING）
            return True
        except Exception:
            return False

    def _wal_validate(self, path: str, batch_id: str):
        """校验一个 WAL 文件。返回 (state, rows) 或 None（任意头部/字段异常 → 整批拒绝）。"""
        import os
        if not os.path.exists(path):
            return None
        try:
            with open(path, "r", encoding="utf-8") as f:
                lines = f.read().splitlines()
            if not lines:
                return None
            hf = lines[0].split("|")
            if len(hf) != 6 or hf[0] != "WAL2" or hf[1] != batch_id:
                return None
            state = hf[2]
            if state not in self.WAL_STATES:          # state 白名单
                return None
            expected = int(hf[3]); declared = int(hf[4]); checksum = hf[5]
            if expected < 0 or declared != expected or len(lines) - 1 != expected:
                return None
            body = "".join(line + "\n" for line in lines[1:])
            head = f"WAL2|{hf[1]}|{hf[2]}|{hf[3]}|{hf[4]}|"
            if self._wal_checksum(head, body) != checksum:   # 覆盖完整快照
                return None
            rows = []
            seen = set()
            for line in lines[1:]:
                fl = line.split("|")
                if len(fl) != 9 or fl[0] != batch_id:      # 逐票 batch 一致（防混批）
                    return None
                tk = int(fl[1]); ident = int(fl[2])
                req = int(fl[7]); aut = int(fl[8])
                if not fl[3] or len(fl[3]) < 8 or tk == 0 or ident == 0:
                    return None
                if req not in (0, 1) or aut not in (0, 1):
                    return None
                if tk in seen:                             # 数值判重
                    return None
                seen.add(tk)
                rows.append({
                    "ticket": tk, "identifier": ident, "cid": fl[3],
                    "lease": int(fl[4]), "grant_seq": int(fl[5]), "epoch": int(fl[6]),
                    "requested": req == 1, "authorized": aut == 1,
                })
            return (state, rows)
        except Exception:
            return None

    def _wal_load(self, batch_id: str):
        """从文件 WAL 校验并恢复。返回 (state, rows) 或 None（文件缺失/损坏 → 整批 UNKNOWN）。
        GPT四轮 P0-1：正式缺失但 tmp 存在（替换前崩溃）、或 tmp 残留（替换失败）→ 一律 None。"""
        if not self.wal_path:
            return None
        import os
        tmp = self.wal_path + ".tmp"
        main_exists = os.path.exists(self.wal_path)
        tmp_exists = os.path.exists(tmp)
        if not main_exists and not tmp_exists:
            return None
        if tmp_exists:
            # 崩溃窗口：正式可能缺失或过时；即使 tmp 自身合法也不当作"无批次"，交由上层 UNKNOWN
            return None
        return self._wal_validate(self.wal_path, batch_id)

    def simulate_restart(self, batch_id: str):
        """GPT三轮 P0-2/P0-5：模拟 EA 重启。优先从文件 WAL 校验恢复；
        快照缺失/损坏 → 整批 UNKNOWN/FROZEN（不跳过坏行）；绝不重新生成 cid、不重发、不重下单。"""
        # 先清空内存镜像，强制从文件恢复（真实断电语义）
        import os
        tmp_exists = bool(self.wal_path and os.path.exists(self.wal_path + ".tmp"))
        loaded = self._wal_load(batch_id) if self.wal_path else None
        if self.wal_path:
            self.intent_identity.clear()
            self.intents.clear()
            self.auth_requests_sent.clear()
            self.call_authorized_seen.clear()
            self.unknown_recovering = False
            self.frozen = False
            if loaded is None:
                # GPT四轮 P0-1：tmp 残留（替换前/中崩溃）→ 不能当无 WAL，整批 UNKNOWN/FROZEN
                # 其余：文件缺失/损坏 → 同样是整批 UNKNOWN/FROZEN，绝不重开请求入口
                self.unknown_recovering = True
                self.frozen = True
                return "UNKNOWN_TMP_RECOVERING" if tmp_exists else "UNKNOWN_CORRUPT_WAL"
            state, rows = loaded
            for r in rows:
                key = (batch_id, r["ticket"])
                self.intent_identity[key] = {
                    "identifier": r["identifier"], "cid": r["cid"], "lease": r["lease"],
                    "grant_seq": r["grant_seq"], "epoch": r["epoch"],
                }
                self.intents[key] = r["cid"]
                if r["requested"]:
                    self.auth_requests_sent.add(key)
                if r["authorized"]:
                    self.call_authorized_seen.add(key)
            keys = [k for k in self.intent_identity if k[0] == batch_id]
            had_requested = any(k in self.auth_requests_sent for k in keys)
            was_authorized = any(k in self.call_authorized_seen for k in keys)
            self.poll_once_pending = True
            # P0-5：FROZEN/REJECTED/在途/已授权 → UNKNOWN, 不重开请求入口
            if state in ("FROZEN", "REJECTED", "SUBMITTED", "UNKNOWN") or (had_requested and not was_authorized):
                self.unknown_recovering = True
                return f"UNKNOWN_STATE_{state}"
            return f"RESTORED_{state}_NO_RESEND"

        # ---- 纯内存模拟（无文件 WAL）：保留旧语义 ----
        restored = [(k, v) for k, v in self.intent_identity.items() if k[0] == batch_id]
        if not restored:
            return "NO_INTENT"
        had_requested = any(k in self.auth_requests_sent for k, _ in restored)
        was_authorized = any(k in self.call_authorized_seen for k, _ in restored)
        self.poll_once_pending = True
        if had_requested and not was_authorized:
            self.unknown_recovering = True
            return "UNKNOWN_IN_FLIGHT_RECONCILING"
        return "RESTORED_NO_RESEND"

    def _handle(self, cmd):
        ct = cmd["command_type"]
        bid = cmd["batch_id"]
        tickets = cmd["tickets"]
        self._log(f"CMD type={ct} batch={bid} tickets={len(tickets)} seq={cmd['command_seq']}")

        if ct == CMD_EMERGENCY_NOTICE:
            # GPT三轮 P0-3：急停只冻结执行, 不清在途请求标记、不清 UNKNOWN。
            self.frozen = True
            self.grant = None
            self.grant_lease.clear()
            # 关键: 不清 auth_requests_sent / call_authorized_seen / unknown_recovering
            if not self._wal_persist(bid, "FROZEN"):
                self._log("EMERGENCY WAL 落盘失败（内存已 FROZEN, 在途标记保留）")
            self._ack(ACK_FENCE_REJECT, bid, [])
            self._log("FROZEN, in-flight markers PRESERVED (只冻结执行, 保留在途/UNKNOWN 到 F4)")
            return

        if self.frozen:
            self._log("frozen, ignore command")
            return

        if ct == CMD_EXECUTE_BATCH:
            items = []
            for t in tickets:
                tk = int(t["position_ticket"])
                cid = str(uuid.uuid4())
                ident = int(t["position_identifier"])  # 真实 identifier，不用 tk 冒充
                self.intents[(bid, tk)] = cid
                self.intent_identity[(bid, tk)] = {
                    "identifier": ident, "cid": cid, "lease": int(cmd["lease_version"]),
                    "grant_seq": 0, "epoch": 0,
                }
                items.append({
                    "position_ticket": tk,
                    "position_identifier": ident,
                    "lease_version": cmd["lease_version"],
                    "client_intent_id": cid,
                })
            self._ack(ACK_PERSISTED, bid, items)
            return

        if ct == CMD_GRANT:
            self.grant = (bid, cmd["grant_seq"], cmd["emergency_epoch"])
            for t in tickets:
                tk = int(t["position_ticket"])
                # GPT P0-3：逐票真实 grant_seq/lease/epoch/cid（不再批次 max）
                gseq = int(t.get("f3_grant_seq", cmd["grant_seq"]))
                ep = int(t.get("f3_emergency_epoch", cmd["emergency_epoch"]))
                lv = int(t.get("f3_lease_version", cmd.get("lease_version", 0)))
                cid_from_cmd = t.get("f3_client_intent_id", "")
                self.grant_lease[(bid, tk)] = lv
                rec = self.intent_identity.setdefault((bid, tk), {
                    "identifier": int(t["position_identifier"]),
                    "cid": self.intents.get((bid, tk), cid_from_cmd),
                    "lease": lv, "grant_seq": gseq, "epoch": ep,
                })
                rec.update({"grant_seq": gseq, "epoch": ep, "lease": lv})
                if cid_from_cmd:
                    rec["cid"] = cid_from_cmd
            items = [{
                "position_ticket": int(t["position_ticket"]),
                "grant_seq": cmd["grant_seq"],
                "fence_epoch_checked": cmd["emergency_epoch"],
            } for t in tickets]
            # GPT三轮 P0-1：GRANT 身份先落 WAL 再回 ACK（落盘失败 fail-closed）
            if not self._wal_persist(bid, "GRANTED"):
                self._log("GRANT WAL 落盘失败, 拒绝 ACK_GRANTED（fail-closed）")
                return
            self._ack(ACK_GRANTED, bid, items)
            self._log(f"grant stored seq={cmd['grant_seq']} epoch={cmd['emergency_epoch']} (仍未下单)")
            # 模拟 EA 到达临界点：默认收到 GRANT 后进入临界点并发请求（可关闭以手工控制时序）
            if self.auto_request:
                self.enter_critical_and_request(bid)
            return

        if ct == CMD_CALL_AUTHORIZED:
            # GPT三轮 P0-4：UNKNOWN 硬门禁——重启后状态不明，任何旧 CMD7 都零下单
            if self.unknown_recovering:
                self._log("CMD7 被 UNKNOWN 硬门禁拒绝, 零下单（只走F4对账）")
                return
            # 关键门禁（GPT 方案 C）：必须有持久化 grant、且逐条核验授权绑定字段与本地一致才下单
            if self.grant is None or self.grant[0] != bid:
                self._log("CALL_AUTHORIZED 但无 grant，拒绝下单（fail-closed）")
                return
            bid_g, grant_seq_g, grant_epoch_g = self.grant
            # 绑定字段从 CMD header 读（与 GRANT 同口径），逐条核验与本地一致
            hdr_grant_seq = int(cmd.get("grant_seq", -1))
            hdr_epoch = int(cmd.get("emergency_epoch", -1))
            hdr_lease = int(cmd.get("lease_version", -1))
            items = []
            # GPT三轮 P1-2：票数/唯一ticket/完整集合必须与本地 WAL 一一对应
            local_keys = {k[1] for k in self.intent_identity if k[0] == bid}
            frame_tk = [int(t["position_ticket"]) for t in tickets]
            if (len(tickets) != len(local_keys)
                    or len(set(frame_tk)) != len(frame_tk)
                    or set(frame_tk) != local_keys):
                self._log("CALL_AUTHORIZED 票数/重复票/集合不符, 整批拒绝（P1-2）")
                return
            # GPT P0-3：先整批逐票预核对，任何一张身份字段不匹配 → 整批拒绝（fail-closed）
            ident = self.intent_identity
            all_match = True
            for t in tickets:
                tk = int(t["position_ticket"])
                key = (bid, tk)
                rec = ident.get(key)
                cid_local = self.intents.get(key, "")
                if rec is None or not cid_local:
                    all_match = False; break
                if (key not in self.auth_requests_sent
                        or int(t.get("position_identifier", -1)) != rec["identifier"]
                        or int(t.get("f3_grant_seq", -1)) != rec["grant_seq"]
                        or int(t.get("f3_emergency_epoch", -1)) != rec["epoch"]
                        or int(t.get("f3_lease_version", -1)) != rec["lease"]
                        or str(t.get("f3_client_intent_id", "")) != rec["cid"]
                        or hdr_grant_seq != grant_seq_g
                        or hdr_epoch != grant_epoch_g):
                    all_match = False; break
            if not all_match:
                self._log("CALL_AUTHORIZED 整批身份核对失败，全部拒绝下单（fail-closed）")
                return
            for t in tickets:
                tk = int(t["position_ticket"])
                key = (bid, tk)
                cid_local = self.intents.get(key, "")
                if key in self.call_authorized_seen:
                    self._log(f"CALL_AUTHORIZED ticket={tk} 重复授权，忽略（一次调用权）")
                    continue  # 同一 intent 重复收到授权 → 只允许一次调用
                self.call_authorized_seen.add(key)
                self._tri += 1
                self.orders_placed += 1
                items.append({
                    "position_ticket": tk,
                    "client_intent_id": cid_local,
                    "terminal_request_id": self._tri,   # 模拟 MqlTradeResult.request_id
                    "submit_result": self._tri,          # 模拟 order_ticket
                    "submit_retcode": 0,
                    "deal_count": 1,
                    "call_attempted": 1,
                    "submit_intent_state": 3,
                })
            # GPT三轮：下单状态落 WAL；失败 → UNKNOWN（真实结果不明, 只走 F4, 不重发）
            if not self._wal_persist(bid, "SUBMITTED"):
                self.unknown_recovering = True
                self._log("下单后 WAL 落盘失败 → UNKNOWN（只走 F4 对账）")
            if items:
                self._ack(ACK_RESULT, bid, items)
                self._log(f"orders_placed +{len(items)} total={self.orders_placed}")
            return

        if ct == CMD_CALL_AUTH_REJECTED:
            # GPT三轮 P1-1：拒绝 → 冻结本批, 不自行重试（协议 §8.5）
            self.frozen = True
            self.grant = None
            self.result_rejected = True
            if not self._wal_persist(bid, "REJECTED"):
                self._log("CALL_AUTH_REJECTED 状态 WAL 落盘失败（内存已 FROZEN）")
            self._log("CALL_AUTH_REJECTED，冻结本批, 不自行重试（fail-closed）")
            return

        if ct == CMD_REVOKE:
            self.grant = None
            self._ack(ACK_RECEIVED, bid, [])
            return

        self._ack(ACK_RECEIVED, bid, [])


def run_windows(duration_s: float, verbose: bool):
    """打开 worker 已创建的 Windows 全局映射，轮询命令直到超时。"""
    t0 = time.monotonic()
    backend = None
    while time.monotonic() - t0 < 10:
        try:
            backend = WindowsBackend()
            ch = BatchChannel.__new__(BatchChannel)
            ch.backend = backend
            cmd_size = BatchChannel_names_cmd_size()
            ack_size = BatchChannel_names_ack_size()
            ch.cmd_region = backend.open_mapping(__import__("xc_batch_shm").MAP_CMD_NAME, cmd_size, False)
            ch.ack_region = backend.open_mapping(__import__("xc_batch_shm").MAP_ACK_NAME, ack_size, False)
            ch.event = backend.open_event(__import__("xc_batch_shm").EVENT_BATCH_NAME, False)
            if ch.cmd_region and ch.ack_region and ch.event:
                break
            backend.close()
            backend = None
        except Exception:
            backend = None
        time.sleep(0.05)
    if backend is None:
        print("[SimEA] 无法打开共享内存映射（worker 未创建？）", flush=True)
        return 2

    ea = SimEA(ch, verbose=verbose)
    print("[SimEA] READY, attached to shared memory", flush=True)
    while time.monotonic() - t0 < duration_s:
        ea.poll_once()
        time.sleep(CMD_WAIT_MS / 1000.0)
    backend.close()
    print(f"[SimEA] DONE orders_placed={ea.orders_placed}", flush=True)
    return 0


def BatchChannel_names_cmd_size():
    import ctypes
    from xc_batch_shm import XCBatchHeader, XCBatchTicket, MAX_BATCH_TICKETS
    return ctypes.sizeof(XCBatchHeader) + ctypes.sizeof(XCBatchTicket) * MAX_BATCH_TICKETS


def BatchChannel_names_ack_size():
    import ctypes
    from xc_batch_shm import XCAckHeader, XCAckItem, MAX_BATCH_TICKETS
    return ctypes.sizeof(XCAckHeader) + ctypes.sizeof(XCAckItem) * MAX_BATCH_TICKETS


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration", type=float, default=60)
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()
    return run_windows(args.duration, args.verbose)


if __name__ == "__main__":
    sys.exit(main())
