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
    CMD_BATCH_COMPLETE,
    ACK_RECEIVED, ACK_PERSISTED, ACK_GRANTED, ACK_RESULT, ACK_FENCE_REJECT,
    ACK_STALE_REJECT,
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
        # GPT 八轮补充：冻结标记路径——与 WAL 正交的"曾冻结"持久化事实。
        # CMD8/EMERGENCY 落盘冻结时先写它, 重启优先于旧 WAL 的 GRANTED 快照。
        self.freeze_marker_path = (wal_path + ".freeze") if wal_path else None
        # PR-1D：归档完成标记 + .done 归档路径——"已完成并归档"的权威终态证据。
        # 修复"归档成功确认与冻结标记删除之间的状态分裂"：终态优先于 freeze marker。
        self.archive_done_marker_path = (wal_path + ".archive_done") if wal_path else None
        self.archive_path = (wal_path + ".done") if wal_path else None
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

    # ---- GPT三/四/五轮：真实文件级 WAL（临时文件+完整快照校验+原子替换）----
    # 格式与 MQL5 v2.30 **逐字节同构**（GPT五轮 P2-1：Python 测试必须真正覆盖 MQL5 解析路径）：
    #   首行 WAL2|batch|state|expected|count|checksum
    #     state 写入 **整数** 0..5（与 MQL5 WAL_ST_* 一致，不是 "GRANTED" 字符串）；
    #     checksum = FNV-1a 64 位有符号十进制（与 MQL5 WalChecksum/Fnv1a64 同款原语），
    #               覆盖完整快照 head+body。
    #   数据 batch|ticket|identifier|cid|lease|grant_seq|epoch|requested|authorized
    #   所有数字字段用严格规范文本解析（拒绝 1x/空/负数/前导零/溢出/非法字符）。
    # 对外内部 API 仍以字符串 state（"GRANTED" 等）调用，写入前映射为整数；读回映射为字符串，
    # 这样 simulate_restart 与既有断言不变，但**磁盘格式与 MQL5 完全一致**。
    WAL_ST = {"PREPARED": 0, "GRANTED": 1, "FROZEN": 2, "REJECTED": 3,
              "UNKNOWN": 4, "SUBMITTED": 5, "COMPLETED": 6}  # PR-1D: COMPLETED 纳入自校验白名单
    WAL_CODE_ST = {v: k for k, v in WAL_ST.items()}
    WAL_STATES = set(WAL_ST)  # 兼容旧断言

    @staticmethod
    def _wal_checksum(head: str, body: str) -> str:
        """与 MQL5 Fnv1a64 逐字节同构：FNV-1a 64 → 有符号 long → 十进制字符串。"""
        h = 0xCBF29CE484222325
        for b in (head + body).encode("latin-1"):   # 等价 MQL5 (uchar)StringGetCharacter
            h ^= b
            h = (h * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
        if h > 0x7FFFFFFFFFFFFFFF:
            h -= 0x10000000000000000
        return str(h)

    @staticmethod
    def _wal_uint(s: str):
        """严格无符号十进制文本解析（与 MQL5 WalParseUInt 同构）→ int 或 None。"""
        if not s or len(s) > 20:
            return None
        if len(s) > 1 and s[0] == "0":
            return None
        for ch in s:
            if ch < "0" or ch > "9":
                return None
        v = int(s)
        return v if v <= 0xFFFFFFFFFFFFFFFF else None

    @staticmethod
    def _wal_int(s: str):
        """严格有符号十进制文本解析（与 MQL5 WalParseInt 同构）→ int 或 None。"""
        if not s or len(s) > 20:
            return None
        neg = s[0] == "-"
        digits = s[1:] if neg else s
        if not digits or (len(digits) > 1 and digits[0] == "0"):
            return None
        for ch in digits:
            if ch < "0" or ch > "9":
                return None
        v = int(digits)
        if v > (1 << 63):
            return None
        return -v if neg else v

    def _has_freeze_marker(self) -> bool:
        import os
        return bool(self.freeze_marker_path and os.path.exists(self.freeze_marker_path))

    # ---- PR-1D/PR-1E：归档完成终态（与 MQL5 WalArchiveFinalized/WalSetDoneMarker 同构）----
    DONE_PREFIX = "F3_ARCHIVE_DONE|"
    FREEZE_PREFIX = "F3_FREEZE|"

    def _read_marker_batch(self, path: str, prefix: str) -> str:
        """从 marker 文件读取绑定的 batch_id（取 prefix 之后到 '|' 的字段）。
        无文件/格式不符/batch 过短 → ""（旧格式一律不采信, 保守）。"""
        import os
        if not path or not os.path.exists(path):
            return ""
        try:
            with open(path, "r", encoding="latin-1") as f:
                first = f.readline().strip()
        except Exception:
            return ""
        if not first.startswith(prefix):
            return ""
        rest = first[len(prefix):]
        batch = rest.split("|", 1)[0]
        return batch if len(batch) >= 8 else ""

    def archive_path_for(self, batch_id: str) -> str:
        """PR-1E：按 batch 唯一命名的归档路径——每批一份, 绝不覆盖旧批次证据。"""
        if not self.wal_path:
            return ""
        return self.wal_path + "." + batch_id + ".done"

    def _set_freeze_marker(self) -> bool:
        """PR-1E：冻结标记绑定当前批次（"F3_FREEZE|<batch>|reason"）。
        已存在且不同 batch（新冻结事实）→ 覆盖; 同 batch → 幂等。"""
        import os
        if not self.freeze_marker_path:
            return True
        want = self._wal_batch_id_for_archive()
        if os.path.exists(self.freeze_marker_path):
            if self._read_marker_batch(self.freeze_marker_path, self.FREEZE_PREFIX) == want and want:
                return True
        try:
            with open(self.freeze_marker_path, "w", encoding="latin-1", newline="\n") as f:
                f.write(f"{self.FREEZE_PREFIX}{want}|persistent freeze marker\n")
                f.flush()
                os.fsync(f.fileno())
            return True
        except Exception:
            return False

    def _set_archive_done_marker(self, batch_id: str) -> bool:
        """落归档完成标记, 内容绑定 batch（"F3_ARCHIVE_DONE|<batch>"）。幂等（同 batch）。"""
        import os
        if not self.archive_done_marker_path:
            return True
        if self._read_marker_batch(self.archive_done_marker_path, self.DONE_PREFIX) == batch_id \
                and batch_id:
            return True
        try:
            with open(self.archive_done_marker_path, "w", encoding="latin-1", newline="\n") as f:
                f.write(f"{self.DONE_PREFIX}{batch_id}\n")
                f.flush()
                os.fsync(f.fileno())
            return True
        except Exception:
            return False

    def _clear_stale_after_archive(self, done_batch: str = ""):
        """幂等补清归档后残留——冻结标记只清"同批"的, 绝不因旧批次终态清掉当前批次冻结。"""
        import os
        if self.wal_path and os.path.exists(self.wal_path + ".tmp"):
            try: os.remove(self.wal_path + ".tmp")
            except Exception: pass
        if self._has_freeze_marker():
            fz = self._read_marker_batch(self.freeze_marker_path, self.FREEZE_PREFIX)
            if done_batch and fz == done_batch:
                try: os.remove(self.freeze_marker_path)
                except Exception: pass

    def _wal_batch_id_for_archive(self) -> str:
        """返回当前 WAL/.done/内存镜像里记录的批次号, 供 CMD_BATCH_COMPLETE 严格校验。
        优先级：内存镜像 → 正式 WAL 头 → .done 归档头。都无则空串（拒绝收口）。"""
        import os
        # 内存镜像（当前活动批次）
        batches = {k[0] for k in self.intent_identity}
        if len(batches) == 1:
            return next(iter(batches))
        # 文件头：WAL2|batch|state|...
        for path in ([self.wal_path, self.archive_path] if self.wal_path else []):
            if path and os.path.exists(path):
                try:
                    with open(path, "r", encoding="latin-1") as f:
                        head = f.readline().strip()
                    hf = head.split("|")
                    if len(hf) >= 2 and hf[0] == "WAL2":
                        return hf[1]
                except Exception:
                    pass
        return ""

    def _wal_archive_finalized(self, batch_id: str) -> bool:
        """PR-1E 归档终态三方一致才成立（与 MQL5 WalArchiveFinalized 同构）：
        ① done marker 的 batch == batch_id
        ② 按 batch 归档文件存在且通过校验(state=COMPLETED)
        ③ 归档快照首行 batch == batch_id（防 marker 与归档张冠李戴）
        """
        import os
        if not (self.archive_done_marker_path and len(batch_id) >= 8):
            return False
        if self._read_marker_batch(self.archive_done_marker_path, self.DONE_PREFIX) != batch_id:
            return False
        target = self.archive_path_for(batch_id)
        if not target or not os.path.exists(target):
            return False
        parsed = self._wal_validate(target, batch_id)
        if parsed is None:
            return False
        state, _rows = parsed
        return state == "COMPLETED"

    def _wal_archive_completed(self, batch_id: str, *, crash_after_move: bool = False) -> bool:
        """F4 核销完成后的受控收口（幂等），与 MQL5 WalArchiveCompleted 同构。
        PR-1E：归档按 batch 唯一命名, 不删除旧批次证据。
        crash_after_move=True 用于故障注入：模拟"归档成功但删 marker 前崩溃"。
        """
        import os
        if not self.wal_path:
            return True  # 纯内存模式：视为完成
        dst = self.archive_path_for(batch_id)
        # 0) 幂等：本批终态已成立 → 只补清同批残留
        if self._wal_archive_finalized(batch_id):
            self.archive_path = dst
            self._clear_stale_after_archive(batch_id)
            return True
        # 1) 写 COMPLETED 快照
        if not self._wal_persist(batch_id, "COMPLETED"):
            return False
        # 2) 归档：按 batch 唯一命名。若目标已存在且合法 → 幂等跳过; 绝不删除其他批次归档。
        try:
            if os.path.exists(dst):
                parsed_existing = self._wal_validate(dst, batch_id)
                # 与 MQL5 WalArchiveIsCompletedForBatch 同构：
                # checksum/格式合法仍不够，旧归档必须确实是同批 COMPLETED。
                if parsed_existing is None or parsed_existing[0] != "COMPLETED":
                    return False
            else:
                if not os.path.exists(self.wal_path):
                    return False
                os.replace(self.wal_path, dst)
            self.archive_path = dst   # 兼容旧测试: archive_path 指向最近一次归档
        except Exception:
            return False
        # 3) 故障注入：归档成功后、落 done marker 前崩溃
        if crash_after_move:
            return False
        # 4) 落绑定 batch 的 done marker（终态权威证据）——必须在清 marker 之前
        if not self._set_archive_done_marker(batch_id):
            return False
        # 5) 幂等补清同批残留
        self._clear_stale_after_archive(batch_id)
        return True

    def _wal_persist(self, batch_id: str, state: str):
        """把该批次的逐票身份+状态写入文件 WAL（模拟 MQL5 WalPersistAll 的原子快照）。
        GPT五轮：整数 state + FNV checksum，磁盘格式与 MQL5 逐字节同构。
        写 tmp→fsync→回读整体校验→os.replace 原子替换；返回 True=落盘成功。"""
        if not self.wal_path:
            return True  # 纯内存模式：视为成功
        import os
        if state not in self.WAL_ST:
            return False
        code = self.WAL_ST[state]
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
        head = f"WAL2|{batch_id}|{code}|{len(rows)}|{len(rows)}|"
        checksum = self._wal_checksum(head, body)
        snapshot = head + checksum + "\n" + body
        tmp = self.wal_path + ".tmp"
        try:
            with open(tmp, "w", encoding="latin-1", newline="\n") as f:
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

    @staticmethod
    def _wal_validate_record(line: str, batch_id: str):
        """GPT六轮 P2：与 MQL5 WalValidateRecord 同构的单行严格校验。
        空行/短行/字段数≠9/非法数字/混批 → None（整批拒绝，不跳过不修补）。
        合法 → 返回字段数组 f[]。"""
        if not line:
            return None
        f = line.split("|")
        if len(f) != 9 or f[0] != batch_id:
            return None
        cid = f[3]
        if not cid or len(cid) < 8:
            return None
        nums = []
        for idx in (1, 2, 4, 5, 6, 7, 8):
            v = SimEA._wal_uint(f[idx])
            if v is None:
                return None
            nums.append(v)
        tk, ident, lease, gseq, epoch, req, aut = nums
        if tk == 0 or ident == 0 or req not in (0, 1) or aut not in (0, 1):
            return None
        return f

    def _wal_validate(self, path: str, batch_id: str):
        """校验一个 WAL 文件（与 MQL5 WalValidateFile 同构）。
        返回 (state_str, rows) 或 None（任意头部/字段异常 → 整批拒绝）。"""
        import os
        if not os.path.exists(path):
            return None
        try:
            with open(path, "r", encoding="latin-1") as f:
                lines = f.read().splitlines()
            if not lines:
                return None
            hf = lines[0].split("|")
            if len(hf) != 6 or hf[0] != "WAL2" or hf[1] != batch_id:
                return None
            # GPT五轮 P1-2：所有数字字段严格解析原始文本
            code = self._wal_uint(hf[2])
            expected = self._wal_uint(hf[3]); declared = self._wal_uint(hf[4])
            checksum = self._wal_int(hf[5])
            if code is None or code not in self.WAL_CODE_ST:   # state 整数白名单
                return None
            if expected is None or declared is None or expected > 64 or declared != expected:
                return None
            if len(lines) - 1 != expected:
                return None
            state = self.WAL_CODE_ST[code]
            body = "".join(line + "\n" for line in lines[1:])
            head = f"WAL2|{hf[1]}|{hf[2]}|{hf[3]}|{hf[4]}|"  # 原始文本重组，不重新格式化
            if int(self._wal_checksum(head, body)) != checksum:   # 覆盖完整快照
                return None
            rows = []
            seen = set()
            for line in lines[1:]:
                # GPT六轮 P2：每条实际读取的数据行都走与 MQL5 同构的显式单行校验。
                # 空行/短行/字段数≠9/非法数字/混批 → 整批拒绝，绝不跳过或修补。
                fl = self._wal_validate_record(line, batch_id)
                if fl is None:
                    return None
                cid = fl[3]
                tk = int(fl[1]); ident = int(fl[2])
                lease = int(fl[4]); gseq = int(fl[5]); epoch = int(fl[6])
                req = int(fl[7]); aut = int(fl[8])
                if tk in seen:                                 # 数值判重
                    return None
                seen.add(tk)
                rows.append({
                    "ticket": tk, "identifier": ident, "cid": cid,
                    "lease": lease, "grant_seq": gseq, "epoch": epoch,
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
        # PR-1D【状态分裂修复】：归档终态优先于冻结标记。
        # done marker + 合法 .done 并存 = 本批已完成归档的真终态；即使 freeze marker
        # 因"归档成功→删 marker 失败/崩溃"窗口残留, 也必须判已完成→IDLE 并幂等补清。
        # PR-1E：终态判定已按 batch 绑定（done marker.batch == batch_id == 归档首行 batch）。
        # 若 freeze marker 属于另一批次, _wal_archive_finalized(batch_id) 不会因旧批次终态命中;
        # 且 _clear_stale_after_archive(batch_id) 只清同批残留, 绝不误清新批次的冻结事实。
        if self._wal_archive_finalized(batch_id):
            self.intent_identity.clear()
            self.intents.clear()
            self.auth_requests_sent.clear()
            self.call_authorized_seen.clear()
            self._clear_stale_after_archive(batch_id)
            self.frozen = False
            self.unknown_recovering = False
            self.poll_once_pending = False
            self._log(f"归档完成终态 batch={batch_id} → IDLE（只清同批残留, 不误清新批次冻结）")
            return "RESTORED_COMPLETED_IDLE"
        # GPT 八轮补充：冻结标记优先于旧 WAL 快照——CMD8/EMERGENCY 曾落标记且未人工
        # 清除时, 无条件 FROZEN+UNKNOWN, 不采信旧 GRANTED/PREPARED（防止冻结事实丢失）。
        if self._has_freeze_marker():
            self.intent_identity.clear()
            self.intents.clear()
            self.auth_requests_sent.clear()
            self.call_authorized_seen.clear()
            self.unknown_recovering = True
            self.frozen = True
            self._log("冻结标记生效 → 无条件 FROZEN+UNKNOWN（忽略旧 WAL 快照）")
            return "FROZEN_BY_MARKER"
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

        # PR-1D：CMD_BATCH_COMPLETE——F4 已证明全平后的唯一解冻收口入口。
        # 与 MQL5 同构：必须在 frozen/unknown 门禁之前处理（否则旧 SUBMITTED 冻结永无法自动收口）。
        # 严格 batch 校验、幂等、不下单；归档成功才 ACK_RECEIVED, 失败回 FENCE_REJECT。
        if ct == CMD_BATCH_COMPLETE:
            if bid != self._wal_batch_id_for_archive():
                self._ack(ACK_STALE_REJECT, bid, [])
                self._log(f"CMD_BATCH_COMPLETE 拒绝 batch={bid} 与 WAL/归档批次不一致（或无 WAL）")
                return
            if self._wal_archive_completed(bid):
                self._ack(ACK_RECEIVED, bid, [])
                self.frozen = False
                self.unknown_recovering = False
                self._log(f"CMD_BATCH_COMPLETE batch={bid} → WAL 已归档、done marker 已落、EA 回 IDLE")
            else:
                self._ack(ACK_FENCE_REJECT, bid, [])
                self._log(f"CMD_BATCH_COMPLETE batch={bid} 归档失败 → 未解除（fail-closed）")
            return

        # GPT 八轮 P1-1：持久化冻结门禁, 与 MQL5 FrozenGateReject 同构。
        # FROZEN/WAL 损坏 或 重启后未完成对账的 UNKNOWN(unknown_recovering) 都是持久化
        # 安全边界：一旦命中, 任何会重建批次/覆盖 WAL/重置状态的命令一律在最早入口拒绝。
        # 只回 ACK_FENCE_REJECT 让 worker fail-closed, 绝不写 WAL、不清现场、不重置状态。
        # 关键: unknown_recovering 只在异常路径置起(WAL 落盘失败 / 重启 SUBMITTED/在途/
        #       已授权), 正常完成批次后恒为 False, 故纳入门禁不误伤正常多批次流程。
        #       此前"正常下单后置 true"的描述为错误, 本轮据实纠正。
        #       CMD7 分支的 UNKNOWN 门禁只挡下单; 本门禁补上"禁止新批次覆盖未对账 WAL"。
        if self.frozen or self.unknown_recovering:
            self._ack(ACK_FENCE_REJECT, bid, [])
            self._log("XCAT F3: EXECUTE_BATCH/command rejected: WAL/EA is FROZEN (unknown=%s) — 保护故障现场, 不覆盖损坏 WAL" % self.unknown_recovering)
            return

        if ct == CMD_EMERGENCY_NOTICE:
            # GPT三轮 P0-3：急停只冻结执行, 不清在途请求标记、不清 UNKNOWN。
            # GPT 八轮补充：先落冻结标记（与 WAL 正交）——即使随后落盘失败, 重启仍 FROZEN。
            self._set_freeze_marker()
            self.frozen = True
            self.grant = None
            self.grant_lease.clear()
            # 关键: 不清 auth_requests_sent / call_authorized_seen / unknown_recovering
            if not self._wal_persist(bid, "FROZEN"):
                self._log("EMERGENCY WAL 落盘失败（冻结标记已落, 重启仍 FROZEN）")
            self._ack(ACK_FENCE_REJECT, bid, [])
            self._log("FROZEN, in-flight markers PRESERVED (只冻结执行, 保留在途/UNKNOWN 到 F4)")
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
            # GPT 八轮补充：先落冻结标记（与 WAL 正交）——即使随后落盘失败, 重启仍 FROZEN。
            self._set_freeze_marker()
            self.frozen = True
            self.grant = None
            self.result_rejected = True
            if not self._wal_persist(bid, "REJECTED"):
                self._log("CALL_AUTH_REJECTED 状态 WAL 落盘失败（冻结标记已落, 重启仍 FROZEN）")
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
