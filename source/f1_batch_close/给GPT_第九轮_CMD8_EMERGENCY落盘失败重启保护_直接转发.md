# F3 第九轮 · CMD8/EMERGENCY 落盘失败重启保护 + P1-2 证据 — 交 GPT 签字

> 本包自包含：不复述你的意见，直接给实际代码原文、真实运行复现输出、修复 diff、测试结果、commit SHA。
> 按你第八轮补充意见的三件事组织：① P1-2 全链路证据 ② 新 P1 缺口复现与修复 ③ 场景 A/B/C 验收。

---

## 一、P1-2：Worker 全链路无重发（你要的完整调用方证据）

**结论：整个 Worker 命令链路 0 条重投路径。被冻结门禁拒绝的命令永不重发；ACK 丢失即超时 fail-closed。**

### 1.1 `_wait_ack()` 只读、不写命令（f3_link.py 136–166 行，实际原文）

```python
    def _wait_ack(self, ack_type, timeout_s: float = 8.0,
                  min_seq: int = 0) -> dict:
        wanted = set(ack_type) if isinstance(ack_type, (list, tuple, set)) else {ack_type}
        deadline = time.monotonic() + timeout_s
        seen_issues = []
        while time.monotonic() < deadline:
            try:
                ack = self._ar.read()
            except (ChecksumMismatch, TornRead, StaleResult, NotReady) as ex:
                seen_issues.append(type(ex).__name__)
                time.sleep(0.02)
                continue
            if ack is None:
                time.sleep(0.02)
                continue
            self.result.acks.append(ack)
            if ack["ack_type"] not in wanted:
                continue
            if ack.get("batch_id") and ack["batch_id"] != self.batch_id:
                continue
            return ack
        raise LinkTimeout(f"等待 ack_type={wanted} 超时 ({timeout_s}s); "
                          f"issues={set(seen_issues)}; got={[a['ack_type'] for a in self.result.acks]}")
```
—— 只读 ACK 区；异常 `continue` 是"重读"，不是"重发命令"；超时抛 `LinkTimeout`。

### 1.2 六个命令调用方：全部单次 write + 一次 wait，等待集合如下

| 命令 | 发送方法（行号） | 等待集合 | 是否含 ACK_FENCE_REJECT |
|---|---|---|---|
| EXECUTE_BATCH | `send_execute_and_collect_intents` (197) | `{ACK_PERSISTED}` | 否 |
| GRANT | `commit_and_grant` (233) | `{ACK_GRANTED, ACK_CALL_AUTH_REQUEST}` | 否 |
| CALL_AUTH_REQUEST 等待 | `await_call_auth_request` (284) | `{ACK_CALL_AUTH_REQUEST}` | 否 |
| CALL_AUTHORIZED | `authorize_and_get_result` (399) | `{ACK_RESULT}` | 否 |
| CALL_AUTH_REJECTED | `_raise_call_auth_rejected` (385) | 无 wait（单次 write） | 否 |
| EMERGENCY | `emergency` (474) | `{ACK_FENCE_REJECT}` | **是（唯一，作为终态）** |
| REVOKE | `revoke` (481) | 无 wait（单次 write） | 否 |

典型原文（`send_execute_and_collect_intents` 209–211 行）：
```python
        self._cw.write(command_type=CMD_EXECUTE_BATCH, batch_id=self.batch_id,
                       tickets=tickets, lease_version=lv, now_ms=self.clock())
        ack = self._wait_ack(ACK_PERSISTED, timeout_s)
```
（`emergency` 474–479 行，唯一等待拒绝 ACK 作为终态）：
```python
    def emergency(self, timeout_s: float = 8.0) -> dict:
        """围栏升级 + 下发 EMERGENCY_NOTICE，EA 应回 FENCE_REJECT 并冻结。"""
        self.repo.bump_emergency_fence(self.tid)
        self._cw.write(command_type=CMD_EMERGENCY_NOTICE, batch_id=self.batch_id,
                       tickets=[], now_ms=self.clock())
        return self._wait_ack(ACK_FENCE_REJECT, timeout_s)
```

### 1.3 外层编排无重投

- `two_step_authorize`（434 行）：`submit_intents → await_call_auth_request → authorize_on_request`，线性。
- 真机脚本 `f3_link_mt5.py`（151–155 行）、跨进程 `f3_link_crossproc.py`（64–70 行）：线性顺序调用，无循环重投。
- 全仓 `retry/重投/重发` 仅出现在注释与 F1/F4 的只读对账 `recover_*`，无实际命令重发。

### 1.4 对你具体问题的回答

> "EXECUTE_BATCH / GRANT 的等待集合是否包含 ACK_FENCE_REJECT，否则 EA 拒绝并消费序号后 Worker 可能一直超时"

- 不包含（见 1.2 表）。EA 用 `ACK_FENCE_REJECT` 拒绝时，这些命令的 Worker 会 8s 后 `LinkTimeout` → **fail-closed**（不误判成功、不重发）。真机场景 B 实测 `got=[2,3,11,8]` 后超时即此路径，符合安全目标。
- 只有 `emergency()` 把 `ACK_FENCE_REJECT` 当终态等待，语义正确。
- 协议保证被拒命令永不重投 → EA 在拒绝时推进 `g_lastAppliedSeq` 安全。请确认关闭 P1-2。

---

## 二、新 P1：缺口真实复现（真实运行，非静态描述）

构造"干净 GRANTED WAL"（requested=0/authorized=0，无在途，最坏情况），patch `_wal_persist` 使其失败且不残留 tmp，下发 CMD8/EMERGENCY，重启。

**v2.43 修复前实测输出**：
```
[A: 干净 GRANTED + CMD8 落盘失败 → 重启]
  granted head   : WAL2|clean-granted|1|2|2|...        (code=1 = GRANTED)
  wal unchanged  : True, tmp left: False
  restart state  : RESTORED_GRANTED_NO_RESEND
  frozen=False unknown_recov=False
  NEW batch: PERSISTED=True FENCE_REJECT=False   ← 新批次被放行（门禁失效）
[B: 干净 GRANTED + EMERGENCY 落盘失败 → 重启]  同上
[C: PREPARED + EMERGENCY 落盘失败 → 重启]      RESTORED_PREPARED_NO_RESEND
```

根因：`WalPersistAll()` = 写 tmp → 校验 → 原子替换，失败有 5 条路径；FileOpen tmp 失败那条 tmp 不残留、旧 WAL 保持合法 GRANTED，而 CMD8/EMERGENCY 只记日志、不落任何持久冻结事实 → 重启复活旧授权。**你的 P1 判定成立。**

---

## 三、v2.44 最小修复（实际代码原文）

不改 F0/WAL 字段/fast lane v1；不触碰旧 WAL 原字节。机制：CMD8/EMERGENCY 在写 WAL 前先落独立极小文件 `xcat_f3_freeze.marker`；重启时它优先于旧 WAL 快照。

### mq5 新增（define + 两个函数）
```mql5
#define WAL_FREEZE_MARKER "xcat_f3_freeze.marker"

bool WalSetFreezeMarker() {
   if(FileIsExist(WAL_FREEZE_MARKER)) return(true);   // 幂等
   int fh = FileOpen(WAL_FREEZE_MARKER, FILE_WRITE|FILE_TXT|FILE_ANSI);
   if(fh == INVALID_HANDLE) {
      Print("F3LINK: 冻结标记写入失败 err=", GetLastError(),
            " — 冻结事实仅存内存; 依赖 DB fence 兜底（worker 侧不会重新授权）");
      return(false);
   }
   FileWriteString(fh, "F3_FREEZE|persistent freeze marker");
   FileFlush(fh);
   FileClose(fh);
   return(true);
}
bool WalHasFreezeMarker() { return(FileIsExist(WAL_FREEZE_MARKER)); }
```

### CMD8 分支（置 FROZEN 前先落标记）
```mql5
   if(h.command_type == CMD_CALL_AUTH_REJECTED) {
      WalSetFreezeMarker();          // ← 新增：与 WAL 正交的冻结事实
      g_state = "FROZEN";
      g_callAuthRequested = false;
      g_walBatchState = WAL_ST_REJECTED;
      if(!WalPersistAll())
         Print("F3LINK: CALL_AUTH_REJECTED 拒绝状态 WAL 落盘失败（冻结标记已落, 重启仍 FROZEN）");
      WriteAck(ACK_FENCE_REJECT, bid, items, 0);
      g_lastAppliedSeq = h.command_seq;
      return;
   }
```
EMERGENCY 分支同构（同样先 `WalSetFreezeMarker()`）。

### OnInit 重启：标记优先于旧 WAL
```mql5
   bool freezeMarked = WalHasFreezeMarker();
   if(freezeMarked) {
      g_walCorrupt = true;
      Print("F3LINK: 检测到冻结标记 → 无条件 FROZEN+UNKNOWN（忽略旧 WAL 快照, 只人工恢复）");
   }
   int restored = WalRestore();
   if(freezeMarked) {
      g_state = "FROZEN";
      g_recoveryUnknown = true;
      g_callAuthRequested = true;   // 不发 CALL_AUTH_REQUEST
   } else if(g_walCorrupt) { ... }  // 原损坏分支
```

### 修复后实测输出
```
[A/B/C]  restart state : FROZEN_BY_MARKER
         frozen=True unknown_recov=True
         NEW batch: PERSISTED=False FENCE_REJECT=True   ← 新批次被拒
         wal 原字节不变
```

SimEA 同构：`freeze_marker_path` / `_set_freeze_marker` / `_has_freeze_marker`；两分支先落标记；`simulate_restart` 开头标记优先返回 `FROZEN_BY_MARKER`。

---

## 四、验收测试

| 项目 | 结果 |
|---|---|
| `test_f3_freeze_marker.py`（A/B/C + 人工恢复 + 幂等 + 正常路径 + mq5 静态断言） | 7/7 PASS |
| 静态校验 `f3_link_ea_check.py`（新增 O 组 9 项，共 124） | 124/124 PASS |
| 主目录全量 pytest | 216 passed |
| 交付目录全量 pytest | 121 passed |
| MetaEditor 编译 | 0 error / 0 warning，ex5 53150B |
| v2.43 ex5 备份 / v2.44 部署 | 已备份 / 已部署终端（未重载） |
| 场景 C~I / live | 未执行 / 未执行 |

场景 A/B 既有通过结论保留，本轮未重做、未推翻。

---

## 五、请你逐项裁定

1. **P1-2**（§一）：Worker 全链路 0 重投 + 拒绝 ACK 使 Worker 超时 fail-closed + 只有 emergency 等 FENCE_REJECT——是否足以关闭？
2. **新 P1 修复**（§三）：正交冻结标记是否满足场景 A/B/C 全部 6 条验收（不恢复 GRANTED / 不发新请求 / 不接旧 CMD7 / 新批次被拒 / 旧 WAL 原字节保留 / 只人工恢复）？
3. **磁盘完全不可写边界**：此时 WAL 与标记都写不进，依赖 DB 侧 emergency fence + CMD8 裁决（worker 不重新授权）兜底——是否接受？
4. 签字后：重载 v2.44 → 场景 B 复验 → 继续 C~I（仅 dry-run，不做 live）。

**Git commit SHA**：`cfee8a3842c82b8ac77790135f8616547c89d69b`（本地仓库 `liyu4917/XCAT-Cross`，未推送）
