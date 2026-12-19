# F3 实际源代码原文（v2.43）— 供逐行核查

> 说明：以下全部为**源文件逐字原文**，未做任何删改、摘要或转述。每段标题标注的是实际源文件中的真实行号（v2.43）。
> 源文件：`XCAT_F3_LinkExecutor.mq5`（MQL5 端）、`f3_link.py`（Worker 端）。
> 对应你的两项核查要求：
> - 核查一（命令入口/门禁/序号/三个 CMD 分支）→ 第 1、2、3、4、5、6、8、9、10、11 段（mq5）+ 第 14、15、17 段（worker）。
> - 核查二（g_recoveryUnknown 全部赋值 / EXECUTE_BATCH 的 WAL 初始化 / CMD7 完整授权门禁 / Worker 对 ACK_FENCE_REJECT 的处理）→ 第 2、6、7、8、12 段（mq5）+ 第 13、14、15、16、17、18 段（worker）。
> 行号即实际文件行号，可直接与文件比对。

---

## 段 1 — mq5 command_type / ack_type 常量定义（源文件第 77–97 行）

```mql5
// command_type
#define CMD_EXECUTE_BATCH       1
#define CMD_REVOKE              2
#define CMD_GRANT               3
#define CMD_QUERY               4
#define CMD_EMERGENCY_NOTICE    5
#define CMD_MARK_CALL_ATTEMPTED 6
#define CMD_CALL_AUTHORIZED     7   // F3 协议增补：worker 在收到 EA 请求且 DB 授权事务提交后下发
#define CMD_CALL_AUTH_REJECTED  8   // F3 协议增补：DB 裁决拒绝，EA 不下单

// ack_type
#define ACK_RECEIVED             1
#define ACK_PERSISTED            2
#define ACK_GRANTED              3
#define ACK_RESULT               4
#define ACK_STALE_REJECT         5
#define ACK_SUBMIT_INTENT_GRANTED 6
#define ACK_SUBMIT_INTENT_REJECT  7
#define ACK_FENCE_REJECT         8
#define ACK_CALL_ATTEMPT_GRANTED 9
#define ACK_CALL_ATTEMPT_REJECT  10
```

## 段 2 — mq5 两个关键状态变量声明（源文件第 196、228 行）

```mql5
long   g_lastAppliedSeq = -1;      // §7.4 旧命令拒绝: command_seq <= last_applied_seq 不执行
bool   g_recoveryUnknown = false; // 重启后状态不明 → 只核对、不重发、不重授权
```

## 段 3 — mq5 PreflightBatch 的 UNKNOWN 门禁（源文件第 675–685 行）

```mql5
// GPT P1-1：整批执行前预检。逐票确认持仓存在(非 dry-run)、magic 匹配、真实 identifier 与
// GRANT 落盘身份一致、本地 intent 完整。任一失败 → 整批不发请求（fail-closed）。
bool PreflightBatch() {
   if(g_state == "FROZEN" || g_recoveryUnknown) return(false);
   if(g_intentCount <= 0) return(false);
   for(int i = 0; i < g_intentCount; i++) {
      ulong tk = g_intentTickets[i];
      if(StringLen(g_intentIds[i]) < 8) return(false);        // 无持久化 intent
      if(g_intentGrantSeqs[i] == 0) return(false);             // 未随 GRANT 落定
      if(InpDryRun) continue;                                  // dry-run 占位票据无真实仓，跳过仓位检查
      if(!PositionSelectByTicket(tk)) return(false);           // 执行前持仓仍存在
```

## 段 4 — mq5 统一冻结门禁 FrozenGateReject 完整函数（源文件第 801–830 行）

```mql5
//+------------------------------------------------------------------+
//| GPT 第七轮 P0（用户裁决 2026-12-12）：持久化冻结门禁                 |
//| FROZEN/WAL 损坏是"持久化安全边界", 不是单纯下单开关：               |
//|  - 一旦 g_walCorrupt 或 g_state==FROZEN, 故障现场(WAL 原字节)必须保护；|
//|  - 禁止接受新批次(EXECUTE_BATCH)、禁止重建/覆盖/初始化 WAL、         |
//|    禁止删除清理现场文件、禁止 REVOKE 把 FROZEN 重置为 IDLE/GRANTED；  |
//|  - 只有显式人工恢复流程(operator 清现场并重启)才能解除,              |
//|    EA 内部不存在任何自动清除/覆盖损坏 WAL 的入口。                    |
//| GPT 八轮 P1-1：门禁同时覆盖"重启后未完成对账的 UNKNOWN"——g_recoveryUnknown|
//|   true 只在异常路径置起(下单后 WAL 落盘失败 / 重启 SUBMITTED/在途/已授权),|
//|   正常完成批次后恒为 false, 故纳入门禁不会误伤正常多批次流程。        |
//|   此前"正常下单后置 true"的注释为错误描述, 本轮据实纠正。            |
//|   CMD7 分支(941行)的 UNKNOWN 门禁只挡下单; 本门禁补上"禁止新批次覆盖  |
//|   未对账 UNKNOWN WAL"这一层——二者职责分离, 缺一不可。                |
//| 返回 true = 已被门禁拒绝(调用方须立即 return, 不得触碰 WAL/状态)。    |
//+------------------------------------------------------------------+
bool FrozenGateReject(XCBatchHeader &h, int count) {
   if(!g_walCorrupt && g_state != "FROZEN" && !g_recoveryUnknown) return(false);
   string bid = ArrToStr(h.batch_id, BATCH_ID_BYTES);
   XCAckItem gateItems[]; ArrayResize(gateItems, count);
   for(int z = 0; z < count; z++) ZeroMemory(gateItems[z]);
   // 只回执 ACK_FENCE_REJECT：让 worker 明确 fail-closed, 不静默超时。
   // 绝不写 WAL、绝不重置 g_recoveryUnknown/g_state/g_batchId、绝不删 TMP。
   WriteAck(ACK_FENCE_REJECT, bid, gateItems, 0);
   g_lastAppliedSeq = h.command_seq;
   Print("XCAT F3: EXECUTE_BATCH/command rejected: WAL/EA is FROZEN/UNKNOWN (type=",
         (int)h.command_type, ", batch=", bid, ", walCorrupt=", g_walCorrupt,
         ", unknown=", g_recoveryUnknown, ") — 保护故障现场, 不覆盖损坏/未对账 WAL");
   return(true);
}
```

## 段 5 — mq5 HandleCommand 最早入口：stale 检查 + 统一门禁 + items 初始化（源文件第 832–849 行）

```mql5
//+------------------------------------------------------------------+
//| 命令处理（三阶段 EA 侧状态机, 不下单）                              |
//+------------------------------------------------------------------+
void HandleCommand(XCBatchHeader &h, XCBatchTicket &tickets[], int count) {
   // §7.4: 旧命令拒绝（可重发 ACK, 但不重复执行）
   if(h.command_seq <= g_lastAppliedSeq) {
      Print("F3: stale command_seq=", (long)h.command_seq, " <= last=", (long)g_lastAppliedSeq, ", skip");
      return;
   }

   // GPT 七轮 P0：最早入口统一冻结门禁——必须在任何 WAL 创建/截断/覆盖/初始化之前。
   // 覆盖 EXECUTE_BATCH / GRANT / REVOKE / CALL_AUTHORIZED / EMERGENCY / 等所有命令。
   if(FrozenGateReject(h, count)) return;

   XCAckItem items[]; ArrayResize(items, count);
   // 防御：ArrayResize 不保证清零，任何分支（含 dry-run 占位票据 / skip）写出前必须确定值
   for(int z = 0; z < count; z++) ZeroMemory(items[z]);
   string bid = ArrToStr(h.batch_id, BATCH_ID_BYTES);
```

## 段 6 — mq5 EXECUTE_BATCH 完整分支：WAL 初始化路径 + 逐字清 g_recoveryUnknown（源文件第 851–903 行）

```mql5
   if(h.command_type == CMD_EXECUTE_BATCH) {
      // 阶段①：命令持久化 + 生成每 ticket 的 client_intent_id（P0-A1: EA 生成 UUID）
      // GPT P0-2：生成后立即写本地 WAL（FileFlush 落盘），重启按原 cid 恢复。
      ArrayResize(g_intentIds, 0);
      ArrayResize(g_intentTickets, 0);
      ArrayResize(g_intentIdentifiers, 0);
      ArrayResize(g_intentLeases, 0);
      ArrayResize(g_intentGrantSeqs, 0);
      ArrayResize(g_intentEpochs, 0);
      ArrayResize(g_intentRequested, 0);
      ArrayResize(g_intentAuthorized, 0);
      g_intentCount = 0;
      g_walBatchId = bid;
      g_recoveryUnknown = false;
      for(int i = 0; i < count; i++) {
         ZeroMemory(items[i]);
         string cid = GenClientIntentId((long)tickets[i].position_ticket);
         items[i].position_ticket     = tickets[i].position_ticket;
         items[i].position_identifier = tickets[i].position_identifier;
         items[i].lease_version       = h.lease_version;
         StrToArr(items[i].client_intent_id, BATCH_ID_BYTES, cid);
         ArrayResize(g_intentIds, g_intentCount+1);
         ArrayResize(g_intentTickets, g_intentCount+1);
         ArrayResize(g_intentIdentifiers, g_intentCount+1);
         ArrayResize(g_intentLeases, g_intentCount+1);
         ArrayResize(g_intentGrantSeqs, g_intentCount+1);
         ArrayResize(g_intentEpochs, g_intentCount+1);
         ArrayResize(g_intentRequested, g_intentCount+1);
         ArrayResize(g_intentAuthorized, g_intentCount+1);
         g_intentIds[g_intentCount]         = cid;
         g_intentTickets[g_intentCount]     = tickets[i].position_ticket;
         g_intentIdentifiers[g_intentCount] = tickets[i].position_identifier;  // 真实 identifier
         g_intentLeases[g_intentCount]      = h.lease_version;
         g_intentGrantSeqs[g_intentCount]   = 0;
         g_intentEpochs[g_intentCount]      = 0;
         g_intentRequested[g_intentCount]   = false;
         g_intentAuthorized[g_intentCount]  = false;
         g_intentCount++;
      }
      // GPT三轮：所有 WAL 写入必须检查返回值；落盘失败 fail-closed, 不回 PERSISTED、不推进 seq。
      g_batchId = bid;
      g_walBatchState = WAL_ST_PREPARED;
      g_walExpectedCount = count;
      if(!WalPersistAll()) {
         WriteAck(ACK_FENCE_REJECT, bid, items, 0);
         Print("F3LINK: EXECUTE_BATCH WAL 落盘失败, 拒绝 ACK_PERSISTED（fail-closed）");
         return;
      }
      WriteAck(ACK_PERSISTED, bid, items, count);
      g_lastAppliedSeq = h.command_seq;
      g_state = "PREPARED";
      g_leaseVersion = h.lease_version;
      Print("F3: EXECUTE_BATCH -> ACK_PERSISTED, batch=", bid, " tickets=", count, " (WAL 已落盘)");
```

## 段 7 — mq5 CMD7 CALL_AUTHORIZED 完整授权门禁（源文件第 943–1016 行）

```mql5
   if(h.command_type == CMD_CALL_AUTHORIZED) {
      // GPT三轮 P0-4：UNKNOWN 硬门禁——重启后状态不明，任何旧 CMD7 都不得触发下单。
      // UNKNOWN 只能走 F4 对账，不能靠"重新收到旧授权帧"恢复执行。
      if(g_recoveryUnknown || g_walCorrupt) {
         WriteAck(ACK_FENCE_REJECT, bid, items, 0);
         g_lastAppliedSeq = h.command_seq;
         Print("F3LINK: CMD7 被 UNKNOWN/WAL损坏 硬门禁拒绝, 零下单（只走F4对账）");
         return;
      }
      // 阶段⑥：只有收到本命令（worker 收到 EA 临界点请求且 DB 授权事务已提交）才允许下单
      if(g_state == "FROZEN" || g_grantSeq == 0) {
         WriteAck(ACK_FENCE_REJECT, bid, items, 0);
         g_lastAppliedSeq = h.command_seq;
         Print("F3LINK: CALL_AUTHORIZED 在无 GRANT/FROZEN 状态被拒, 不下单");
         return;
      }
      // GPT 方案 C 铁律：必须先由 EA 在临界点发过请求（调用权由 EA 触发，不由 worker 提前消耗）
      if(!g_callAuthRequested || bid != g_batchId) {
         WriteAck(ACK_FENCE_REJECT, bid, items, 0);
         g_lastAppliedSeq = h.command_seq;
         Print("F3LINK: CALL_AUTHORIZED 但本 EA 未发过 CALL_AUTH_REQUEST 或 batch 不符, 拒绝");
         return;
      }
      // 逐条核验授权 header 的绑定字段与本地 GRANT 快照一致（防旧授权/旧 epoch/旧 grant_seq）
      if(h.grant_seq != g_criticalGrantSeq || h.emergency_epoch != g_criticalEpoch
         || h.lease_version != g_criticalLease) {
         WriteAck(ACK_FENCE_REJECT, bid, items, 0);
         g_lastAppliedSeq = h.command_seq;
         Print("F3LINK: CALL_AUTHORIZED 绑定字段(grant_seq/epoch/lease)与本地快照不符, 拒绝");
         return;
      }
      // GPT三轮 P1-2：执行前验证票数、唯一 ticket、完整集合——必须与本地 WAL 一一对应。
      // 缺票/重复票/额外票都整批拒绝，杜绝"部分批次执行"。
      if(count != g_intentCount) {
         WriteAck(ACK_FENCE_REJECT, bid, items, 0);
         g_lastAppliedSeq = h.command_seq;
         Print("F3LINK: CMD7 票数不符 count=",count," expected=",g_intentCount,", 整批拒绝");
         return;
      }
      bool setOk = true;
      for(int i = 0; i < count; i++) {
         for(int j = i + 1; j < count; j++)
            if(tickets[i].position_ticket == tickets[j].position_ticket) { setOk = false; break; }
         if(!setOk) break;
         if(FindIntentIndex(tickets[i].position_ticket) < 0) { setOk = false; break; }
      }
      if(!setOk) {
         WriteAck(ACK_FENCE_REJECT, bid, items, 0);
         g_lastAppliedSeq = h.command_seq;
         Print("F3LINK: CMD7 ticket 重复/缺失/额外, 整批拒绝（fail-closed）");
         return;
      }
      // GPT P0-3：逐票核对授权帧 f3_* 字段与本地持久化 WAL 完全一致，
      // 任何一张不匹配 → 整批拒绝（fail-closed），不做半批次下单。
      bool allMatch = true;
      for(int i = 0; i < count; i++) {
         int k = FindIntentIndex(tickets[i].position_ticket);
         if(k < 0) { allMatch = false; break; }
         if(StringLen(g_intentIds[k]) < 8) { allMatch = false; break; }
         if(tickets[i].position_identifier != g_intentIdentifiers[k]
            || tickets[i].f3_grant_seq != g_intentGrantSeqs[k]
            || tickets[i].f3_lease_version != g_intentLeases[k]
            || tickets[i].f3_emergency_epoch != g_intentEpochs[k]
            || ArrToStr(tickets[i].f3_client_intent_id, BATCH_ID_BYTES) != g_intentIds[k]) {
            allMatch = false; break;
         }
      }
      if(!allMatch) {
         WriteAck(ACK_FENCE_REJECT, bid, items, 0);
         g_lastAppliedSeq = h.command_seq;
         Print("F3LINK: CALL_AUTHORIZED 逐票身份核对失败, 整批拒绝（fail-closed）");
         return;
      }
```

## 段 8 — mq5 CALL_AUTHORIZED 下单后 WAL 落盘失败置 UNKNOWN（源文件第 1101–1116 行）

```mql5
      g_pendingBatch = bid;
      g_pendingSeq = h.command_seq;
      g_deadlineTick = GetTickCount() + InpMaxWaitMs;
      g_state = "SUBMITTED";
      // GPT三轮：下单已完成, 若此 WAL 落盘失败 → 进入 UNKNOWN（真实结果不明, 只走 F4 对账, 绝不重发）
      g_walBatchState = WAL_ST_SUBMITTED;
      if(!WalPersistAll()) {
         g_recoveryUnknown = true;
         Print("F3LINK: 下单后 WAL 落盘失败 → UNKNOWN（只走 F4 对账, 绝不重发/重下单）");
      }
      WriteAck(ACK_RESULT, bid, items, count);
      g_lastAppliedSeq = h.command_seq;
      Print("F3LINK: CALL_AUTHORIZED -> OrderSendAsync sent=",sent,"/",count,
            " dry=",InpDryRun," batch=",bid);
      return;
   }
```

## 段 9 — mq5 CMD_CALL_AUTH_REJECTED 完整分支（源文件第 1118–1130 行）

```mql5
   if(h.command_type == CMD_CALL_AUTH_REJECTED) {
      // GPT三轮 P1-1：DB 裁决拒绝 → 冻结本批 + 持久化拒绝状态, EA 不得自行重试。
      // 协议 §8.5: 只有 worker 重新裁决(新批次/新的显式授权)才允许恢复。
      g_state = "FROZEN";
      g_callAuthRequested = false;
      g_walBatchState = WAL_ST_REJECTED;
      if(!WalPersistAll())
         Print("F3LINK: CALL_AUTH_REJECTED 拒绝状态 WAL 落盘失败（内存已 FROZEN, 不重试）");
      WriteAck(ACK_FENCE_REJECT, bid, items, 0);
      g_lastAppliedSeq = h.command_seq;
      Print("F3LINK: CALL_AUTH_REJECTED, 冻结本批, 不自行重试");
      return;
   }
```

## 段 10 — mq5 CMD_EMERGENCY_NOTICE 完整分支（源文件第 1132–1148 行）

```mql5
   if(h.command_type == CMD_EMERGENCY_NOTICE) {
      // GPT三轮 P0-3：急停只冻结执行权限, 不得删除/清空已消耗调用权的历史。
      // 已在途的票据保持 requested=true 与 UNKNOWN, 直到 F4 对账完成。
      // 清 requested / 清 UNKNOWN 会让 EA 重启后误判为 GRANTED 重新开放请求入口,
      // 违反 F0"已消耗调用权不得重新授权"。
      g_state = "FROZEN";
      g_grantSeq = 0;              // 执行权限失效（不得再授权）
      g_callAuthRequested = false; // 不再发新请求
      g_walBatchState = WAL_ST_FROZEN;
      // 关键: 不清 g_intentRequested[], 不清 g_recoveryUnknown —— 保留在途身份和对账标记。
      if(!WalPersistAll())
         Print("F3LINK: EMERGENCY 状态 WAL 落盘失败（内存已 FROZEN, 在途标记保留）");
      WriteAck(ACK_FENCE_REJECT, bid, items, 0);
      g_lastAppliedSeq = h.command_seq;
      Print("F3: EMERGENCY_NOTICE -> FROZEN（在途标记/UNKNOWN 保留, 只冻结执行）");
      return;
   }
```

## 段 11 — mq5 CMD_REVOKE 完整分支 + HandleCommand 尾部其他命令（源文件第 1150–1163 行）

```mql5
   if(h.command_type == CMD_REVOKE) {
      // GPT 七轮 P0：FROZEN 下本分支不可达——HandleCommand 顶部 FrozenGateReject
      // 已在任何状态重置之前无条件 return。REVOKE 不得把 FROZEN 解锁为 IDLE。
      g_state = "IDLE";
      WriteAck(ACK_RECEIVED, bid, items, 0);
      g_lastAppliedSeq = h.command_seq;
      Print("F3: REVOKE -> IDLE");
      return;
   }

   // 其他命令（QUERY / MARK_CALL_ATTEMPTED 走管道, 不在共享内存处理）
   WriteAck(ACK_RECEIVED, bid, items, 0);
   g_lastAppliedSeq = h.command_seq;
}
```

## 段 12 — mq5 OnInit 重启恢复：g_recoveryUnknown 另外三处置 true（源文件第 1223–1269 行）

```mql5
   // GPT P0-2：EA 重启先恢复本地 WAL 的原 intent（绝不重新生成 cid）。
   // GPT三轮 P0-5：按 WAL 快照里的真实状态恢复，绝不无条件把有 WAL 的批次恢复为 GRANTED。
   // FROZEN/REJECTED/UNKNOWN/SUBMITTED/在途 都必须保留对应门禁，只走 F4 对账，不重开请求入口。
   int restored = WalRestore();
   if(g_walCorrupt) {
      // 快照损坏/不完整：整批 UNKNOWN/FROZEN，零执行
      g_state = "FROZEN";
      g_recoveryUnknown = true;
      g_callAuthRequested = true;   // 永久挡住请求入口
      Print("F3LINK: WAL 损坏 → FROZEN+UNKNOWN, 零执行（只走 F4 对账）");
   } else if(restored > 0) {
      bool inFlight = false;
      bool anyAuthorized = false;
      for(int i = 0; i < g_intentCount; i++) {
         if(g_intentRequested[i] && !g_intentAuthorized[i]) inFlight = true;
         if(g_intentAuthorized[i]) anyAuthorized = true;
      }
      g_grant_emergency_epoch = (g_intentCount > 0) ? g_intentEpochs[0] : 0;
      g_grantSeq = (g_intentCount > 0) ? g_intentGrantSeqs[0] : 0;
      g_batchId = g_walBatchId;

      if(g_walBatchState == WAL_ST_FROZEN || g_walBatchState == WAL_ST_REJECTED) {
         // 急停/拒绝：冻结态原样恢复，UNKNOWN 保留（在途票据等 F4）
         g_state = "FROZEN";
         g_callAuthRequested = false;
         if(inFlight || anyAuthorized) g_recoveryUnknown = true;
         Print("F3LINK: WAL 恢复 ",restored," 票, 快照状态=",g_walBatchState,
               " → FROZEN（在途标记保留, 不重授权）");
      } else if(g_walBatchState == WAL_ST_SUBMITTED || anyAuthorized || inFlight) {
         // 已下发授权 / 有票已消费 / 在途未决 → UNKNOWN，只核对不重发不重下单
         g_state = "SUBMITTED";
         g_recoveryUnknown = true;
         g_callAuthRequested = true;   // 挡住再次请求
         Print("F3LINK: WAL 恢复 ",restored," 票, 快照状态=",g_walBatchState,
               " → UNKNOWN（只核对, 不重发, 不重下单）");
      } else {
         // PREPARED / GRANTED 且无在途：允许等待 worker 重下发；GRANTED 才开放一次请求
         g_state = (g_walBatchState == WAL_ST_GRANTED) ? "GRANTED" : "PREPARED";
         g_callAuthRequested = false;
         Print("F3LINK: WAL 恢复 ",restored," 票, 快照状态=",g_walBatchState,
               " → ",g_state,"（无在途, 等待 worker）");
      }
   }

   Print("F3LINK Executor 启动 OK dry=",InpDryRun," magic=",InpMagic,
         " state=",g_state," cmdPtr=",g_cmdPtr," ackPtr=",g_ackPtr,
         " walRestored=",restored," unknown=",g_recoveryUnknown);
```

## 段 13 — f3_link.py ACK/CMD 常量定义（源文件第 48–60 行）

```python
from xc_batch_shm import (
    CMD_EXECUTE_BATCH, CMD_GRANT, CMD_REVOKE, CMD_EMERGENCY_NOTICE,
    ACK_PERSISTED, ACK_GRANTED, ACK_RESULT, ACK_FENCE_REJECT,
    SUBMIT_INTENT_GRANTED, CALL_ATTEMPT_GRANTED,
)

# ---- F3 协议增补（GPT 方案 C 整改，见 F3_协议增补_CallAuthRequest.md）----
# command_type: 7=CALL_AUTHORIZED(worker->EA), 8=CALL_AUTH_REJECTED(worker->EA)
# ack_type:     11=CALL_AUTH_REQUEST(EA->worker)
# 三值均已在 F3_协议增补 中定义；冻结枚举文件 1..6 / 1..10 保持不变。
CMD_CALL_AUTHORIZED = 7
CMD_CALL_AUTH_REJECTED = 8
ACK_CALL_AUTH_REQUEST = 11
```

## 段 14 — f3_link.py Worker 的 _wait_ack（源文件第 136–166 行）— 拒绝 ACK 如何被消费

```python
    # ---------------------------------------------------------------- ACK 等待
    def _wait_ack(self, ack_type, timeout_s: float = 8.0,
                  min_seq: int = 0) -> dict:
        """轮询 ACK 区，等指定 ack_type（int 或 int 集合）且 result_seq>min_seq、batch_id 匹配的帧。
        checksum/torn/stale 异常按 §6.2 丢弃重试（真实通道可能出现瞬时撕裂）。

        GPT 复核补充：ACK 是单 slot，EA 连续写两帧（如 GRANTED 后紧接 CALL_AUTH_REQUEST）时，
        慢读者会看到后帧覆盖前帧。故允许接受"等价回执集合"——例如 GRANT 阶段接受
        ACK_GRANTED 或 ACK_CALL_AUTH_REQUEST（后者携带 grant_seq/epoch/lease，本身就是 EA
        已消费 GRANT 且到达临界点的证明）。这是"消息可能被覆盖，不能只靠 seq 判断送达"的防御。
        """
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

> 关键点：Worker 侧**只有 `_wait_ack` 轮询读 ACK**，没有任何"重发命令"的路径——被门禁拒绝的命令不会被 Worker 以相同序号重发；ACK 丢失时 Worker 是 `_wait_ack` 超时 fail-closed（抛 `LinkTimeout`），而非重发。这直接对应你 P1-2 关心的"拒绝时推进 g_lastAppliedSeq 是否安全"。

## 段 15 — f3_link.py Worker 冻结与拒绝下发（源文件第 378–396 行）

```python
        self._worker_frozen = True
        self._worker_freeze_reason = reason
        self.result.worker_frozen = True
        self.result.worker_freeze_reason = reason
        self.result.rejected = True
        self.result.reject_reason = reason

    def _raise_call_auth_rejected(self) -> None:
        """DB 裁决拒绝：下发 CALL_AUTH_REJECTED(8)，EA 不下单。
        GPT五轮 P1-1：CMD8 写入失败必须留下明确故障状态 + 冻结 worker，绝不静默退出。"""
        self.result.rejected = True
        try:
            self._cw.write(command_type=CMD_CALL_AUTH_REJECTED, batch_id=self.batch_id,
                           tickets=[], now_ms=self.clock())
        except Exception as ex:
            # 写入失败：EA 可能收不到拒绝 → 记录故障状态 + worker 冻结，杜绝后续授权。
            self.result.cmd_write_failed = True
            self.result.cmd_write_error = f"{type(ex).__name__}: {ex}"
            self._freeze_worker(f"CMD8 写入失败: {type(ex).__name__}: {ex}")
```

## 段 16 — f3_link.py Worker authorize_and_get_result（源文件第 399–431 行）

```python
    # ---------------------------------------------------------------- 阶段 6：下发授权命令 → EA 下单
    def authorize_and_get_result(self, timeout_s: float = 8.0) -> dict:
        """裁决成功后下发 CALL_AUTHORIZED（携带完整绑定字段），EA 逐条核验后才 OrderSendAsync。"""
        self._assert_worker_active()   # GPT五轮 P1-2：冻结后禁止下发授权
        if not self.result.two_step_ok:
            raise LinkError("调用权未裁决成功，禁止下发 CALL_AUTHORIZED")
        # GPT P0-3：CALL_AUTHORIZED 逐 ticket 携带真实绑定字段（f3_* 新增字段），
        # EA 逐张与本地持久化 WAL 核对；不再只靠 header 的批次 max。
        tickets = [
            self._full_ticket({
                "position_ticket": ti.ticket, "position_identifier": ti.identifier,
                "f3_grant_seq": ti.grant_seq, "f3_lease_version": ti.lease_version,
                "f3_emergency_epoch": ti.grant_epoch, "f3_client_intent_id": ti.client_intent_id,
            }) for ti in self.result.intents
        ]
        # header 仍带批次值（兼容既有 EA/测试），但逐票真值以 f3_* 为准
        self._cw.write(command_type=CMD_CALL_AUTHORIZED, batch_id=self.batch_id,
                       tickets=tickets, lease_version=self.result.intents[0].lease_version,
                       grant_seq=max(ti.grant_seq for ti in self.result.intents),
                       emergency_epoch=max(ti.grant_epoch for ti in self.result.intents),
                       now_ms=self.clock())
        ack = self._wait_ack(ACK_RESULT, timeout_s)
        self.result.authorized = True
        self.result.result_ack = ack
        # 落 client_intent_id → terminal_request_id 映射（terminal_request_id 来自 EA 的 MqlTradeResult.request_id）
        for it in ack["items"]:
            cid = it.get("client_intent_id", "")
            tri = int(it.get("terminal_request_id", 0))
            if not cid or tri == 0:
                continue
            self.repo.record_terminal_result(cid, tri, int(it.get("submit_result", 0)),
                                             int(it.get("submit_retcode", 0)),
                                             terminal_id=self.tid, batch_id=self.batch_id)
        return ack
```

## 段 17 — f3_link.py Worker emergency（等 ACK_FENCE_REJECT）与 revoke（源文件第 473–483 行）

```python
    # ---------------------------------------------------------------- 急停路径
    def emergency(self, timeout_s: float = 8.0) -> dict:
        """围栏升级 + 下发 EMERGENCY_NOTICE，EA 应回 FENCE_REJECT 并冻结。"""
        self.repo.bump_emergency_fence(self.tid)
        self._cw.write(command_type=CMD_EMERGENCY_NOTICE, batch_id=self.batch_id,
                       tickets=[], now_ms=self.clock())
        return self._wait_ack(ACK_FENCE_REJECT, timeout_s)

    def revoke(self) -> None:
        self._cw.write(command_type=CMD_REVOKE, batch_id=self.batch_id,
                       tickets=[], now_ms=self.clock())
```

## 段 18 — f3_link.py Worker 崩溃恢复（只核对，不重发）与两步编排（源文件第 433–448 行）

```python
    # ---------------------------------------------------------------- 一步到位（顺序编排，供 test/真机）
    def two_step_authorize(self, timeout_s: float = 8.0) -> None:
        """方案 C 全流程：登记 intent -> 等 EA 临界点请求 -> 请求后裁决调用权。
        注意：本方法不再主动消耗调用权；调用权只在收到 CALL_AUTH_REQUEST 后消耗。"""
        self.submit_intents()
        self.await_call_auth_request(timeout_s)
        self.authorize_on_request()

    # ---------------------------------------------------------------- 崩溃恢复（只核对，不重发）
    def recover_no_resend(self) -> list[dict]:
        """授权已提交但结果不明时的恢复：对每张 intent 取 IN_FLIGHT/HAS_RESULT 证据，绝不重新授权/下单。"""
        out = []
        for ti in self.result.intents:
            out.append(self.handoff.recover_after_call_attempt(ti.ticket, ti.client_intent_id))
        self.result.recovery = out
        return out
```

---

## 请你据此逐项裁定

1. **核查一（命令入口/门禁/序号/三分支）**：段 4/5 可见门禁在 `HandleCommand` 最早入口（stale 检查之后、`items` 初始化与任何 WAL 写入之前），`CMD_REVOKE/EMERGENCY/CALL_AUTH_REJECTED` 三个分支（段 9/10/11）均在其后，FROZEN/损坏/UNKNOWN 下不可达；`g_lastAppliedSeq` 在门禁拒绝处推进（段 4 第 825 行）。
2. **核查二（g_recoveryUnknown / WAL 初始化 / CMD7 / Worker 拒绝处理）**：`g_recoveryUnknown` 全部 6 处赋值见段 2/6/8/12——置 true 全在异常路径（1108 落盘失败、1230 WAL损坏、1248 冻结在途、1254 SUBMITTED），唯一清除处在 EXECUTE_BATCH 入口（段 6 第 864 行）；EXECUTE_BATCH 的 WAL 初始化与逐字清 unknown 见段 6；CMD7 完整门禁见段 7；Worker 对 `ACK_FENCE_REJECT` 的消费见段 14/17（只读 ACK、不重发命令）。
3. **P1-2 请你明确一句话**：段 14 证实 Worker 无命令重发路径、ACK 丢失即超时 fail-closed——请确认"协议保证被拒绝的命令永不重发，因此 EA 在拒绝时推进序号是安全的"。
