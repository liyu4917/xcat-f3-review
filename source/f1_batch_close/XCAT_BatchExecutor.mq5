//+------------------------------------------------------------------+
//|                                            XCAT_BatchExecutor.mq5  |
//|  F3 执行EA原型 · 从端批次全平（三阶段交接的 EA 侧）                |
//|                                                                    |
//|  职责（F0 §3.1/§6/§7.1）：                                         |
//|    1. 读 BatchCmd 映射（双读 generation/slot_state 防撕裂）         |
//|    2. FNV-1a-64 checksum 校验（与 Python F2 逐字节一致）            |
//|    3. 写 BatchAck 映射（result_seq 单调 + checksum）                |
//|    4. 三阶段状态机 EA 侧：命令持久化→ACK_PERSISTED；GRANT 持久化     |
//|       →ACK_GRANTED；随后发 SUBMIT_INTENT_REQ / MARK_CALL_ATTEMPTED_REQ
//|       （请求走 app.ipc 命名管道，本原型只记录不真正连管道）          |
//|                                                                    |
//|  ⚠ 原型边界：本 EA 绝不调用 OrderSendAsync、不下单。               |
//|    只有拿到 CALL_ATTEMPT_GRANTED 才允许下单，该链路留待 F3 联调。    |
//|    不碰快车道 v1 映射 Global\XCATCross_v1。                         |
//|                                                                    |
//|  自检模式：#define XCAT_F3_SELFTEST 1 时，OnInit 计算固定测试向量   |
//|    的 FNV-1a-64 写入 MQL5/Files/xcat_f3_checksum_mql5.csv,          |
//|    供 Python 侧 f3_checksum_crosscheck.py 交叉比对。                |
//+------------------------------------------------------------------+
#property copyright "XCAT-Cross"
#property version   "1.00"
#property strict

#define XCAT_F3_SELFTEST

#import "kernel32.dll"
   long   CreateFileMappingW(long hFile, long lpAttr, uint flProtect,
                             uint dwMaxHigh, uint dwMaxLow, string lpName);
   long   OpenFileMappingW(uint dwAccess, bool bInherit, string lpName);
   long   MapViewOfFile(long hMap, uint dwAccess, uint dwOffHigh, uint dwOffLow, ulong dwBytes);
   bool   UnmapViewOfFile(long lpBase);
   bool   CloseHandle(long hObj);
   void   RtlMoveMemory(uchar &dest[], long src, ulong size);
   void   RtlMoveMemory(long dest, uchar &src[], ulong size);
   long   CreateEventW(long lpEventAttributes, bool bManualReset, bool bInitialState, string lpName);
   long   OpenEventW(uint dwAccess, bool bInherit, string lpName);
   bool   SetEvent(long hEvent);
   long   GetLastError();
#import

#define MAX_BATCH_TICKETS 64
#define BATCH_ID_BYTES    36
#define SYMBOL_BYTES      32
#define RESERVED_BYTES    8

#define MAP_CMD_NAME   "Global\\XCATCross_BatchCmd_v1"
#define MAP_ACK_NAME   "Global\\XCATCross_BatchAck_v1"
#define EVENT_NAME     "Global\\XCATCross_BatchEvent_v1"

// slot_state
#define SLOT_EMPTY   0
#define SLOT_WRITING 1
#define SLOT_READY   2
#define SLOT_ACKED   3

// command_type
#define CMD_EXECUTE_BATCH       1
#define CMD_REVOKE              2
#define CMD_GRANT               3
#define CMD_QUERY               4
#define CMD_EMERGENCY_NOTICE    5
#define CMD_MARK_CALL_ATTEMPTED 6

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

// submit_intent_state
#define SUBMIT_NONE             0
#define SUBMIT_INTENT_GRANTED   1
#define SUBMIT_INTENT_REJECT    2
#define CALL_ATTEMPT_GRANTED    3

// checksum 字段 offset（F1 双端实测锁定，MQL5 struct 1 字节对齐）
#define CMD_SLOT_OFF     0
#define CMD_CHECKSUM_OFF 72
#define ACK_SLOT_OFF     0
#define ACK_CHECKSUM_OFF 40

// FNV-1a-64 常量
#define FNV_OFFSET_BASIS 0xCBF29CE484222325
#define FNV_PRIME        0x100000001B3

//+------------------------------------------------------------------+
//| §6.3 命令结构体（字段顺序/类型严格照 F0 冻结,与 F1 探针一致）       |
//+------------------------------------------------------------------+
struct XCBatchHeader {
   int    slot_state;
   long   generation;
   long   command_seq;
   long   writer_epoch;
   int    command_type;
   int    direction;
   ulong  lease_version;
   ulong  grant_seq;
   ulong  emergency_epoch;
   int    ticket_count;
   long   created_at_ms;
   long   checksum;
   uchar  batch_id[BATCH_ID_BYTES];
   uchar  reserved[RESERVED_BYTES];
};
struct XCBatchTicket {
   ulong  position_ticket;
   ulong  position_identifier;
   long   mapping_id;
   int    side;
   double volume;
   long   snapshot_version;
   double volume_step;
   uchar  symbol[SYMBOL_BYTES];
   uchar  reserved[RESERVED_BYTES];
};
//+------------------------------------------------------------------+
//| §6.4 结果结构体                                                    |
//+------------------------------------------------------------------+
struct XCAckHeader {
   int   slot_state;
   long  generation;
   long  result_seq;
   int   ack_type;
   int   batch_id_len;
   int   item_count;
   long  created_at_ms;
   long  checksum;
   uchar batch_id[BATCH_ID_BYTES];
   uchar reserved[RESERVED_BYTES];
};
struct XCAckItem {
   ulong  position_ticket;
   ulong  position_identifier;
   ulong  lease_version;
   ulong  grant_seq;
   ulong  fence_epoch_checked;
   int    submit_intent_state;
   int    call_attempted;
   int    submit_retcode;
   long   submit_result;
   int    deal_count;
   long   closed_volume_units;
   long   remaining_volume_units;
   uchar  client_intent_id[BATCH_ID_BYTES];
   ulong  terminal_request_id;
   uchar  reserved[RESERVED_BYTES];
};

//+------------------------------------------------------------------+
//| 全局状态                                                           |
//+------------------------------------------------------------------+
long   g_cmdMap = 0, g_cmdPtr = 0;
long   g_ackMap = 0, g_ackPtr = 0;
long   g_event  = 0;
long   g_lastAppliedSeq = -1;      // §7.4 旧命令拒绝: command_seq <= last_applied_seq 不执行
long   g_ackGeneration = 0;
long   g_ackResultSeq = 0;
int    g_file = INVALID_HANDLE;
string g_state = "IDLE";           // IDLE/PREPARED/GRANTED/INTENT/CALL_AUTH（原型状态）

// EA 侧持久化（原型用内存数组，真实实现应落本地文件/DB）
ulong  g_grant_emergency_epoch = 0;
string g_batchId = "";
ulong  g_leaseVersion = 0;
ulong  g_grantSeq = 0;

//+------------------------------------------------------------------+
//| FNV-1a-64: 输入字节数组, 返回有符号 long（与 Python _to_i64 对齐）   |
//| MQL5 ulong 乘法天然 mod 2^64 环绕, 正好等价于 Python & MASK64       |
//+------------------------------------------------------------------+
long Fnv1a64(uchar &data[], int len) {
   ulong h = FNV_OFFSET_BASIS;
   for(int i = 0; i < len; i++) {
      h ^= (ulong)data[i];
      h *= (ulong)FNV_PRIME;
   }
   // ulong -> long 位模式重解释（等价 Python u - 2^64 if u >= 2^63）
   if(h > 0x7FFFFFFFFFFFFFFF) return((long)((ulong)h - 0x8000000000000000) - 0x8000000000000000);
   return((long)h);
}

//+------------------------------------------------------------------+
//| 命令 checksum: 快照 + 清空 slot_state[4B]/checksum[8B] 后计算       |
//+------------------------------------------------------------------+
long CmdChecksum(int usedLen) {
   uchar buf[]; ArrayResize(buf, usedLen);
   RtlMoveMemory(buf, g_cmdPtr, usedLen);
   for(int i = CMD_SLOT_OFF; i < CMD_SLOT_OFF + 4; i++) buf[i] = 0;
   for(int i = CMD_CHECKSUM_OFF; i < CMD_CHECKSUM_OFF + 8; i++) buf[i] = 0;
   return(Fnv1a64(buf, usedLen));
}

long AckChecksum(int usedLen) {
   uchar buf[]; ArrayResize(buf, usedLen);
   RtlMoveMemory(buf, g_ackPtr, usedLen);
   for(int i = ACK_SLOT_OFF; i < ACK_SLOT_OFF + 4; i++) buf[i] = 0;
   for(int i = ACK_CHECKSUM_OFF; i < ACK_CHECKSUM_OFF + 8; i++) buf[i] = 0;
   return(Fnv1a64(buf, usedLen));
}

//+------------------------------------------------------------------+
//| 工具: uchar 数组 -> string（截断到 0）                              |
//+------------------------------------------------------------------+
string ArrToStr(uchar &arr[], int n) {
   string s = "";
   for(int i = 0; i < n; i++) { if(arr[i] == 0) break; s += CharToString(arr[i]); }
   return(s);
}
void StrToArr(uchar &arr[], int n, string s) {
   for(int i = 0; i < n; i++) arr[i] = 0;
   int len = StringLen(s);
   for(int i = 0; i < len && i < n; i++) arr[i] = (uchar)StringGetCharacter(s, i);
}

//+------------------------------------------------------------------+
//| 写 ACK 到结果区（§6.2 单写者: 置 WRITING→payload+checksum→READY）    |
//+------------------------------------------------------------------+
bool WriteAck(int ackType, string batchId, XCAckItem &items[], int itemCount) {
   if(itemCount > MAX_BATCH_TICKETS) return(false);
   int hdrSz = sizeof(XCAckHeader);
   int itemSz = sizeof(XCAckItem);
   int used = hdrSz + itemCount * itemSz;

   // 先把整块清零，避免旧数据残留
   uchar zero[]; ArrayResize(zero, used); ArrayInitialize(zero, 0);
   RtlMoveMemory(g_ackPtr, zero, used);

   XCAckHeader h; ZeroMemory(h);
   g_ackGeneration++;
   g_ackResultSeq++;
   h.slot_state    = SLOT_WRITING;
   h.generation    = g_ackGeneration;
   h.result_seq    = g_ackResultSeq;
   h.ack_type      = ackType;
   h.batch_id_len  = StringLen(batchId);
   h.item_count    = itemCount;
   h.created_at_ms = (long)TimeCurrent() * 1000;
   h.checksum      = 0;
   StrToArr(h.batch_id, BATCH_ID_BYTES, batchId);

   uchar hbuf[]; ArrayResize(hbuf, hdrSz); StructToCharArray(h, hbuf);
   RtlMoveMemory(g_ackPtr, hbuf, hdrSz);
   for(int i = 0; i < itemCount; i++) {
      uchar ibuf[]; ArrayResize(ibuf, itemSz); StructToCharArray(items[i], ibuf);
      RtlMoveMemory(g_ackPtr + hdrSz + i * itemSz, ibuf, itemSz);
   }
   // 算 checksum（此时 slot_state=WRITING, header.checksum=0, 与 F2 口径一致）
   h.checksum = AckChecksum(used);
   StructToCharArray(h, hbuf);
   RtlMoveMemory(g_ackPtr, hbuf, hdrSz);
   // 最后原子置 READY
   h.slot_state = SLOT_READY;
   StructToCharArray(h, hbuf);
   RtlMoveMemory(g_ackPtr, hbuf, hdrSz);
   SetEvent(g_event);
   return(true);
}

//+------------------------------------------------------------------+
//| 读命令: 双读 generation + slot_state 防撕裂 + checksum 校验          |
//+------------------------------------------------------------------+
bool ReadCommand(XCBatchHeader &hdr, XCBatchTicket &tickets[], int &count) {
   int hdrSz = sizeof(XCBatchHeader);
   uchar hbuf1[]; ArrayResize(hbuf1, hdrSz);
   RtlMoveMemory(hbuf1, g_cmdPtr, hdrSz);
   XCBatchHeader h1; CharArrayToStruct(h1, hbuf1);
   if(h1.slot_state != SLOT_READY) return(false);

   count = h1.ticket_count;
   if(count < 0 || count > MAX_BATCH_TICKETS) return(false);
   int used = hdrSz + count * sizeof(XCBatchTicket);

   // 复制完整快照
   uchar snap[]; ArrayResize(snap, used);
   RtlMoveMemory(snap, g_cmdPtr, used);

   // 再读 generation + slot_state, 不一致 => 撕裂, 丢弃
   uchar hbuf2[]; ArrayResize(hbuf2, hdrSz);
   RtlMoveMemory(hbuf2, g_cmdPtr, hdrSz);
   XCBatchHeader h2; CharArrayToStruct(h2, hbuf2);
   if(h1.slot_state != h2.slot_state || h1.generation != h2.generation) return(false);

   // checksum 校验（用快照, 与 F2 CommandReader.read 同算法）
   for(int i = CMD_SLOT_OFF; i < CMD_SLOT_OFF + 4; i++) snap[i] = 0;
   for(int i = CMD_CHECKSUM_OFF; i < CMD_CHECKSUM_OFF + 8; i++) snap[i] = 0;
   if(Fnv1a64(snap, used) != h2.checksum) {
      Print("F3: CMD checksum mismatch, discard gen=", (long)h2.generation);
      return(false);
   }

   // 从快照解析（用 h2 的字段, 但 checksum/slot 已被 snap 清零, 结构体本身未变）
   hdr = h2;
   ArrayResize(tickets, count);
   for(int i = 0; i < count; i++) {
      int off = hdrSz + i * sizeof(XCBatchTicket);
      uchar tb[]; ArrayResize(tb, sizeof(XCBatchTicket));
      ArrayCopy(tb, snap, 0, off, sizeof(XCBatchTicket));
      XCBatchTicket t; CharArrayToStruct(t, tb);
      tickets[i] = t;
   }
   return(true);
}

//+------------------------------------------------------------------+
//| 生成 EA 侧 client_intent_id（原型: 时间+序号的伪 UUID,36 字节）      |
//| 真实实现须为不可预测 UUID; 原型仅验证回传原值语义                   |
//+------------------------------------------------------------------+
string GenClientIntentId(long ticket) {
   string s = StringFormat("%08x-%04x-%04x-%04x-%012x",
      (uint)TimeCurrent(), (ushort)(ticket & 0xFFFF),
      (ushort)((ticket >> 16) & 0xFFFF), (ushort)GetTickCount(),
      (ulong)(GetTickCount64() & 0xFFFFFFFFFFFF));
   return(s);
}

//+------------------------------------------------------------------+
//| 命令处理（三阶段 EA 侧状态机, 不下单）                              |
//+------------------------------------------------------------------+
void HandleCommand(XCBatchHeader &h, XCBatchTicket &tickets[], int count) {
   // §7.4: 旧命令拒绝（可重发 ACK, 但不重复执行）
   if(h.command_seq <= g_lastAppliedSeq) {
      Print("F3: stale command_seq=", (long)h.command_seq, " <= last=", (long)g_lastAppliedSeq, ", skip");
      return;
   }

   XCAckItem items[]; ArrayResize(items, count);
   string bid = ArrToStr(h.batch_id, BATCH_ID_BYTES);

   if(h.command_type == CMD_EXECUTE_BATCH) {
      // 阶段①：命令持久化 + 生成每 ticket 的 client_intent_id（P0-A1: EA 生成 UUID）
      // 原型把 client_intent_id 记在内存 ACK item 里, 真实实现须落本地持久化
      for(int i = 0; i < count; i++) {
         ZeroMemory(items[i]);
         items[i].position_ticket     = tickets[i].position_ticket;
         items[i].position_identifier = tickets[i].position_identifier;
         items[i].lease_version       = h.lease_version;
         StrToArr(items[i].client_intent_id, BATCH_ID_BYTES,
                  GenClientIntentId((long)tickets[i].position_ticket));
      }
      WriteAck(ACK_PERSISTED, bid, items, count);
      g_lastAppliedSeq = h.command_seq;
      g_state = "PREPARED";
      g_batchId = bid;
      g_leaseVersion = h.lease_version;
      Print("F3: EXECUTE_BATCH -> ACK_PERSISTED, batch=", bid, " tickets=", count);
      return;
   }

   if(h.command_type == CMD_GRANT) {
      // 阶段②：持久化 GRANT（含签发时 emergency_epoch）, 仍不得下单
      g_grant_emergency_epoch = h.emergency_epoch;
      g_grantSeq = h.grant_seq;
      for(int i = 0; i < count; i++) {
         ZeroMemory(items[i]);
         items[i].position_ticket     = tickets[i].position_ticket;
         items[i].position_identifier = tickets[i].position_identifier;
         items[i].lease_version       = h.lease_version;
         items[i].grant_seq           = h.grant_seq;
         items[i].fence_epoch_checked = h.emergency_epoch;
      }
      WriteAck(ACK_GRANTED, bid, items, count);
      g_lastAppliedSeq = h.command_seq;
      g_state = "GRANTED";
      Print("F3: GRANT -> ACK_GRANTED, grant_seq=", (ulong)h.grant_seq,
            " fence_epoch=", (ulong)h.emergency_epoch, " (仍禁下单)");
      // 后续 SUBMIT_INTENT_REQ / MARK_CALL_ATTEMPTED_REQ 走 app.ipc 管道, 本原型不连管道、不下单
      return;
   }

   if(h.command_type == CMD_EMERGENCY_NOTICE) {
      // 急停: 冻结, 旧 GRANT 不复活（P0-3）
      g_state = "FROZEN";
      WriteAck(ACK_FENCE_REJECT, bid, items, 0);
      g_lastAppliedSeq = h.command_seq;
      Print("F3: EMERGENCY_NOTICE -> FROZEN");
      return;
   }

   if(h.command_type == CMD_REVOKE) {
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

//+------------------------------------------------------------------+
//| 自检: 固定向量 + 真实结构体快照的 FNV-1a-64, 写 CSV 供 Python 比对   |
//+------------------------------------------------------------------+
#ifdef XCAT_F3_SELFTEST
void W(string s) { FileWriteString(g_file, s + "\r\n"); }

void SelfTest() {
   g_file = FileOpen("xcat_f3_checksum_mql5.csv", FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(g_file == INVALID_HANDLE) { Print("F3 selftest: 无法创建文件 err=", GetLastError()); return; }
   W("# XCAT F3 checksum crosscheck (MQL5 side)");
   W(StringFormat("META,build,%d,cmd_checksum_off,%d,ack_checksum_off,%d",
                  TerminalInfoInteger(TERMINAL_BUILD), CMD_CHECKSUM_OFF, ACK_CHECKSUM_OFF));

   // 固定向量（有符号十进制输出，避免 hex 负数格式歧义）
   uchar a[]; ArrayResize(a, 1); a[0] = 'a';
   W(StringFormat("VEC,a,%I64d", Fnv1a64(a, 1)));
   uchar abc[]; ArrayResize(abc, 3); abc[0]='a'; abc[1]='b'; abc[2]='c';
   W(StringFormat("VEC,abc,%I64d", Fnv1a64(abc, 3)));
   uchar empty[]; ArrayResize(empty, 0);
   W(StringFormat("VEC,empty,%I64d", Fnv1a64(empty, 0)));

   // 真实命令结构体快照（排除 slot_state/checksum 后算, 与 Python 同口径）
   XCBatchHeader h; ZeroMemory(h);
   h.slot_state = SLOT_READY;
   h.generation = 7; h.command_seq = 9; h.writer_epoch = 1;
   h.command_type = CMD_EXECUTE_BATCH; h.direction = 0;
   h.lease_version = 3; h.grant_seq = 9; h.emergency_epoch = 2;
   h.ticket_count = 2; h.created_at_ms = 1000; h.checksum = 12345;
   StrToArr(h.batch_id, BATCH_ID_BYTES, "11111111-2222-3333-4444-555555555555");
   uchar hb[]; ArrayResize(hb, sizeof(XCBatchHeader)); StructToCharArray(h, hb);
   for(int i = CMD_SLOT_OFF; i < CMD_SLOT_OFF + 4; i++) hb[i] = 0;
   for(int i = CMD_CHECKSUM_OFF; i < CMD_CHECKSUM_OFF + 8; i++) hb[i] = 0;
   W(StringFormat("STRUCT,XCBatchHeader,%I64d", Fnv1a64(hb, sizeof(XCBatchHeader))));

   // 真实 ACK 结构体快照
   XCAckHeader ah; ZeroMemory(ah);
   ah.slot_state = SLOT_READY; ah.generation = 1; ah.result_seq = 1;
   ah.ack_type = ACK_RESULT; ah.batch_id_len = 36; ah.item_count = 1;
   ah.created_at_ms = 2000; ah.checksum = -1;
   StrToArr(ah.batch_id, BATCH_ID_BYTES, "11111111-2222-3333-4444-555555555555");
   uchar ab[]; ArrayResize(ab, sizeof(XCAckHeader)); StructToCharArray(ah, ab);
   for(int i = ACK_SLOT_OFF; i < ACK_SLOT_OFF + 4; i++) ab[i] = 0;
   for(int i = ACK_CHECKSUM_OFF; i < ACK_CHECKSUM_OFF + 8; i++) ab[i] = 0;
   W(StringFormat("STRUCT,XCAckHeader,%I64d", Fnv1a64(ab, sizeof(XCAckHeader))));

   FileClose(g_file);
   g_file = INVALID_HANDLE;
   Print("F3 selftest: 写入 xcat_f3_checksum_mql5.csv");
}
#endif

//+------------------------------------------------------------------+
int OnInit() {
#ifdef XCAT_F3_SELFTEST
   SelfTest();
#endif
   // 打开三块专用对象（worker 已创建; OpenFileMapping 只读/读写）
   const uint FILE_MAP_ALL = 0xF001F;
   g_cmdMap = OpenFileMappingW(FILE_MAP_ALL, false, MAP_CMD_NAME);
   if(g_cmdMap == 0) { Print("F3: cmd 映射未就绪 err=", GetLastError(), " (等待 worker)"); }
   else g_cmdPtr = MapViewOfFile(g_cmdMap, FILE_MAP_ALL, 0, 0, 0);

   g_ackMap = OpenFileMappingW(FILE_MAP_ALL, false, MAP_ACK_NAME);
   if(g_ackMap == 0) { Print("F3: ack 映射未就绪 err=", GetLastError(), " (等待 worker)"); }
   else g_ackPtr = MapViewOfFile(g_ackMap, FILE_MAP_ALL, 0, 0, 0);

   g_event = OpenEventW(0x1F0003, false, EVENT_NAME);
   if(g_event == 0) Print("F3: 事件对象未就绪 err=", GetLastError());

   Print("F3 BatchExecutor 原型启动 OK（不下单） state=", g_state);
   // 原型用 OnTimer 轮询命令; 真实实现可用 WaitForSingleObject 事件唤醒
   EventSetTimer(1);
   return(INIT_SUCCEEDED);
}

void OnDeinit(const int reason) {
   EventKillTimer();
   if(g_cmdPtr != 0) UnmapViewOfFile(g_cmdPtr);
   if(g_ackPtr != 0) UnmapViewOfFile(g_ackPtr);
   if(g_cmdMap != 0) CloseHandle(g_cmdMap);
   if(g_ackMap != 0) CloseHandle(g_ackMap);
   if(g_event  != 0) CloseHandle(g_event);
}

void OnTimer() {
   if(g_cmdPtr == 0 || g_ackPtr == 0) return;
   XCBatchHeader hdr;
   XCBatchTicket tickets[];
   int count = 0;
   if(!ReadCommand(hdr, tickets, count)) return;  // EMPTY/WRITING/撕裂/checksum 失败都跳过
   HandleCommand(hdr, tickets, count);
}

void OnTick() {}
