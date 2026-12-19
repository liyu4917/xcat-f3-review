//+------------------------------------------------------------------+
//|                                         XCAT_F3_LinkExecutor.mq5  |
//|  F3 联调 · 从端批次全平执行 EA（三阶段 + 两步授权的 EA 侧）        |
//|                                                                    |
//|  按 GPT 独立复核方案 C（F3_协议增补_CallAuthRequest.md）整改：      |
//|  调用权由 EA 在下单临界点主动请求（ACK type=11），worker 收到后     |
//|  在 BEGIN IMMEDIATE 事务裁决，成功后下发 CMD type=7 CALL_AUTHORIZED |
//|  本 EA 逐条核验绑定字段后才 OrderSendAsync（修复 TOCTOU）。         |
//|                                                                    |
//|  职责：                                                             |
//|    1. 读 BatchCmd 映射（双读 generation/slot_state 防撕裂）         |
//|    2. FNV-1a-64 checksum 校验（与 Python F2 逐字节一致）            |
//|    3. 写 BatchAck 映射（result_seq 单调 + checksum）                |
//|    4. 三阶段 + 授权状态机：                                         |
//|       EXECUTE_BATCH → ACK_PERSISTED（每 ticket 生成 client_intent_id）
//|       GRANT         → ACK_GRANTED（持久化签发时 emergency_epoch）  |
//|       [临界点]      → ACK_CALL_AUTH_REQUEST(11)（EA 主动请求调用权）|
//|       CALL_AUTHORIZED(=7) → 逐条核验 → OrderSendAsync → ACK_RESULT |
//|       CALL_AUTH_REJECTED(=8)/EMERGENCY → 拒绝下单/FROZEN            |
//|                                                                    |
//|  ⚠ 安全边界（铁律）：                                              |
//|    - 没发过 CALL_AUTH_REQUEST / 没收到 CALL_AUTHORIZED 绝不下单；   |
//|    - 授权 header 的 grant_seq/epoch/lease 必须与本地 GRANT 快照一致；|
//|    - 只平 magic==InpMagic 且持仓号在命令票据内的仓位；             |
//|    - terminal_request_id 只取 MqlTradeResult.request_id，           |
//|      绝不把 client_intent_id 传进 MqlTradeRequest；                |
//|    - 不碰快车道 v1 映射 Global\XCATCross_v1。                       |
//|    - InpMagic 必须与 worker C.MAGIC_BASE 一致（当前 47110000）；    |
//|      每笔仍校验 ticket+identifier+账号+服务器，magic 为第二道校验。 |
//+------------------------------------------------------------------+
#property copyright "XCAT-Cross"
#property version   "2.46"
#property strict

// magic 必须与 worker 的 C.MAGIC_BASE 一致，否则 EA 会拒绝对目标仓位下单。
// 2026-12-14 真机全平失败根因之一：EA=47119999 而 worker 开仓=47110000。
// 启动时打印实际值；正式执行仍以每笔 ticket+identifier+mapping+lease 为第一边界，
// magic 只是第二道校验，不设 "0=接受全部"。
input int     InpMagic     = 47110000;   // 与 worker MAGIC_BASE 一致（测试/生产同值，靠账号隔离）
input ulong   InpMaxWaitMs = 3000;       // 下单后收集 deal 的窗口
input bool    InpDryRun    = false;      // false=真实下单(生产默认); true=不下单只回ACK(联调)
// P2 平仓卡顿优化：deal 已由 OnTradeTransaction 逐笔实时收集，收齐后无需再 HistorySelect
// 全量扫历史（该调用会同步阻塞 MT5 主线程 = "平仓瞬间卡"根因）。设为 false 可回滚到原行为。
input bool    InpSkipHistoryIfComplete = true;
// 操作面板（盈投式），只做操作入口 + 只读状态；false=不显示面板，全平链路不受影响
input bool    InpShowPanel = true;

// 操作面板全局定义（须在 OnInit 之前声明）
#define PANEL_PREFIX      "XCATF3P_"
#define PANEL_REQ_FILE    "xcat_f3_panel_request.csv"
#define PANEL_MAX_ROWS    6
bool   g_panelReady      = false;
bool   g_panelLocalPause = false;       // 本地暂停意图（一票否决，不写后台）
string g_panelLastReq    = "无";
datetime g_panelLastTick = 0;
int    g_panelBaseX      = 0;           // 右上角锚点：图表宽度 - 面板宽 - 留边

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
   uint   GetLastError();
   // GPT四轮 P0-1：同卷原子替换（MOVEFILE_REPLACE_EXISTING，不删旧文件）
   bool   MoveFileExW(string lpExisting, string lpNew, uint dwFlags);
#import

#define MAX_BATCH_TICKETS 64
#define BATCH_ID_BYTES    36
#define SYMBOL_BYTES      32
#define RESERVED_BYTES    8

#define MAP_CMD_NAME   "Global\\XCATCross_BatchCmd_v1"
#define MAP_ACK_NAME   "Global\\XCATCross_BatchAck_v1"
#define EVENT_NAME     "Global\\XCATCross_BatchEvent_v1"

// Windows API 常量（CreateFileMappingW）：MQL5 不内置，必须自定义
#define PAGE_READWRITE   0x04        // CreateFileMappingW flProtect: 可读写
// GPT四轮 P0-1：MoveFileExW 同卷原子替换标志（不删旧文件，内核一次完成换名）
#define MOVEFILE_REPLACE_EXISTING 0x01
#define MOVEFILE_WRITE_THROUGH    0x08
// 注：FILE_MAP_ALL 访问权限在 OnInit 内以局部常量定义；hFile 直接传 -1（INVALID_HANDLE_VALUE）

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
#define CMD_CALL_AUTHORIZED     7   // F3 协议增补：worker 在收到 EA 请求且 DB 授权事务提交后下发
#define CMD_CALL_AUTH_REJECTED  8   // F3 协议增补：DB 裁决拒绝，EA 不下单
#define CMD_BATCH_COMPLETE      9   // 1.8A：F4 已证明本批全部成交，EA 受控收口 WAL→IDLE（不下单）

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
#define ACK_CALL_AUTH_REQUEST    11   // F3 协议增补：EA→worker，临界点请求调用权裁决

// submit_intent_state
#define SUBMIT_NONE             0
#define SUBMIT_INTENT_GRANTED   1
#define SUBMIT_INTENT_REJECT    2
#define CALL_ATTEMPT_GRANTED    3

// 本地 skip 原因 retcode（负数，避开 MQL5 官方正数 retcode；用于未下单时回填确定值）
#define RET_NO_INTENT           -1   // 无本地持久化 intent
#define RET_NO_POSITION         -2   // live: 票据对应仓位不存在
#define RET_MAGIC_MISMATCH      -3   // live: 仓位 magic 与 InpMagic 不符
#define RET_MAKE_REQ_FAIL       -4   // live: 构造平仓请求失败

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
   // F3 增补（GPT P0-3）：逐 ticket 身份绑定，与 Python xc_batch_shm.XCBatchTicket 逐字节对齐
   ulong  f3_grant_seq;
   ulong  f3_lease_version;
   ulong  f3_emergency_epoch;
   uchar  f3_client_intent_id[BATCH_ID_BYTES];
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
long   g_lastStaleLoggedSeq = -1;   // 50ms 轮询下的 stale 日志节流：同 seq 只打印一次
long   g_ackGeneration = 0;
long   g_ackResultSeq = 0;
string g_state = "IDLE";           // IDLE/PREPARED/GRANTED/SUBMITTED/FROZEN

// GRANT 快照（批次级 header 值，仅供向后兼容校验；逐票真值在 g_intent* 数组 / WAL）
ulong  g_grant_emergency_epoch = 0;
string g_batchId = "";
ulong  g_leaseVersion = 0;
ulong  g_grantSeq = 0;

// GPT P0-2/P0-3：每 ticket 的完整身份，内存镜像 + 本地 WAL 文件持久化。
// GPT 三轮 P0-2：改为"临时文件写完整快照→校验→原子替换"，杜绝写中途崩溃留下半截文件。
#define WAL_FILE    "xcat_f3_intent_wal.csv"
#define WAL_TMP     "xcat_f3_intent_wal.tmp"
// GPT 八轮补充：冻结标记文件（与 WAL 字段定义无关, 不触碰旧 WAL 原字节）。
// 用途：CMD8/EMERGENCY 的 FROZEN 冻结事实必须跨重启保留。仅置内存 g_recoveryUnknown
// 重启即丢; 而 FROZEN 快照写入(WalPersistAll)恰恰可能失败——故用独立的极小标记文件
// 承载"曾冻结"这一事实, 重启时优先于旧 WAL 的 GRANTED 快照, 防止旧授权复活。
// 只有显式人工恢复流程删除本标记才能解除。
#define WAL_FREEZE_MARKER "xcat_f3_freeze.marker"
// WAL 批次状态（写入快照首行，重启据此精确恢复，不无条件 GRANTED）
#define WAL_ST_PREPARED    0
#define WAL_ST_GRANTED     1
#define WAL_ST_FROZEN      2
#define WAL_ST_REJECTED    3
#define WAL_ST_UNKNOWN     4
#define WAL_ST_SUBMITTED   5
#define WAL_ST_COMPLETED   6   // 1.8A：F4 已核销、WAL 完成归档；重启据此直接 IDLE，不再冻结
#define WAL_ARCHIVE_SUFFIX ".done"  // 完成 WAL 归档后缀（改名保留证据，绝不直接删除）
// PR-1D：归档完成标记——承载"本批已完成并归档"这一跨重启终态事实。
// 背景(GPT 源码复核)：WalArchiveCompleted 原顺序为 写COMPLETED→FileMove归档→删freeze marker,
// 归档成功后若删 marker 失败/进程崩溃, 磁盘留下 .done + 残留 marker, 重启因 marker 优先误判
// FROZEN——"归档成功确认"与"冻结标记删除"之间的状态分裂。此标记在 FileMove 成功之后第一件事
// 落盘, 作为权威终态证据: 只要它存在且 .done 合法, 即使 marker 残留, 重启一律判已完成→IDLE,
// 并幂等补删残留 marker/TMP。写入用极小单行 + FileFlush, 与 WAL 落盘正交, 成功率极高。
#define WAL_DONE_MARKER    "xcat_f3_archive_done.marker"
// PR-1E【归档身份隔离】：PR-1D 的 done marker 是固定字符串、.done 是单文件, 跨批次共用 ->
// 致命反例: 批次A归档后残留 A 的 done marker+.done, 批次B开始新WAL并遇 EMERGENCY 落 freeze
// marker, 重启时若 WalArchiveFinalized 只看 A 的旧终态就误清 B 的冻结标记, 破坏"冻结优先"。
// 修复三要素(缺一不可)：
//   ① done marker 写入内容绑定 batch_id:  "F3_ARCHIVE_DONE|<batch>"
//   ② 归档文件按 batch 唯一命名:          "xcat_f3_intent_wal.csv.<batch>.done"（绝不删旧批次）
//   ③ 冻结标记也绑定 batch_id:            "F3_FREEZE|<batch>|<reason>"
// 终态自愈只在 marker.batch == 归档快照首行.batch == 当前批次 三方一致时成立;
// 且只清"同一批次"的残留 freeze marker, 绝不因旧批次终态清掉新批次的冻结事实。
#define WAL_DONE_PREFIX    "F3_ARCHIVE_DONE|"
#define WAL_FREEZE_PREFIX  "F3_FREEZE|"
string g_intentIds[];
ulong  g_intentTickets[];
ulong  g_intentIdentifiers[];    // 真实 position_identifier（不再用 ticket 冒充）
ulong  g_intentLeases[];         // 逐票 lease_version
ulong  g_intentGrantSeqs[];      // 逐票 grant_seq（各票不同）
ulong  g_intentEpochs[];         // 逐票 emergency_epoch
bool   g_intentRequested[];      // 逐票是否已发过 CALL_AUTH_REQUEST（重启恢复防重发）
bool   g_intentAuthorized[];     // 逐票是否已消费 CALL_AUTHORIZED
int    g_intentCount = 0;
string g_walBatchId = "";        // WAL 中的批次（若与当前不同批次，重启需 UNKNOWN）
bool   g_recoveryUnknown = false; // 重启后状态不明 → 只核对、不重发、不重授权
int    g_walBatchState = WAL_ST_PREPARED; // 快照中的批次状态
int    g_walExpectedCount = 0;    // 快照声明的预期票数（完整性校验用）
bool   g_walCorrupt = false;      // 快照损坏/不完整 → 整批 UNKNOWN/FROZEN，禁止继续执行

// 方案 C（GPT 整改）：EA 到下单临界点才主动发 CALL_AUTH_REQUEST，调用权由 EA 请求触发。
// g_callAuthRequested 保证同一批次只发一次请求；g_criticalGrantSeq/Epoch/Lease 是请求时的 GRANT 快照。
bool   g_callAuthRequested = false;
ulong  g_criticalGrantSeq = 0;
ulong  g_criticalEpoch = 0;
ulong  g_criticalLease = 0;

// R3: 成交证据 append-only 日志（NDJSON，逐条落地，不被下一批覆盖）。
// 旧 xcat_f3_link_deals.csv 用 FILE_WRITE 覆盖，daemon 不常驻时会丢失证据；
// 新日志每行一条 JSON，含完整归因字段，Python F4 逐条幂等消费（deal_ticket 去重）。
#define DEALS_EVIDENCE_FILE "xcat_f3_deal_evidence.ndjson"
#define DEALS_EVIDENCE_SCHEMA 1
// PR-1E：INOUT（反手/换手）只读审计文件——绝不并入平仓量核销, 仅记录供人工/报警。
// DEAL_ENTRY_INOUT 同时含"原仓退出 + 新仓建立", 无法按整笔计为平仓量; 出现即意味着
// 可能反手, 原批次不应判正常完成（由 daemon 侧 position_gone 兜底 + 本审计告警）。
#define DEALS_INOUT_AUDIT_FILE "xcat_f3_inout_audit.ndjson"

// 下单/deal 收集（联调注入）
bool   g_collect = false;
ulong  g_dealTickets[];
long   g_dealMsc[];
int    g_dealCount = 0;
int    g_expectedDeals = 0;   // P2: 本批 CALL_AUTHORIZED 成功下单数，用作"收齐"判据
ulong  g_deadlineTick = 0;
long   g_pendingSeq = 0;
string g_pendingBatch = "";
datetime g_closeStart = 0;

ENUM_ORDER_TYPE_FILLING FillingMode(string sym) {
   // 与 F5 探针一致：优先 IOC，其次 FOK，最后 RETURN
   long m = SymbolInfoInteger(sym, SYMBOL_FILLING_MODE);
   if((m & SYMBOL_FILLING_IOC) != 0)  return(ORDER_FILLING_IOC);
   if((m & SYMBOL_FILLING_FOK) != 0)  return(ORDER_FILLING_FOK);
   return(ORDER_FILLING_RETURN);
}

bool MakeCloseReq(ulong pos_ticket, MqlTradeRequest &req) {
   if(!PositionSelectByTicket(pos_ticket)) return(false);
   long type = PositionGetInteger(POSITION_TYPE);
   string sym = PositionGetString(POSITION_SYMBOL);
   ZeroMemory(req);
   req.action    = TRADE_ACTION_DEAL;
   req.symbol    = sym;
   req.volume    = PositionGetDouble(POSITION_VOLUME);
   req.type      = (type==POSITION_TYPE_BUY) ? ORDER_TYPE_SELL : ORDER_TYPE_BUY;
   req.price     = (type==POSITION_TYPE_BUY) ? SymbolInfoDouble(sym,SYMBOL_BID)
                                             : SymbolInfoDouble(sym,SYMBOL_ASK);
   req.position  = pos_ticket;
   req.magic     = InpMagic;
   req.type_time = ORDER_TIME_GTC;
   req.type_filling = FillingMode(sym);
   req.comment   = "F3LINK";
   return(true);
}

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
//| GPT P0-2：本地 WAL 持久化每张 ticket 的完整身份                     |
//| 格式(CSV, 每行一票):                                               |
//| batch|ticket|identifier|cid|lease|grant_seq|epoch|requested|authorized|
//| 用 FileFlush 强制落盘；重启按原 cid 恢复，绝不重新生成/重发/重授权。 |
//+------------------------------------------------------------------+
string WalEscape(string s) {
   // batch_id/cid 为 UUID，不含 '|'/换行，直接返回；防御性替换分隔符
   StringReplace(s, "|", "_");
   return(s);
}

// WAL 内容校验和（FNV-1a，与 FNV/CMD checksum 同款原语）
long WalChecksum(string body) {
   uchar buf[];
   int n = StringLen(body);
   ArrayResize(buf, n);
   for(int i = 0; i < n; i++) buf[i] = (uchar)StringGetCharacter(body, i);
   return(Fnv1a64(buf, n));
}

// GPT四轮 P0-2：state 必须是已定义集合之一（防止首行被改成任意值绕过校验）
bool WalStateValid(int st) {
   // PR-1D：WAL_ST_COMPLETED(6) 必须纳入白名单——否则 CMD_BATCH_COMPLETE 写入
   // COMPLETED 后 WalPersistAll 的回读校验(WalValidateFile→WalStateValid)直接失败,
   // 归档永远不执行, 旧 SUBMITTED 冻结无法解除。这是"COMPLETED 无法通过自身校验"根因之一。
   return(st == WAL_ST_PREPARED || st == WAL_ST_GRANTED || st == WAL_ST_FROZEN ||
          st == WAL_ST_REJECTED || st == WAL_ST_UNKNOWN || st == WAL_ST_SUBMITTED ||
          st == WAL_ST_COMPLETED);
}

// GPT五轮 P1-2：严格无符号十进制文本解析——逐字节校验，拒绝空串/非数字/前导符号/
// 前导零（非规范）/溢出。StringToInteger("1x")==1 的宽松行为不再被信任。
bool WalParseUInt(string s, ulong &out) {
   int n = StringLen(s);
   if(n <= 0 || n > 20) return(false);                                  // ulong 最多20位
   if(n > 1 && StringGetCharacter(s, 0) == (ushort)'0') return(false);  // 前导零非规范
   ulong v = 0;
   ulong UMAX = (ulong)-1;
   for(int i = 0; i < n; i++) {
      ushort c = StringGetCharacter(s, i);
      if(c < (ushort)'0' || c > (ushort)'9') return(false);             // 仅允许 '0'..'9'
      ulong d = (ulong)(c - (ushort)'0');
      if(v > (UMAX - d) / 10) return(false);                            // 溢出拒绝
      v = v * 10 + d;
   }
   out = v;
   return(true);
}

// GPT五轮 P1-2：严格有符号十进制文本解析（checksum 可能为负）。仅允许单个可选前导 '-'。
// 用模 2^64 位解释 -v，天然覆盖 long 最小值，不需要 LONG_MIN 常量。
bool WalParseInt(string s, long &out) {
   int n = StringLen(s);
   if(n <= 0 || n > 20) return(false);
   int start = 0;
   bool neg = false;
   if(StringGetCharacter(s, 0) == (ushort)'-') { neg = true; start = 1; }
   if(start >= n) return(false);                                        // 仅 '-'
   if(n - start > 1 && StringGetCharacter(s, start) == (ushort)'0') return(false);
   ulong v = 0;
   ulong LMAX = 0x7FFFFFFFFFFFFFFF;
   ulong cap = neg ? (LMAX + 1) : LMAX;                                 // 负数允许 |long min|
   for(int i = start; i < n; i++) {
      ushort c = StringGetCharacter(s, i);
      if(c < (ushort)'0' || c > (ushort)'9') return(false);
      ulong d = (ulong)(c - (ushort)'0');
      if(v > (cap - d) / 10) return(false);
      v = v * 10 + d;
   }
   if(neg) out = (long)((ulong)0 - v);
   else    out = (long)v;
   return(true);
}

// GPT五轮 P1-2：严格解析小范围无符号整数（state/expected/count/requested/authorized）。
bool WalParseSmall(string s, int maxVal, int &out) {
   ulong v;
   if(!WalParseUInt(s, v)) return(false);
   if(v > (ulong)maxVal) return(false);
   out = (int)v;
   return(true);
}

// GPT四轮 P0-2：checksum 覆盖"完整快照"——首行除 checksum 自身外全部字段 + 全部逐票数据行。
// head = "WAL2|batch|state|expected|count|"（含结尾分隔符，确保字段边界可辨）
string WalHeadForChecksum(string batch, int state, int expected, int count) {
   return(StringFormat("WAL2|%s|%d|%d|%d|", batch, state, expected, count));
}

// 构造完整快照字符串（首行含 batch/state/expected/count/checksum, 其余每行一票）
// outChecksum 输出算好的 checksum（调用方写入首行）
string WalBuildSnapshot(string &outChecksum) {
   string body = "";
   for(int i = 0; i < g_intentCount; i++) {
      body += StringFormat("%s|%I64u|%I64u|%s|%I64u|%I64u|%I64u|%d|%d\n",
         WalEscape(g_walBatchId), g_intentTickets[i], g_intentIdentifiers[i],
         WalEscape(g_intentIds[i]), g_intentLeases[i], g_intentGrantSeqs[i],
         g_intentEpochs[i], g_intentRequested[i] ? 1 : 0, g_intentAuthorized[i] ? 1 : 0);
   }
   // 首行原文（不含 checksum 字段）：batch/state/expected/count 全部纳入校验
   string head = WalHeadForChecksum(WalEscape(g_walBatchId), g_walBatchState,
                                    g_walExpectedCount, g_intentCount);
   outChecksum = IntegerToString(WalChecksum(head + body));
   return(StringFormat("%s%s\n%s", head, outChecksum, body));
}

// GPT四轮 P0-1：WAL 绝对路径（FileOpen 用 MQL5/Files 相对路径，MoveFileExW 是 Win32 需绝对路径）
string WalAbsPath(string fname) {
   return(TerminalInfoString(TERMINAL_DATA_PATH) + "\\MQL5\\Files\\" + fname);
}

// GPT四轮 P0-1：真正的同卷原子替换——MoveFileExW(MOVEFILE_REPLACE_EXISTING|WRITE_THROUGH)，
// 内核一次完成换名，绝不先删正式文件；替换前/中/后崩溃最多留下完整旧文件 + 完整 TMP。
// 替换失败时保留 TMP（不删），供 OnInit 的崩溃窗口检测进入 UNKNOWN/FROZEN。
bool WalReplaceAtomic() {
   string src = WalAbsPath(WAL_TMP);
   string dst = WalAbsPath(WAL_FILE);
   if(!MoveFileExW(src, dst, MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH)) {
      Print("F3LINK: WAL 原子替换失败（保留TMP供重启检测） err=", GetLastError());
      return(false);
   }
   return(true);
}

// GPT三轮+四轮：临时文件写完整快照 → FileFlush → 整体校验 → 同卷原子替换。
// 任何一步失败都返回 false（fail-closed），调用方必须据此禁止发布 ACK/命令。
bool WalPersistAll() {
   string chk = "";
   string snap = WalBuildSnapshot(chk);

   // 1) 写临时快照（先删旧 tmp；tmp 不是权威文件，删失败即 fail-closed）
   if(FileIsExist(WAL_TMP) && !FileDelete(WAL_TMP)) {
      Print("F3LINK: WAL 旧 tmp 清理失败 err=", GetLastError());
      return(false);
   }
   int fh = FileOpen(WAL_TMP, FILE_WRITE|FILE_TXT|FILE_ANSI);
   if(fh == INVALID_HANDLE) {
      Print("F3LINK: WAL tmp 写入失败 err=", GetLastError());
      return(false);
   }
   // 真机回归修复(v2.41)：FileWrite(FILE_TXT) 会在 snap 末尾自动追加一个 \r\n，
   // 而 snap 的 body 最后一行已带 \n → 文件尾部多出一个空行。第六轮删除短行 skip 后，
   // WalValidateRecord 把这个由 FileWrite 自己产生的空行判为非法 → 落盘永远失败。
   // FileWriteString 只写原始字符串、不追加换行，与 Python SimEA 的 f.write(snapshot)
   // 逐字节同构；snap 自身已含完整换行，校验端按 line+"\n" 重建 body 仍一致。
   uint wrote = FileWriteString(fh, snap);
   FileFlush(fh);
   FileClose(fh);
   if(wrote <= 0) {
      Print("F3LINK: WAL tmp FileWrite 失败 wrote=", wrote, " err=", GetLastError());
      return(false);
   }

   // 2) 回读临时快照做完整性校验（不载入内存，避免校验过程污染当前状态）
   if(!WalValidateFile(WAL_TMP, false)) {
      int dfh = FileOpen(WAL_TMP, FILE_READ|FILE_BIN);
      long actualBytes = (dfh == INVALID_HANDLE) ? -1 : (long)FileSize(dfh);
      if(dfh != INVALID_HANDLE) FileClose(dfh);
      Print("F3LINK: WAL tmp 完整性校验失败, 不替换正式文件（fail-closed）",
            " batch=",g_walBatchId,
            " intentCount=",g_intentCount,
            " expectedCount=",g_walExpectedCount,
            " snapshotChars=",StringLen(snap),
            " fileBytes=",actualBytes,
            " buildChecksum=",chk,
            " state=",g_walBatchState);
      return(false);
   }

   // 3) GPT四轮 P0-1：同卷原子替换（不删旧正式文件）
   if(!WalReplaceAtomic()) return(false);
   return(true);
}

// PR-1E：从 marker 文件读取其绑定的 batch_id。
// marker 格式: "<PREFIX><batch>|<reason>"。读取首段, 严格取 PREFIX 之后的 batch 字段。
// 返回 "" 表示文件不存在/格式不符/无 batch（旧格式 marker 一律视为无 batch → 保守不采信）。
string WalReadMarkerBatch(string path, string prefix) {
   if(!FileIsExist(path)) return("");
   int fh = FileOpen(path, FILE_READ|FILE_TXT|FILE_ANSI);
   if(fh == INVALID_HANDLE) return("");
   string first = FileReadString(fh);
   FileClose(fh);
   int p = StringFind(first, prefix);
   if(p != 0) return("");                        // 必须以 prefix 开头
   string rest = StringSubstr(first, StringLen(prefix));
   int bar = StringFind(rest, "|");              // batch 后有 '|' 分隔 reason（可无）
   string batch = (bar < 0) ? rest : StringSubstr(rest, 0, bar);
   return(StringLen(batch) >= 8 ? batch : "");   // batch 至少 8 字符, 否则视为无效
}

// PR-1E：按批次唯一命名的归档路径——每批一份 .done, 绝不覆盖/删除旧批次证据。
string WalArchivePath(string batch) {
   return(WAL_FILE + "." + batch + WAL_ARCHIVE_SUFFIX);
}

// PR-1F：复用既有归档前必须证明它本身是同批 COMPLETED 快照。
// WalValidateFile 只证明格式/checksum 合法，不代表业务状态已完成；
// 否则同批旧 PREPARED/GRANTED .done 会被错误提升为最终态。
bool WalArchiveIsCompletedForBatch(string fname, string expected_batch) {
   if(StringLen(expected_batch) < 8 || !WalValidateFile(fname, false)) return(false);
   int fh = FileOpen(fname, FILE_READ|FILE_TXT|FILE_ANSI);
   if(fh == INVALID_HANDLE) return(false);
   string header = FileReadString(fh);
   FileClose(fh);
   string hf[];
   if(StringSplit(header, '|', hf) != 6) return(false);
   int state = -1;
   if(hf[0] != "WAL2" || hf[1] != expected_batch ||
      !WalParseSmall(hf[2], WAL_ST_COMPLETED, state)) return(false);
   return(state == WAL_ST_COMPLETED);
}

// PR-1D/PR-1E：写"归档完成"标记, 内容绑定 batch_id（"F3_ARCHIVE_DONE|<batch>"）。
// 语义：它一旦存在且 batch 与合法 .done 快照一致, 即为"本批已完成归档"的权威终态证据,
// 只优先于"同一批次"的 freeze marker 残留。幂等（同 batch）。
bool WalSetDoneMarker(string batch) {
   string oldBatch = WalReadMarkerBatch(WAL_DONE_MARKER, WAL_DONE_PREFIX);
   if(oldBatch == batch && batch != "") return(true);   // 幂等：同批已完成
   int fh = FileOpen(WAL_DONE_MARKER, FILE_WRITE|FILE_TXT|FILE_ANSI);
   if(fh == INVALID_HANDLE) {
      Print("F3LINK: 归档完成标记写入失败 err=", GetLastError());
      return(false);
   }
   FileWriteString(fh, WAL_DONE_PREFIX + batch);
   FileFlush(fh);
   FileClose(fh);
   return(true);
}

bool WalHasDoneMarker() { return(FileIsExist(WAL_DONE_MARKER)); }

// PR-1E：判断"某一批次已归档完成"终态——三方严格一致才成立：
//   ① done marker 的 batch == expected_batch
//   ② 按批次归档文件 <WAL_FILE>.<batch>.done 存在且通过完整快照校验(checksum+state)
//   ③ 归档快照首行 batch == expected_batch（WalValidateFile 内部已按首行 batch 校验逐票行,
//      这里再显式读一次首行比对, 防止 marker 与归档内容张冠李戴）
// 任一项不符 → false：绝不用旧批次的完成证据清除当前批次的冻结标记。
bool WalArchiveFinalized(string expected_batch) {
   if(StringLen(expected_batch) < 8) return(false);
   string markerBatch = WalReadMarkerBatch(WAL_DONE_MARKER, WAL_DONE_PREFIX);
   if(markerBatch != expected_batch) return(false);
   string dst = WalArchivePath(expected_batch);
   if(!FileIsExist(dst)) return(false);
   // ③ 必须同时满足 checksum 合法、batch 相同、state=COMPLETED。
   return(WalArchiveIsCompletedForBatch(dst, expected_batch));
}

// PR-1E：幂等补清归档后应消失的残留——但冻结标记只清"同一批次"的残留。
// 关键：传入 done_batch, 仅当 freeze marker 的 batch == done_batch 才删除;
// 否则（freeze 属于当前正在执行的新批次）保留冻结, 绝不误清。
void WalClearStaleAfterArchive(string done_batch) {
   if(FileIsExist(WAL_TMP)) FileDelete(WAL_TMP);
   if(FileIsExist(WAL_FREEZE_MARKER)) {
      string fzBatch = WalReadMarkerBatch(WAL_FREEZE_MARKER, WAL_FREEZE_PREFIX);
      if(done_batch != "" && fzBatch == done_batch) {
         if(!FileDelete(WAL_FREEZE_MARKER))
            Print("F3LINK: 归档后同批冻结标记清理失败 err=", GetLastError(),
                  "（done marker 已落, 重启据终态证据判 IDLE, 不误冻结）");
      } else {
         Print("F3LINK: 保留冻结标记——其 batch=", fzBatch,
               " 与已归档 batch=", done_batch, " 不一致（新批次冻结优先, 绝不被旧终态清除）");
      }
   }
}

//+------------------------------------------------------------------+
//| 1.8A/PR-1D/PR-1E：F4 核销完成后受控收口 WAL（幂等、批次隔离）        |
//| 前置：调用方已用 MT5 真实成交+持仓证明本批全部平掉。本函数只做状态 |
//| 清理，绝不调用任何交易函数。                                       |
//| 严格顺序（修复状态分裂）：                                         |
//|   写 COMPLETED 快照→校验→按批次归档(.done)→落 done marker(batch)    |
//|   →只清同批残留 TMP/冻结标记→内存回 IDLE。                          |
//| PR-1E：归档文件按 batch 唯一命名, 绝不删除旧批次归档（历史证据保留）。|
//| 重试时若目标归档已存在且同批合法 → 幂等跳过 FileMove。              |
//+------------------------------------------------------------------+
bool WalArchiveCompleted() {
   string batch = g_walBatchId;
   if(StringLen(batch) < 8) {
      Print("F3LINK: CMD_BATCH_COMPLETE 拒绝——当前无有效 WAL batch（fail-closed）");
      return(false);
   }
   string dst = WalArchivePath(batch);
   // 0) 幂等：本批已完成终态（done marker + 合法同批 .done）→ 只补清同批残留, 不重复归档
   if(WalArchiveFinalized(batch)) {
      WalClearStaleAfterArchive(batch);
      Print("F3LINK: CMD_BATCH_COMPLETE 幂等命中 batch=", batch, "——归档已完成, 幂等补清同批残留");
      return(true);
   }
   // 1) 把内存 WAL 状态推进到 COMPLETED 并落盘（带完整逐票身份，供审计）
   g_walBatchState = WAL_ST_COMPLETED;
   if(!WalPersistAll()) {
      Print("F3LINK: COMPLETE WAL 落盘失败 — 不归档、不回 IDLE（fail-closed）");
      return(false);
   }
   // 2) 归档正式 WAL：按 batch 唯一命名，绝不删除任何旧批次归档（可追溯身份证据）。
   //    若目标归档已存在：仅当它本就是本批合法 COMPLETED 快照时幂等跳过；否则拒绝覆盖。
   if(FileIsExist(dst)) {
      if(!WalArchiveIsCompletedForBatch(dst, batch)) {
         Print("F3LINK: 目标归档存在但不是同批 COMPLETED 快照, 拒绝覆盖/收口 batch=", batch);
         return(false);
      }
      // 存在且确为同批 COMPLETED：视为上次崩在 done marker 之前，跳过 FileMove。
      Print("F3LINK: 归档已存在且合法, 幂等跳过 FileMove batch=", batch);
   } else {
      if(!FileIsExist(WAL_FILE)) {
         Print("F3LINK: 归档目标与源 WAL 均不存在, 无法收口 batch=", batch, "（fail-closed）");
         return(false);
      }
      if(!FileMove(WAL_FILE, dst)) {
         Print("F3LINK: WAL 归档改名失败 err=", GetLastError(),
               "（WAL 已是 COMPLETED，重启不会冻结，但需人工核实归档）");
         return(false);
      }
   }
   // 3) 【状态分裂修复关键】归档成功后立即落绑定 batch 的 done marker。
   if(!WalSetDoneMarker(batch)) {
      Print("F3LINK: done marker 落盘失败——.done 已归档但终态证据未立, 保持告警, 不伪装成功");
      return(false);
   }
   // 4) 清 TMP 与"同批"冻结标记（终态已立；失败由重启幂等补清兜底）
   WalClearStaleAfterArchive(batch);
   return(true);
}

// 内联重置到 IDLE（EA 内无独立 ResetToIdle，沿用 CMD_REVOKE 的内联风格）
void ResetExecutorToIdle() {
   g_state = "IDLE";
   g_batchId = "";
   g_walBatchId = "";
   g_walBatchState = WAL_ST_PREPARED;
   g_walExpectedCount = 0;
   g_recoveryUnknown = false;
   g_walCorrupt = false;
   g_callAuthRequested = false;
   g_grantSeq = 0;
   ArrayResize(g_intentIds, 0);
   ArrayResize(g_intentTickets, 0);
   ArrayResize(g_intentIdentifiers, 0);
   ArrayResize(g_intentLeases, 0);
   ArrayResize(g_intentGrantSeqs, 0);
   ArrayResize(g_intentEpochs, 0);
   ArrayResize(g_intentRequested, 0);
   ArrayResize(g_intentAuthorized, 0);
   g_intentCount = 0;
}

// GPT 八轮补充：冻结标记读写——与 WAL 文件正交的"曾冻结"持久化事实。
// CMD8/EMERGENCY 收到后, 在内存置 FROZEN 的同时写本标记（一次极小的单行写入,
// 成功率远高于需要 5 步的 WalPersistAll）。重启时 WalRestore 之前先查本标记:
// 存在 → 无条件 FROZEN+UNKNOWN, 不采信旧 WAL 的 GRANTED/PREPARED 快照。
// 人工恢复流程：先删除本标记 + 清 WAL 现场 → 重启方可解除。
bool WalSetFreezeMarker() {
   // PR-1E：冻结标记绑定当前批次。若已存在且属于"其他批次", 绝不能被旧标记幂等吞掉——
   // 那会让新批次的冻结事实丢失（旧批次标记被视为幂等命中, 内容 batch 与新批不符）。
   // 处理：读取现有 batch; 相同→幂等返回; 不同→覆盖为当前批次（新冻结事实优先）。
   string want = g_walBatchId;
   if(StringLen(want) < 8) want = g_pendingBatch;  // 兜底绑定当前正在处理的批次
   if(FileIsExist(WAL_FREEZE_MARKER)) {
      string oldBatch = WalReadMarkerBatch(WAL_FREEZE_MARKER, WAL_FREEZE_PREFIX);
      if(oldBatch == want && want != "") return(true);
   }
   int fh = FileOpen(WAL_FREEZE_MARKER, FILE_WRITE|FILE_TXT|FILE_ANSI);
   if(fh == INVALID_HANDLE) {
      Print("F3LINK: 冻结标记写入失败 err=", GetLastError(),
            " — 冻结事实仅存内存; 依赖 DB fence 兜底（worker 侧不会重新授权）");
      return(false);
   }
   // 格式: F3_FREEZE|<batch>|<reason>；reason 无 '|'，仅作人读诊断，不参与判定。
   FileWriteString(fh, WAL_FREEZE_PREFIX + want + "|persistent freeze marker");
   FileFlush(fh);
   FileClose(fh);
   Print("F3LINK: 冻结标记已落盘 batch=", want, " → 重启将无条件 FROZEN+UNKNOWN");
   return(true);
}

bool WalHasFreezeMarker() {
   return(FileIsExist(WAL_FREEZE_MARKER));
}

// GPT六轮 P2：单条 WAL 数据行严格校验——空行/短行/字段数≠9/非法数字/混批一律拒绝。
// 只做格式与合法性校验，输出拆分字段 f[] 供调用方判重/载入；绝不跳过或修补异常行。
bool WalValidateRecord(const string line, const string batch, string &f[]) {
   if(StringLen(line) == 0) return(false);                  // 空行拒绝
   int cnt = StringSplit(line, '|', f);
   if(cnt != 9) return(false);                              // 少于/多于 9 字段拒绝
   if(f[0] != batch) return(false);                         // 逐票 batch 必须一致（防混批）
   ulong tk = 0, ident = 0, lease = 0, gseq = 0, epoch = 0;
   int req = 0, aut = 0;
   // 数字字段严格解析（拒绝 1x/空/负数/溢出/前导零/非法字符）
   if(!WalParseUInt(f[1], tk) || !WalParseUInt(f[2], ident) ||
      !WalParseUInt(f[4], lease) || !WalParseUInt(f[5], gseq) || !WalParseUInt(f[6], epoch) ||
      !WalParseSmall(f[7], 1, req) || !WalParseSmall(f[8], 1, aut)) return(false);
   if(StringLen(f[3]) < 8 || tk == 0 || ident == 0 ||
      (req != 0 && req != 1) || (aut != 0 && aut != 1)) return(false);
   return(true);
}

// 校验一个 WAL 文件的完整性与字段合法性（GPT四轮 P0-2：整体校验）。
// 校验范围：首行 batch/state/expected/count + 全部逐票行，checksum 覆盖完整快照。
// loadIntoMemory=true 时把数据载入全局数组；false 时只校验不载入。
// 返回 true = 完整合法；false = 缺行/重复票/坏 checksum/字段非法/非法 state/文件不存在。
bool WalValidateFile(string fname, bool loadIntoMemory) {
   int fh = FileOpen(fname, FILE_READ|FILE_TXT|FILE_ANSI);
   if(fh == INVALID_HANDLE) return(false);
   string header = FileReadString(fh);
   string hf[];
   int hc = StringSplit(header, '|', hf);
   if(hc != 6 || hf[0] != "WAL2") { FileClose(fh); return(false); }
   // 首行 batch 必须是合法长度（UUID 36；防御被清空或截短）
   if(StringLen(hf[1]) < 8) { FileClose(fh); return(false); }
   // GPT五轮 P1-2：所有数字字段严格解析原始文本（拒绝 1x/空/负数/溢出/非法字符）。
   int st = 0, expected = 0, declared = 0;
   long chk = 0;
   // PR-1D：state 上限必须是 WAL_ST_COMPLETED(6) 而非 WAL_ST_SUBMITTED(5)——
   // 否则含 COMPLETED 的归档 WAL 被此解析拒绝, 与 WalStateValid 白名单形成双重封锁。
   if(!WalParseSmall(hf[2], WAL_ST_COMPLETED, st) ||
      !WalParseSmall(hf[3], MAX_BATCH_TICKETS, expected) ||
      !WalParseSmall(hf[4], MAX_BATCH_TICKETS, declared) ||
      !WalParseInt(hf[5], chk)) { FileClose(fh); return(false); }
   // GPT四轮 P0-2：state 必须是已定义集合；batch/expected/count 统一校验
   if(!WalStateValid(st)) { FileClose(fh); return(false); }
   if(expected < 0 || declared != expected) { FileClose(fh); return(false); }

   string body = "";
   ulong tids[];                 // GPT四轮：按数值判重（"01"/"1" 不能绕过）
   int n = 0;
   while(!FileIsEnding(fh)) {
      string line = FileReadString(fh);
      // GPT六轮 P2：每一条实际读取的数据行都必须满足完整 9 字段格式。
      // 空行/短行/字段多余或缺失/非法数字/混批 → 整批校验失败，绝不跳过、不修补。
      string f[];
      if(!WalValidateRecord(line, hf[1], f)) { FileClose(fh); return(false); }
      // 注意：异常行已直接返回 false；只有完整合法行才纳入 body（checksum 输入）。
      body += line + "\n";
      string cid = f[3];
      ulong tk = 0, ident = 0, lease = 0, gseq = 0, epoch = 0;
      int req = 0, aut = 0;
      // 复用已通过严格解析的字段（WalValidateRecord 已校验，这里必然成功）
      WalParseUInt(f[1], tk); WalParseUInt(f[2], ident);
      WalParseUInt(f[4], lease); WalParseUInt(f[5], gseq); WalParseUInt(f[6], epoch);
      WalParseSmall(f[7], 1, req); WalParseSmall(f[8], 1, aut);
      // 重复 ticket（数值判重）
      for(int j = 0; j < n; j++) if(tids[j] == tk) { FileClose(fh); return(false); }
      ArrayResize(tids, n+1);
      tids[n] = tk;
      if(loadIntoMemory) {
         ArrayResize(g_intentIds, n+1);
         ArrayResize(g_intentTickets, n+1);
         ArrayResize(g_intentIdentifiers, n+1);
         ArrayResize(g_intentLeases, n+1);
         ArrayResize(g_intentGrantSeqs, n+1);
         ArrayResize(g_intentEpochs, n+1);
         ArrayResize(g_intentRequested, n+1);
         ArrayResize(g_intentAuthorized, n+1);
         g_intentTickets[n]      = tk;
         g_intentIdentifiers[n]  = ident;
         g_intentIds[n]          = cid;
         g_intentLeases[n]       = lease;
         g_intentGrantSeqs[n]    = gseq;
         g_intentEpochs[n]       = epoch;
         g_intentRequested[n]    = (req == 1);
         g_intentAuthorized[n]   = (aut == 1);
      }
      n++;
   }
   FileClose(fh);
   if(n != expected) return(false);            // 缺行/多行：batch_id/expected/count 统一校验
   // GPT五轮 P1-2：checksum 必须与实际接受的"原始规范字段文本"一致——
   // 用原始 hf[1..4] 重组头部文本（这些字段已通过严格解析被证明是规范数字文本），
   // 而非用转换后的数值重新格式化；任何 1x/空/前导零/溢出都已在上面被拒，不能"洗白"后通过。
   string head = "WAL2|" + hf[1] + "|" + hf[2] + "|" + hf[3] + "|" + hf[4] + "|";
   if(WalChecksum(head + body) != chk) return(false);
   if(loadIntoMemory) {
      g_walBatchId = hf[1];
      g_walBatchState = st;
      g_walExpectedCount = expected;
      g_intentCount = n;
   }
   return(true);
}

// EA 重启恢复：同时检查正式 WAL 与 TMP（GPT四轮 P0-1 崩溃窗口检测）。
//  - 正式缺失 + TMP 存在（替换前/中崩溃）：不得当作"无 WAL"，整批 UNKNOWN/FROZEN；
//    若 TMP 自身合法则载入其逐票身份按 UNKNOWN 保留，供 F4 对账，绝不重开请求入口。
//  - TMP 存在 + 正式存在（替换失败残留）：同样 UNKNOWN/FROZEN，以 TMP 完整快照为身份来源。
//  - 仅正式存在且完整：按首行 state 精确恢复。
// 任何损坏 → g_walCorrupt=true。返回恢复的 ticket 数（0=无 WAL 或损坏）。
int WalRestore() {
   bool mainExists = FileIsExist(WAL_FILE);
   bool tmpExists  = FileIsExist(WAL_TMP);

   if(!mainExists && !tmpExists) return(0);   // 真无 WAL = 无未完成批次

   if(tmpExists) {
      // 原子替换失败/崩溃窗口：正式可能缺失或过时，TMP 是最后一次完整快照。
      // GPT四轮 P0-1：绝不能当作"没有批次"，一律 UNKNOWN/FROZEN，只走 F4 对账。
      bool tmpOk = WalValidateFile(WAL_TMP, true);
      g_walCorrupt = true;
      g_walBatchState = WAL_ST_UNKNOWN;
      Print("F3LINK: WAL 检测到未完成替换（正式缺失或TMP残留）→ 整批 UNKNOWN/FROZEN（tmpOk=",
            tmpOk ? "true" : "false", "）");
      return(tmpOk ? g_intentCount : 0);
   }

   if(!WalValidateFile(WAL_FILE, true)) {
      g_walCorrupt = true;
      g_walBatchState = WAL_ST_UNKNOWN;
      Print("F3LINK: WAL 快照损坏/不完整 → 整批 UNKNOWN/FROZEN（fail-closed, 不跳过坏行）");
      return(0);
   }
   return(g_intentCount);
}

// 查某 ticket 的本地持久化身份索引；返回 -1 表示无
int FindIntentIndex(ulong tk) {
   for(int i = 0; i < g_intentCount; i++)
      if(g_intentTickets[i] == tk) return(i);
   return(-1);
}

// R3: 用稳定身份 DEAL_POSITION_ID 反查本批 intent（不能假设 ticket==identifier）。
int FindIntentByIdentifier(ulong ident) {
   for(int i = 0; i < g_intentCount; i++)
      if(g_intentIdentifiers[i] == ident) return(i);
   return(-1);
}

// R3: 追加一条成交证据到 NDJSON（append-only，写后 FileFlush）。
// 每笔 deal 独立记录；即使 g_collect 窗口关闭，真实成交仍可核销。
void AppendDealEvidence(ulong dealTicket, long dealTimeMsc, long dealEntry,
                        long dealType, double dealVolume, long dealPositionId,
                        ulong dealOrder, int intentIdx) {
   int fh = FileOpen(DEALS_EVIDENCE_FILE, FILE_READ|FILE_WRITE|FILE_TXT|FILE_ANSI|FILE_CSV, '\n');
   if(fh == INVALID_HANDLE) return;
   FileSeek(fh, 0, SEEK_END);   // append-only：绝不覆盖
   string cid = (intentIdx >= 0 && intentIdx < g_intentCount) ? g_intentIds[intIdx] : "";
   ulong tk = (intentIdx >= 0 && intentIdx < g_intentCount) ? g_intentTickets[intIdx] : 0;
   string line = StringFormat(
      "{\"schema\":%d,\"batch\":\"%s\",\"intent\":\"%s\",\"ticket\":%I64u,"
      "\"identifier\":%I64u,\"deal\":%I64u,\"order\":%I64u,\"posid\":%I64u,"
      "\"time_msc\":%I64d,\"entry\":%d,\"type\":%d,\"volume\":%.8f}",
      DEALS_EVIDENCE_SCHEMA, g_pendingBatch, cid, tk, dealPositionId,
      dealTicket, dealOrder, dealPositionId, dealTimeMsc, (int)dealEntry,
      (int)dealType, dealVolume);
   FileWrite(fh, line);
   FileWrite(fh, "\n");
   FileFlush(fh);              // 崩溃前落地
   FileClose(fh);
}

// PR-1E：INOUT 反手成交只读审计（append-only）。记录 deal_ticket/position_identifier/
// deal_volume/entry/batch/cid；绝不并入 DEALS_EVIDENCE_FILE 的平仓量核销。
bool AppendInoutAudit(ulong dealTicket, long dealTimeMsc, long dealEntry,
                       long dealType, double dealVolume, long dealPositionId,
                       int intentIdx) {
   int fh = FileOpen(DEALS_INOUT_AUDIT_FILE, FILE_READ|FILE_WRITE|FILE_TXT|FILE_ANSI|FILE_CSV, '\n');
   if(fh == INVALID_HANDLE) {
      Print("F3LINK: INOUT 审计文件无法打开 err=", GetLastError());
      return(false);
   }
   FileSeek(fh, 0, SEEK_END);
   string cid = (intentIdx >= 0 && intentIdx < g_intentCount) ? g_intentIds[intentIdx] : "";
   string line = StringFormat(
      "{\"schema\":%d,\"kind\":\"INOUT\",\"batch\":\"%s\",\"intent\":\"%s\","
      "\"identifier\":%I64u,\"deal\":%I64u,\"entry\":%d,\"type\":%d,"
      "\"volume\":%.8f,\"time_msc\":%I64d}",
      DEALS_EVIDENCE_SCHEMA, g_pendingBatch, cid, dealPositionId,
      dealTicket, (int)dealEntry, (int)dealType, dealVolume, dealTimeMsc);
   uint n1 = FileWrite(fh, line);
   uint n2 = FileWrite(fh, "\n");
   FileFlush(fh);
   FileClose(fh);
   bool ok = (n1 > 0 && n2 > 0);
   if(!ok) Print("F3LINK: INOUT 审计写入失败 deal=", dealTicket, " err=", GetLastError());
   else Print("F3LINK: ⚠ INOUT 反手成交已审计 deal=", dealTicket,
              " identifier=", dealPositionId, " volume=", dealVolume,
              "（不计入平仓量, 本批转 FROZEN/UNKNOWN 待人工核实）");
   return(ok);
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
//| 方案 C：EA 到下单临界点主动发 CALL_AUTH_REQUEST(11)                  |
//| 携带本地持久化的 GRANT 快照 + 每 ticket 的 client_intent_id，        |
//| 由 worker 在 BEGIN IMMEDIATE 事务中裁决调用权（谁触发授权=EA）。      |
//| 同一批次只发一次（g_callAuthRequested 防重复）。                     |
//+------------------------------------------------------------------+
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
      if((long)PositionGetInteger(POSITION_MAGIC) != InpMagic) return(false);  // magic 隔离
      if((ulong)PositionGetInteger(POSITION_IDENTIFIER) != g_intentIdentifiers[i]) return(false); // 真实 identifier 匹配
   }
   return(true);
}

bool SendCallAuthRequest() {
   if(g_state != "GRANTED") return(false);
   if(g_callAuthRequested) return(false);
   if(g_grantSeq == 0) return(false);
   if(g_state == "FROZEN") return(false);
   // GPT P1-1：先整批预检，全通过才发一次 CALL_AUTH_REQUEST
   if(!PreflightBatch()) {
      Print("F3LINK: 整批预检失败, 拒绝发 CALL_AUTH_REQUEST（fail-closed）");
      return(false);
   }
   XCAckItem items[]; ArrayResize(items, g_intentCount);
   for(int i = 0; i < g_intentCount; i++) {
      ZeroMemory(items[i]);
      items[i].position_ticket     = g_intentTickets[i];
      items[i].position_identifier = g_intentIdentifiers[i];   // P0-3：真实 identifier，不再 = ticket
      items[i].lease_version       = g_intentLeases[i];        // P0-3：逐票 lease
      items[i].grant_seq           = g_intentGrantSeqs[i];     // P0-3：逐票 grant_seq
      items[i].fence_epoch_checked = g_intentEpochs[i];        // P0-3：逐票 epoch
      items[i].submit_intent_state = SUBMIT_INTENT_GRANTED;    // 意图已登记，不等于可下单
      StrToArr(items[i].client_intent_id, BATCH_ID_BYTES, g_intentIds[i]);
   }
   g_criticalGrantSeq = g_grantSeq;      // header 批次值（兼容校验）
   g_criticalEpoch    = g_grant_emergency_epoch;
   g_criticalLease    = g_leaseVersion;
   // GPT三轮 P0-1：先标记 requested 并 WAL 落盘成功，才允许发布 ACK 11。
   // 若先发 ACK 再落盘，EA 在两者间崩溃 → worker 已授权但 EA 重启无请求记录 → 破坏 UNKNOWN 语义。
   for(int i = 0; i < g_intentCount; i++) g_intentRequested[i] = true;
   if(!WalPersistAll()) {
      // 落盘失败：回滚内存标记，绝不发布 ACK，fail-closed
      for(int i = 0; i < g_intentCount; i++) g_intentRequested[i] = false;
      Print("F3LINK: CALL_AUTH_REQUEST 前 WAL 落盘失败, 拒绝发 ACK11（fail-closed）");
      return(false);
   }
   bool ok = WriteAck(ACK_CALL_AUTH_REQUEST, g_batchId, items, g_intentCount);
   if(ok) {
      g_callAuthRequested = true;
      Print("F3LINK: 临界点发出 CALL_AUTH_REQUEST batch=", g_batchId,
            " tickets=", g_intentCount, " (逐票真实身份, WAL 已先落盘)");
   }
   return(ok);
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
//| 生成 EA 侧 client_intent_id（P1-5: 不可预测 128-bit,36 字节 UUIDv4）|
//| 混合 4 路独立随机源 + MathRand 序列, 不再用"时间+ticket"可预测格式。|
//| 注意: MQL5 无 CSPRNG; 本实现满足"不可预测唯一 ID"用于意图幂等键,   |
//| 私钥/签名场景不依赖此值（服务器侧 fail-closed + DB 去重才是权威）。|
//+------------------------------------------------------------------+
string GenClientIntentId(long ticket) {
   // 每次调用重置随机种子: tick 计数 ^ 时间 ^ ticket ^ 上一轮残留, 提升不可预测性
   uint seed = (uint)(GetTickCount64() ^ ((ulong)TimeCurrent() * 2654435761UL) ^ ((ulong)ticket << 13) ^ (uint)MathRand());
   MathSrand(seed);
   uint a = ((uint)MathRand() << 16) ^ (uint)MathRand();
   uint b = ((uint)MathRand() << 16) ^ (uint)MathRand();
   uint c = ((uint)MathRand() << 16) ^ (uint)MathRand();
   uint d = ((uint)MathRand() << 16) ^ (uint)MathRand();
   // UUIDv4 变体: 第 13 位 nibble=4, 第 17 位 nibble ∈ {8,9,a,b}
   b = (b & 0xFFFF0FFF) | 0x00004000;
   c = (c & 0x0FFFFFFF) | 0x80000000;
   return(StringFormat("%08x-%04x-%04x-%04x-%08x%04x",
      a, (ushort)(b >> 16), (ushort)(b & 0xFFFF),
      (ushort)(c >> 16), (ushort)(c & 0xFFFF), (ushort)(d >> 16)));
}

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

//+------------------------------------------------------------------+
//| 命令处理（三阶段 EA 侧状态机, 不下单）                              |
//+------------------------------------------------------------------+
void HandleCommand(XCBatchHeader &h, XCBatchTicket &tickets[], int count) {
   // §7.4: 旧命令拒绝（可重发 ACK, 但不重复执行）
   if(h.command_seq <= g_lastAppliedSeq) {
      // 50ms 轮询本次数暴涨：同一 stale seq 只打印一次（GPT 裁决：正常轮询不写日志）
      if(g_lastStaleLoggedSeq != h.command_seq) {
         Print("F3: stale command_seq=", (long)h.command_seq, " <= last=", (long)g_lastAppliedSeq, ", skip");
         g_lastStaleLoggedSeq = h.command_seq;
      }
      return;
   }

   XCAckItem items[]; ArrayResize(items, count);
   // 防御：ArrayResize 不保证清零，任何分支（含 dry-run 占位票据 / skip）写出前必须确定值
   for(int z = 0; z < count; z++) ZeroMemory(items[z]);
   string bid = ArrToStr(h.batch_id, BATCH_ID_BYTES);

   //+----------------------------------------------------------------+
   //| 1.8A：CMD_BATCH_COMPLETE —— 必须在 FrozenGateReject 之前。      |
   //| 只有 F4 已用真实成交+持仓证明本批全部平掉才发此命令。它能在      |
   //| FROZEN/UNKNOWN 下执行（否则旧 SUBMITTED WAL 永远无法自动收口）。|
   //| 严格边界：batch_id 必须与 WAL/当前批一致；不下单、不接收新批、   |
   //| 不重置其他未完成 WAL；归档失败不伪装成功。                       |
   //+----------------------------------------------------------------+
   if(h.command_type == CMD_BATCH_COMPLETE) {
      string walBid = g_walBatchId;
      if(walBid == "") walBid = g_batchId;
      // batch_id 必须与 WAL 完全一致；完全无 WAL 时拒绝（不能凭空收口）。
      if(walBid == "" || bid != walBid) {
         WriteAck(ACK_STALE_REJECT, bid, items, 0);
         Print("F3LINK: CMD_BATCH_COMPLETE 拒绝 batch=", bid,
               " 与 WAL batch=", walBid, " 不一致（或无 WAL）");
         g_lastAppliedSeq = h.command_seq;
         return;
      }
      if(WalArchiveCompleted()) {
         ResetExecutorToIdle();
         WriteAck(ACK_RECEIVED, bid, items, 0);
         Print("F3LINK: CMD_BATCH_COMPLETE batch=", bid, " → WAL 已归档、EA 回 IDLE");
      } else {
         // 归档失败：保持现状 fail-closed，回 FENCE_REJECT 让 worker 知道需人工核实
         WriteAck(ACK_FENCE_REJECT, bid, items, 0);
         Print("F3LINK: CMD_BATCH_COMPLETE batch=", bid, " 归档失败 → 未解除（fail-closed）");
      }
      g_lastAppliedSeq = h.command_seq;
      return;
   }

   // GPT 七轮 P0：最早入口统一冻结门禁——必须在任何 WAL 创建/截断/覆盖/初始化之前。
   // 覆盖 EXECUTE_BATCH / GRANT / REVOKE / CALL_AUTHORIZED / EMERGENCY / 等所有命令。
   // 注意：CMD_BATCH_COMPLETE 已在门禁之前单独处理（它是唯一的解冻收口入口）。
   if(FrozenGateReject(h, count)) return;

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
      return;
   }

   if(h.command_type == CMD_GRANT) {
      // 阶段②：持久化 GRANT（含签发时 emergency_epoch）, 仍不得下单
      // GPT P0-3：逐票读取 f3_* 真值（grant_seq/lease/epoch 各票不同），不假定批次 max。
      g_grant_emergency_epoch = h.emergency_epoch;
      g_grantSeq = h.grant_seq;
      for(int i = 0; i < count; i++) {
         ZeroMemory(items[i]);
         items[i].position_ticket     = tickets[i].position_ticket;
         items[i].position_identifier = tickets[i].position_identifier;
         items[i].lease_version       = h.lease_version;
         items[i].grant_seq           = h.grant_seq;
         items[i].fence_epoch_checked = h.emergency_epoch;
         int k = FindIntentIndex(tickets[i].position_ticket);
         if(k >= 0) {
            g_intentGrantSeqs[k] = tickets[i].f3_grant_seq;
            g_intentLeases[k]    = tickets[i].f3_lease_version;
            g_intentEpochs[k]    = tickets[i].f3_emergency_epoch;
            g_intentIdentifiers[k] = tickets[i].position_identifier;
         }
      }
      // GPT三轮：GRANT 身份落盘失败 fail-closed, 不回 GRANTED、不推进 seq。
      g_walBatchState = WAL_ST_GRANTED;
      if(!WalPersistAll()) {
         WriteAck(ACK_FENCE_REJECT, bid, items, 0);
         Print("F3LINK: GRANT WAL 落盘失败, 拒绝 ACK_GRANTED（fail-closed）");
         return;
      }
      WriteAck(ACK_GRANTED, bid, items, count);
      g_lastAppliedSeq = h.command_seq;
      g_state = "GRANTED";
      g_callAuthRequested = false;   // 新批次：允许发一次 CALL_AUTH_REQUEST
      Print("F3: GRANT -> ACK_GRANTED, grant_seq=", (ulong)h.grant_seq,
            " fence_epoch=", (ulong)h.emergency_epoch, " (仍禁下单, 逐票 GRANT 已落 WAL)");
      return;
   }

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
      // 一次性授权：收到后立刻清除请求标记，重复授权不再下单
      g_callAuthRequested = false;
      int sent = 0;
      g_dealCount = 0; g_expectedDeals = 0;
      ArrayResize(g_dealTickets, 0); ArrayResize(g_dealMsc, 0);
      g_collect = true;
      g_closeStart = TimeCurrent();
      for(int i = 0; i < count; i++) {
         ulong tk = tickets[i].position_ticket;
         // 找回 EA 在 EXECUTE_BATCH 时生成的 client_intent_id（dry-run/live 都必须有本地 intent）
         string cid = "";
         bool hasIntent = false;
         for(int k = 0; k < g_intentCount; k++)
            if(g_intentTickets[k] == tk) { cid = g_intentIds[k]; hasIntent = true; break; }
         if(!hasIntent || StringLen(cid) < 8) {
            Print("F3LINK: ticket=",tk," 无本地持久化 intent, 拒绝下单");
            items[i].submit_retcode = RET_NO_INTENT;
            continue;
         }
         // 逐票：已授权标记防重复下单（重启后 WAL 恢复也据此拒绝）
         int ik = FindIntentIndex(tk);
         if(ik >= 0 && g_intentAuthorized[ik]) {
            Print("F3LINK: ticket=",tk," 已授权过, 拒绝重复下单");
            items[i].submit_retcode = RET_NO_INTENT;
            continue;
         }
         if(ik >= 0) g_intentAuthorized[ik] = true;

         MqlTradeRequest req; MqlTradeResult res;
         ZeroMemory(res);
         if(InpDryRun) {
            // dry-run：占位票据无真实仓位，跳过仓位/magic/MakeCloseReq 校验，只做门禁回填
            //（本函数入口已统一 ZeroMemory(items)，任何 continue 都不会残留半填充数据）
         } else {
            // live 安全门禁：只平本 magic 且票据匹配的仓（顺序不可换，防止误平生产仓）
            if(!PositionSelectByTicket(tk)) {
               Print("F3LINK: ticket=",tk," 不存在, skip");
               items[i].submit_retcode = RET_NO_POSITION;
               continue;
            }
            if((long)PositionGetInteger(POSITION_MAGIC) != InpMagic) {
               Print("F3LINK: ticket=",tk," magic 不匹配(非测试仓), 拒绝平仓");
               items[i].submit_retcode = RET_MAGIC_MISMATCH;
               continue;
            }
            // GPT三轮 P1-4：Preflight 到真正下单间有时间窗, 每笔下单前再核验 POSITION_IDENTIFIER
            // 仍等于 WAL 持久化身份, 不一致拒绝该票（仓位被换/重开时 fail-closed）。
            if(ik >= 0 && (ulong)PositionGetInteger(POSITION_IDENTIFIER) != g_intentIdentifiers[ik]) {
               Print("F3LINK: ticket=",tk," POSITION_IDENTIFIER 执行前变化, 拒绝平仓");
               items[i].submit_retcode = RET_MAGIC_MISMATCH;
               continue;
            }
            if(!MakeCloseReq(tk, req)) {
               items[i].submit_retcode = RET_MAKE_REQ_FAIL;
               continue;
            }
         }
         // ACK item：绑定字段一律回填（dry-run 也回填，便于 worker 核验门禁一致性）
         items[i].position_ticket   = tk;
         items[i].position_identifier = tickets[i].position_identifier;
         items[i].lease_version     = g_leaseVersion;
         items[i].grant_seq         = g_grantSeq;
         items[i].fence_epoch_checked = g_grant_emergency_epoch;
         items[i].submit_intent_state = SUBMIT_INTENT_GRANTED;
         items[i].call_attempted    = 1;
         StrToArr(items[i].client_intent_id, BATCH_ID_BYTES, cid);
         if(InpDryRun) {
            items[i].terminal_request_id = 0;      // dry-run 无真实 request_id，恒为 0
            items[i].submit_result = 0;
            items[i].submit_retcode = 0;
            sent++;
         } else {
            ResetLastError();
            bool ok = OrderSendAsync(req, res);
            if(ok) {
               // P0-A1：terminal_request_id 只取 MqlTradeResult.request_id
               items[i].terminal_request_id = (ulong)res.request_id;
               items[i].submit_result = (long)res.order;
               items[i].submit_retcode = (int)res.retcode;
               sent++;
            } else {
               items[i].submit_retcode = (int)(res.retcode ? res.retcode : GetLastError());
               Print("F3LINK: OrderSendAsync ticket=",tk," fail retcode=",items[i].submit_retcode);
            }
         }
      }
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
      // P2: 本批成功提交的订单数 = deal "收齐"判据。dry-run 无真实成交, 保持 0 让它照常扫历史。
      if(!InpDryRun) g_expectedDeals = sent;
      WriteAck(ACK_RESULT, bid, items, count);
      g_lastAppliedSeq = h.command_seq;
      Print("F3LINK: CALL_AUTHORIZED -> OrderSendAsync sent=",sent,"/",count,
            " expectedDeals=",g_expectedDeals,
            " dry=",InpDryRun," batch=",bid);
      return;
   }

   if(h.command_type == CMD_CALL_AUTH_REJECTED) {
      // GPT三轮 P1-1：DB 裁决拒绝 → 冻结本批 + 持久化拒绝状态, EA 不得自行重试。
      // 协议 §8.5: 只有 worker 重新裁决(新批次/新的显式授权)才允许恢复。
      // GPT 八轮补充：先落冻结标记（与 WAL 正交）——即使随后 WalPersistAll 失败,
      // 重启也能凭标记无条件 FROZEN+UNKNOWN, 不让旧 GRANTED 快照复活。
      WalSetFreezeMarker();
      g_state = "FROZEN";
      g_callAuthRequested = false;
      g_walBatchState = WAL_ST_REJECTED;
      if(!WalPersistAll())
         Print("F3LINK: CALL_AUTH_REJECTED 拒绝状态 WAL 落盘失败（冻结标记已落, 重启仍 FROZEN）");
      WriteAck(ACK_FENCE_REJECT, bid, items, 0);
      g_lastAppliedSeq = h.command_seq;
      Print("F3LINK: CALL_AUTH_REJECTED, 冻结本批, 不自行重试");
      return;
   }

   if(h.command_type == CMD_EMERGENCY_NOTICE) {
      // GPT三轮 P0-3：急停只冻结执行权限, 不得删除/清空已消耗调用权的历史。
      // 已在途的票据保持 requested=true 与 UNKNOWN, 直到 F4 对账完成。
      // 清 requested / 清 UNKNOWN 会让 EA 重启后误判为 GRANTED 重新开放请求入口,
      // 违反 F0"已消耗调用权不得重新授权"。
      // GPT 八轮补充：先落冻结标记（与 WAL 正交）——即使随后 WalPersistAll 失败,
      // 重启也能凭标记无条件 FROZEN+UNKNOWN, 不让旧 GRANTED 快照复活。
      WalSetFreezeMarker();
      g_state = "FROZEN";
      g_grantSeq = 0;              // 执行权限失效（不得再授权）
      g_callAuthRequested = false; // 不再发新请求
      g_walBatchState = WAL_ST_FROZEN;
      // 关键: 不清 g_intentRequested[], 不清 g_recoveryUnknown —— 保留在途身份和对账标记。
      if(!WalPersistAll())
         Print("F3LINK: EMERGENCY 状态 WAL 落盘失败（冻结标记已落, 重启仍 FROZEN）");
      WriteAck(ACK_FENCE_REJECT, bid, items, 0);
      g_lastAppliedSeq = h.command_seq;
      Print("F3: EMERGENCY_NOTICE -> FROZEN（在途标记/UNKNOWN 保留, 只冻结执行）");
      return;
   }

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

//+------------------------------------------------------------------+
//+------------------------------------------------------------------+
void CollectDeals() {
   // P2 平仓卡顿优化 -------------------------------------------------------
   // deal 已由 OnTradeTransaction 逐笔实时收好（见该文件末尾 OnTradeTransaction）。
   // 原实现无条件 HistorySelect() 全量扫历史, 历史量大时同步阻塞 MT5 主线程,
   // 表现为"平仓瞬间卡住"。若实时收齐则跳过扫描, 从根上消除卡顿。
   // 安全兜底(任一不满足即照原逻辑扫描, 行为与优化前完全一致):
   //   1) 开关 InpSkipHistoryIfComplete=true
   //   2) g_expectedDeals>0 (本批确实下过单; dry-run/旧路径不触发)
   //   3) g_dealCount>=g_expectedDeals (实时 deal 数已达预期, 无遗漏)
   if(InpSkipHistoryIfComplete && g_expectedDeals > 0 && g_dealCount >= g_expectedDeals) {
      Print("F3LINK CollectDeals SKIP HistorySelect: deals=",g_dealCount,
            " expected=",g_expectedDeals," (no stall)");
      return;
   }
   // 从历史补充成交（OnTradeTransaction 可能未命中），magic 过滤 + 时间窗
   HistorySelect(g_closeStart, TimeCurrent()+1);
   int total = HistoryDealsTotal();
   for(int i = 0; i < total; i++) {
      ulong dt = HistoryDealGetTicket(i);
      if(dt == 0) continue;
      if((long)HistoryDealGetInteger(dt, DEAL_MAGIC) != InpMagic) continue;
      long entry = HistoryDealGetInteger(dt, DEAL_ENTRY);
      if(entry != DEAL_ENTRY_OUT && entry != DEAL_ENTRY_INOUT) continue;
      // 去重
      bool dup = false;
      for(int k = 0; k < g_dealCount; k++) if(g_dealTickets[k] == dt) { dup = true; break; }
      if(dup) continue;
      ArrayResize(g_dealTickets, g_dealCount+1);
      ArrayResize(g_dealMsc, g_dealCount+1);
      g_dealTickets[g_dealCount] = dt;
      g_dealMsc[g_dealCount] = (long)HistoryDealGetInteger(dt, DEAL_TIME_MSC);
      g_dealCount++;
   }
}

//+------------------------------------------------------------------+
int OnInit() {
   // 面板残留兜底清理：上次若终端崩溃/非正常退出，图表上可能留着旧面板的
   // 按钮/文字孤儿对象（全局变量已重置、但对象还在）。启动时无条件先清一次。
   ObjectsDeleteAll(0, PANEL_PREFIX, -1, -1);
   // 打开三块专用对象（worker 已创建; OpenFileMapping 只读/读写）
   const uint FILE_MAP_ALL = 0xF001F;
   const uint PAGE_RW = 0x04;
   // create-or-open：谁先启动都能建立映射（worker create=True / EA 此处 Create 或 Open）
   g_cmdMap = OpenFileMappingW(FILE_MAP_ALL, false, MAP_CMD_NAME);
   if(g_cmdMap == 0)
      g_cmdMap = CreateFileMappingW(-1, 0, PAGE_READWRITE, 0, 65536, MAP_CMD_NAME);
   if(g_cmdMap == 0) Print("F3LINK: cmd 映射失败 err=", GetLastError());
   else g_cmdPtr = MapViewOfFile(g_cmdMap, FILE_MAP_ALL, 0, 0, 0);

   g_ackMap = OpenFileMappingW(FILE_MAP_ALL, false, MAP_ACK_NAME);
   if(g_ackMap == 0)
      g_ackMap = CreateFileMappingW(-1, 0, PAGE_READWRITE, 0, 65536, MAP_ACK_NAME);
   if(g_ackMap == 0) Print("F3LINK: ack 映射失败 err=", GetLastError());
   else {
      g_ackPtr = MapViewOfFile(g_ackMap, FILE_MAP_ALL, 0, 0, 0);
      // F0 §6.2：result_seq 必须单调。EA 重载后计数归零会让新帧被 worker 判为旧帧
      //（残留高 seq 帧 → StaleResult）。启动时从共享内存现值恢复，绝不归零重来。
      if(g_ackPtr != 0) {
         uchar ahbuf[]; ArrayResize(ahbuf, sizeof(XCAckHeader));
         RtlMoveMemory(ahbuf, g_ackPtr, sizeof(XCAckHeader));
         XCAckHeader ah; CharArrayToStruct(ah, ahbuf);
         if(ah.result_seq > 0 && ah.result_seq < 1000000000)
            g_ackResultSeq = ah.result_seq;
         Print("F3LINK: 恢复 ACK result_seq=", g_ackResultSeq);
      }
   }

   g_event = OpenEventW(0x1F0003, false, EVENT_NAME);
   if(g_event == 0) g_event = CreateEventW(0, true, false, EVENT_NAME);
   if(g_event == 0) Print("F3LINK: 事件对象失败 err=", GetLastError());

   // GPT 八轮补充：重启第一件事——检查冻结标记。只要存在（CMD8/EMERGENCY 曾落过,
   // 且未走人工恢复清除）, 就无条件 FROZEN+UNKNOWN, 绝不采信旧 WAL 的 GRANTED/PREPARED
   // 快照。这修复了"冻结状态写入 WAL 失败 → 旧合法 GRANTED 快照 → 重启复活授权"的缺口。
   // 冻结标记的写入与 WAL 落盘正交, 故 WAL 落盘失败也不影响本保护。
   bool freezeMarked = WalHasFreezeMarker();

   // PR-1D/PR-1E【状态分裂修复 + 归档身份隔离】：归档终态优先于"同批"冻结标记。
   // 关键(GPT 反例)：批次A完成留下 A 的 done marker+归档; 批次B开始新WAL并遇 EMERGENCY
   // 落 B 的 freeze marker。重启时绝不能用 A 的旧终态清掉 B 的冻结标记。
   // 因此：只有当 freeze marker 不存在, 或它的 batch 与已完成归档的 batch 相同, 才允许自愈。
   string doneBatch = WalReadMarkerBatch(WAL_DONE_MARKER, WAL_DONE_PREFIX);
   string freezeBatch = WalReadMarkerBatch(WAL_FREEZE_MARKER, WAL_FREEZE_PREFIX);
   bool finalized = WalArchiveFinalized(doneBatch);
   // 冻结标记若属于"另一批次"，终态不得覆盖它（新批次的冻结事实优先）。
   // marker 格式损坏/无法解析时也必须按“非同批”处理；未知身份绝不能被旧 done 证据清除。
   bool freezeIsOtherBatch = freezeMarked &&
                             (freezeBatch == "" || doneBatch == "" || freezeBatch != doneBatch);
   if(finalized && !freezeIsOtherBatch) {
      WalClearStaleAfterArchive(doneBatch);   // 只清同批残留, 不动其他批次冻结
      g_state = "IDLE";
      g_walBatchId = "";
      g_walBatchState = WAL_ST_PREPARED;
      g_walCorrupt = false;
      g_recoveryUnknown = false;
      g_callAuthRequested = false;
      g_batchId = "";
      g_grantSeq = 0;
      ArrayResize(g_intentIds, 0);
      ArrayResize(g_intentTickets, 0);
      ArrayResize(g_intentIdentifiers, 0);
      ArrayResize(g_intentLeases, 0);
      ArrayResize(g_intentGrantSeqs, 0);
      ArrayResize(g_intentEpochs, 0);
      ArrayResize(g_intentRequested, 0);
      ArrayResize(g_intentAuthorized, 0);
      g_intentCount = 0;
      freezeMarked = false;       // 同批残留已自愈, 不再进入冻结分支
      Print("F3LINK: 检测到同批归档完成终态 batch=", doneBatch,
            " → IDLE（只幂等补清同批残留, 不误清其他批次冻结）");
   } else if(finalized && freezeIsOtherBatch) {
      // 存在已完成归档, 但 freeze marker 属于另一（当前）批次 → 冻结优先, 不自愈。
      Print("F3LINK: 归档终态 batch=", doneBatch, " 与冻结标记 batch=", freezeBatch,
            " 不一致 → 保持冻结（旧批次完成证据不得清除新批次冻结）");
   } else if(freezeMarked) {
      g_walCorrupt = true;        // 视同现场不可信：统一走损坏/冻结分支, 零执行
      Print("F3LINK: 检测到冻结标记 → 无条件 FROZEN+UNKNOWN（忽略旧 WAL 快照, 只人工恢复）");
   }

   // GPT P0-2：EA 重启先恢复本地 WAL 的原 intent（绝不重新生成 cid）。
   // GPT三轮 P0-5：按 WAL 快照里的真实状态恢复，绝不无条件把有 WAL 的批次恢复为 GRANTED。
   // FROZEN/REJECTED/UNKNOWN/SUBMITTED/在途 都必须保留对应门禁，只走 F4 对账，不重开请求入口。
   int restored = WalRestore();
   if(freezeMarked) {
      // 冻结标记优先：即便 WalRestore 从旧 WAL 读出了合法 GRANTED, 也必须强制 FROZEN+UNKNOWN。
      g_state = "FROZEN";
      g_recoveryUnknown = true;
      g_callAuthRequested = true;   // 永久挡住请求入口, 不发 CALL_AUTH_REQUEST
      // 不覆盖 WAL 原字节: 若旧快照身份有用则保留(供 F4 对账), 但状态一律作废。
      Print("F3LINK: 冻结标记生效 → state=FROZEN unknown=true（旧 CMD7 被门禁挡, 新批次被门禁挡）");
   } else if(g_walCorrupt) {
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

      if(g_walBatchState == WAL_ST_COMPLETED) {
         // 1.8A：F4 已核销、WAL 写入 COMPLETED 但在归档前崩溃 → 重启直接回 IDLE，
         // 不再误判为 SUBMITTED/UNKNOWN 冻结。归档文件由人工核实清理。
         g_state = "IDLE";
         g_callAuthRequested = false;
         Print("F3LINK: WAL 恢复 ", restored, " 票, 快照状态=COMPLETED → IDLE（已核销）");
      } else if(g_walBatchState == WAL_ST_FROZEN || g_walBatchState == WAL_ST_REJECTED) {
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
   // GPT 2026-12-14 裁决：1s 轮询导致三阶段握手每步空等一秒（端到端~5s）。
   // 改 50ms 毫秒定时器；防重(g_lastAppliedSeq)与单次授权(!g_callAuthRequested)不变。
   EventSetMillisecondTimer(50);
   PanelCreate();   // 操作面板（关掉 InpShowPanel 时是空操作，不影响全平链路）
   return(INIT_SUCCEEDED);
}

void FinalizeDeals() {
   // R3: 主成交证据已在 OnTradeTransaction 实时 append 到 DEALS_EVIDENCE_FILE，
   // 不再依赖本窗口的 CSV，也不会被下一批覆盖。此处仅做旧 CSV 兼容汇总
   // （append 模式，保留诊断用途），F4 以 NDJSON 为准。
   g_collect = false;
   CollectDeals();
   int fh = FileOpen("xcat_f3_link_deals.csv", FILE_READ|FILE_WRITE|FILE_TXT|FILE_ANSI|FILE_CSV, '\n');
   if(fh != INVALID_HANDLE) {
      FileSeek(fh, 0, SEEK_END);
      for(int i = 0; i < g_dealCount; i++)
         FileWrite(fh, StringFormat("%s,%d,%I64u,%I64d\n", g_pendingBatch, InpMagic,
                                    g_dealTickets[i], g_dealMsc[i]));
      FileFlush(fh);
      FileClose(fh);
   }
   long t2 = 0;
   if(g_dealCount > 1) {
      long mn = g_dealMsc[0], mx = g_dealMsc[0];
      for(int i = 1; i < g_dealCount; i++) {
         if(g_dealMsc[i] < mn) mn = g_dealMsc[i];
         if(g_dealMsc[i] > mx) mx = g_dealMsc[i];
      }
      t2 = mx - mn;
   }
   Print("F3LINK FINALIZE batch=",g_pendingBatch," deals=",g_dealCount," T2=",t2,"ms");
}

void OnDeinit(const int reason) {
   PanelDelete();
   EventKillTimer();
   if(g_cmdPtr != 0) UnmapViewOfFile(g_cmdPtr);
   if(g_ackPtr != 0) UnmapViewOfFile(g_ackPtr);
   if(g_cmdMap != 0) CloseHandle(g_cmdMap);
   if(g_ackMap != 0) CloseHandle(g_ackMap);
   if(g_event  != 0) CloseHandle(g_event);
}

void OnTimer() {
   PanelRefresh();   // 面板状态刷新（内部 500ms 节流；面板关掉时是空操作）
   // 图表宽度变化时把面板重新锚回右上角
   if(g_panelReady) {
      int cw = (int)ChartGetInteger(0, CHART_WIDTH_IN_PIXELS);
      int want = (cw > 360) ? (cw - 340) : 20;
      if(want != g_panelBaseX) PanelCreate();
   }
   if(g_collect && GetTickCount() >= g_deadlineTick) FinalizeDeals();
   if(g_cmdPtr == 0 || g_ackPtr == 0) return;
   XCBatchHeader hdr;
   XCBatchTicket tickets[];
   int count = 0;
   if(ReadCommand(hdr, tickets, count)) {         // EMPTY/WRITING/撕裂/checksum 失败都跳过
      HandleCommand(hdr, tickets, count);
   }
   // 方案 C：EA 处于 GRANTED 且已生成 intent，视为到达下单临界点，主动发一次 CALL_AUTH_REQUEST。
   // 调用权消耗由此请求触发（worker 收到后才在 DB 事务裁决），而非 worker 提前消耗。
   if(g_state == "GRANTED" && !g_callAuthRequested && g_intentCount > 0) {
      SendCallAuthRequest();
   }
}

void OnTradeTransaction(const MqlTradeTransaction &trans,
                        const MqlTradeRequest &request,
                        const MqlTradeResult &result) {
   if(trans.type != TRADE_TRANSACTION_DEAL_ADD) return;
   ulong dt = trans.deal;
   if(dt == 0) return;
   if(!HistoryDealSelect(dt)) return;
   if((long)HistoryDealGetInteger(dt, DEAL_MAGIC) != InpMagic) return;

   long entry = HistoryDealGetInteger(dt, DEAL_ENTRY);
   // PR-1E：INOUT 含反手/换手, 不并入平仓量, 但必须写只读审计并按 identifier 核验是否本批。
   // OUT 才进入正常平仓证据链。其他 entry（IN）直接忽略。
   bool isInout = (entry == DEAL_ENTRY_INOUT);
   if(entry != DEAL_ENTRY_OUT && !isInout) return;

   // R3: 用 DEAL_POSITION_ID 定位本批 intent，不能只靠 magic + 时间窗。
   // 找不到 → 非本批成交，不记入本批证据。
   ulong posId = (ulong)HistoryDealGetInteger(dt, DEAL_POSITION_ID);
   int idx = FindIntentByIdentifier(posId);
   if(idx < 0) return;

   // PR-1E：INOUT 只写独立审计, 绝不进入 g_dealTickets/NDJSON 平仓证据（不累加平仓量）。
   if(isInout) {
      long   itime = (long)HistoryDealGetInteger(dt, DEAL_TIME_MSC);
      long   itype = (long)HistoryDealGetInteger(dt, DEAL_TYPE);
      double ivol  = (double)HistoryDealGetDouble(dt, DEAL_VOLUME);
      bool auditOk = AppendInoutAudit(dt, itime, entry, itype, ivol, posId, idx);
      // INOUT 代表旧仓退出+反向仓建立：无论审计写入成功与否，本批立即冻结。
      // 写入成功由 daemon 读审计并转 UNKNOWN；写入失败则 EA 自身持久化 freeze marker。
      g_state = "FROZEN";
      g_recoveryUnknown = true;
      g_callAuthRequested = true;
      if(!WalSetFreezeMarker())
         Print("F3LINK: INOUT freeze marker 落盘失败；内存仍冻结，DB/worker fence 必须保持 UNKNOWN");
      Print("F3LINK: INOUT 触发本批冻结 auditOk=", auditOk,
            " batch=", g_walBatchId, " identifier=", posId);
      return;   // 不继续走 OUT 的平仓累加与 NDJSON 写入
   }

   // deal_ticket 去重（同机重复 OnTradeTransaction）
   for(int i = 0; i < g_dealCount; i++) if(g_dealTickets[i] == dt) return;

   long   dtime = (long)HistoryDealGetInteger(dt, DEAL_TIME_MSC);
   long   dtype = (long)HistoryDealGetInteger(dt, DEAL_TYPE);
   double dvol  = (double)HistoryDealGetDouble(dt, DEAL_VOLUME);
   ulong  dord  = (ulong)HistoryDealGetInteger(dt, DEAL_ORDER);

   // R3: 实时 append 证据，不依赖 g_collect 窗口——迟到成交也能被核销。
   AppendDealEvidence(dt, dtime, entry, dtype, dvol, posId, dord, idx);

   if(!g_collect) return;   // 窗口外也落证据，只是不进旧的 FINALIZE 汇总数组
   ArrayResize(g_dealTickets, g_dealCount+1);
   ArrayResize(g_dealMsc, g_dealCount+1);
   g_dealTickets[g_dealCount] = dt;
   g_dealMsc[g_dealCount] = dtime;
   g_dealCount++;
}

//+------------------------------------------------------------------+
//| 操作面板（定稿 §5.5：操作入口 + 只读状态，盈投式 MT5 内可操作）      |
//| 安全铁律（不可破坏）：                                              |
//|   1. 面板按钮绝不调用 OrderSend / OrderSendAsync——EA 只执行 worker   |
//|      冻结下发的 ticket 清单，绝不自己扫全账号决定平哪些仓。           |
//|   2. 按钮只写"意图请求"文件给后台裁决；后台未裁决前不产生任何交易。   |
//|   3. 风控参数只读展示——后台 slave_settings(27项)是唯一真相源，        |
//|      EA 不落库、不保存权威值、不自行生效。                            |
//|   4. 暂停=一票否决：EA 本地暂停只对齐从账号级 copy_enabled=0，         |
//|      通过请求文件通知 controller；不碰全局引擎态。                    |
//|   5. 面板文案守住降级语义：EA 只加速全平，未挂也能全平、只是慢。       |
//+------------------------------------------------------------------+
void PanelObj(string name, ENUM_OBJECT type, int x, int y, int w, int h,
              string text, color clr, color bg, int fontSize=11) {
   int cid = 0;
   ObjectCreate(cid, name, type, 0, 0, 0);
   ObjectSetInteger(cid, name, OBJPROP_CORNER, CORNER_LEFT_UPPER);
   ObjectSetInteger(cid, name, OBJPROP_XDISTANCE, g_panelBaseX + x);
   ObjectSetInteger(cid, name, OBJPROP_YDISTANCE, y);
   ObjectSetInteger(cid, name, OBJPROP_XSIZE, w);
   ObjectSetInteger(cid, name, OBJPROP_YSIZE, h);
   ObjectSetString(cid, name, OBJPROP_FONT, "Microsoft YaHei");
   ObjectSetInteger(cid, name, OBJPROP_FONTSIZE, fontSize);
   ObjectSetString(cid, name, OBJPROP_TEXT, text);
   ObjectSetInteger(cid, name, OBJPROP_COLOR, clr);
   if(type == OBJ_BUTTON || type == OBJ_RECTANGLE_LABEL)
      ObjectSetInteger(cid, name, OBJPROP_BGCOLOR, bg);
   if(type == OBJ_BUTTON)
      ObjectSetInteger(cid, name, OBJPROP_STATE, false);
}

string PanelN(string s) { return(PANEL_PREFIX + s); }

void PanelCreate() {
   if(!InpShowPanel) return;
   int cid = 0;
   // 右上角锚点：图表宽度 - 面板总宽(320) - 右边距(20)
   int cw = (int)ChartGetInteger(cid, CHART_WIDTH_IN_PIXELS);
   g_panelBaseX = (cw > 360) ? (cw - 340) : 20;
   ObjectsDeleteAll(cid, PANEL_PREFIX, -1, -1);

   PanelObj(PanelN("BG"), OBJ_RECTANGLE_LABEL, 20, 20, 300, 505,
            "", clrNONE, clrWhiteSmoke);
   PanelObj(PanelN("TITLE"), OBJ_LABEL, 32, 30, 276, 24,
            "XCAT F3 执行器 · 操作入口 + 只读状态", clrMidnightBlue, clrNONE, 12);
   PanelObj(PanelN("NOTE"), OBJ_LABEL, 32, 52, 276, 30,
            "EA 只加速全平；未挂载也能全平(逐笔慢速)。", clrDimGray, clrNONE, 9);
   PanelObj(PanelN("NOTE2"), OBJ_LABEL, 32, 66, 276, 30,
            "已接管的批次不自动退回 Python 重发。", clrDimGray, clrNONE, 9);

   PanelObj(PanelN("L1"), OBJ_LABEL, 32, 92, 130, 20, "跟单状态", clrDimGray, clrNONE, 10);
   PanelObj(PanelN("V1"), OBJ_LABEL, 168, 92, 140, 20, "", clrBlack, clrNONE, 10);
   PanelObj(PanelN("L2"), OBJ_LABEL, 32, 112, 130, 20, "全平通道", clrDimGray, clrNONE, 10);
   PanelObj(PanelN("V2"), OBJ_LABEL, 168, 112, 140, 20, "", clrBlack, clrNONE, 10);
   PanelObj(PanelN("L3"), OBJ_LABEL, 32, 132, 130, 20, "后台连接", clrDimGray, clrNONE, 10);
   PanelObj(PanelN("V3"), OBJ_LABEL, 168, 132, 140, 20, "", clrBlack, clrNONE, 10);

   PanelObj(PanelN("H_ACT"), OBJ_LABEL, 32, 158, 276, 20, "执行动作（点击后交后台裁决）", clrMidnightBlue, clrNONE, 11);
   PanelObj(PanelN("BTN_ALL"),   OBJ_BUTTON, 32, 182, 132, 30, "一键全平",   clrBlack, clrWhite);
   PanelObj(PanelN("BTN_BUY"),   OBJ_BUTTON, 176, 182, 132, 30, "平多单",     clrBlack, clrWhite);
   PanelObj(PanelN("BTN_SELL"),  OBJ_BUTTON, 32, 218, 132, 30, "平空仓",     clrBlack, clrWhite);
   PanelObj(PanelN("BTN_PAUSE"), OBJ_BUTTON, 176, 218, 132, 30, "暂停跟单",   clrBlack, clrWhite);
   PanelObj(PanelN("BTN_EMERG"), OBJ_BUTTON, 32, 254, 276, 30, "紧急全平(高权限)", clrBlack, clrMistyRose);

   PanelObj(PanelN("H_POS"), OBJ_LABEL, 32, 292, 276, 20, "本账号持仓（只读 · magic=" + IntegerToString(InpMagic) + "）", clrMidnightBlue, clrNONE, 11);
   for(int i = 0; i < PANEL_MAX_ROWS; i++)
      PanelObj(PanelN("POS" + IntegerToString(i)), OBJ_LABEL, 32, 314 + i*18, 276, 18, "—", clrDimGray, clrNONE, 10);

   PanelObj(PanelN("H_RISK"), OBJ_LABEL, 32, 430, 276, 20, "风控参数（只读）", clrMidnightBlue, clrNONE, 11);
   PanelObj(PanelN("R1"), OBJ_LABEL, 32, 452, 276, 18, "唯一真相源：XCAT-Cross 后台 slave_settings", clrDimGray, clrNONE, 9);
   PanelObj(PanelN("R2"), OBJ_LABEL, 32, 468, 276, 18, "手数/滑点/仓位上限：由后台决定", clrDimGray, clrNONE, 9);
   PanelObj(PanelN("R3"), OBJ_LABEL, 32, 484, 276, 18, "改参数请到后台；此处只展示不生效", clrDimGray, clrNONE, 9);

   PanelObj(PanelN("REQ"), OBJ_LABEL, 32, 502, 276, 18, "最近请求：无", clrDimGray, clrNONE, 9);

   g_panelReady = true;
   ChartRedraw(cid);
   Print("F3LINK PANEL: 面板已创建（操作入口 + 只读状态；按钮只发请求、不下单）");
}

void PanelDelete() {
   // 无守卫：EA 重新编译/重载时全局变量会重置为 false，但图表上的旧面板对象仍在。
   // 若用 if(!g_panelReady) return 跳过清理，就会留下孤立按钮/文字 = 面板残留。
   // 所以无条件按前缀删除，并刷新图表，确保零残留。
   ObjectsDeleteAll(0, PANEL_PREFIX, -1, -1);
   g_panelReady = false;
   ChartRedraw(0);
}

void PanelSet(string suffix, string text, color clr=clrBlack) {
   string name = PanelN(suffix);
   ObjectSetString(0, name, OBJPROP_TEXT, text);
   ObjectSetInteger(0, name, OBJPROP_COLOR, clr);
}

// 写"意图请求"文件信箱：EA 只记录意图，交易与否由后台裁决后走正常 CMD 流程。
// 绝不在此调用 OrderSend / OrderSendAsync——那是定稿铁律。
void PanelRequest(string action, string direction) {
   int fh = FileOpen(PANEL_REQ_FILE, FILE_READ|FILE_WRITE|FILE_TXT|FILE_ANSI);
   if(fh == INVALID_HANDLE) {
      g_panelLastReq = "请求失败(文件不可写)";
      Print("F3LINK PANEL: 请求文件不可写, 未提交 action=", action);
      return;
   }
   FileSeek(fh, 0, SEEK_END);
   string line = StringFormat("%s,%s,%s,%s,%d",
                              TimeToString(TimeCurrent(), TIME_DATE|TIME_SECONDS),
                              action, direction, g_state, InpMagic);
   FileWrite(fh, line);
   FileClose(fh);
   g_panelLastReq = action + "/" + direction;
   Print("F3LINK PANEL: 意图已提交(待后台裁决, EA不下单) ", line);
}

void PanelHandleClick(string objName) {
   if(objName == PanelN("BTN_ALL"))
      PanelRequest("CLOSE_REQUEST", "ALL");
   else if(objName == PanelN("BTN_BUY"))
      PanelRequest("CLOSE_REQUEST", "BUY_ONLY");
   else if(objName == PanelN("BTN_SELL"))
      PanelRequest("CLOSE_REQUEST", "SELL_ONLY");
   else if(objName == PanelN("BTN_PAUSE")) {
      g_panelLocalPause = !g_panelLocalPause;
      PanelRequest(g_panelLocalPause ? "PAUSE_REQUEST" : "RESUME_REQUEST", "LOCAL");
      Print("F3LINK PANEL: 本地暂停意图=", g_panelLocalPause,
            "（只对齐从账号级 copy_enabled，不碰全局引擎态）");
   } else if(objName == PanelN("BTN_EMERG"))
      PanelRequest("EMERGENCY_REQUEST", "ALL");
   else return;
   PanelSet("REQ", "最近请求：" + g_panelLastReq + "（待后台裁决）", clrDimGray);
}

void OnChartEvent(const int id, const long &lparam, const double &dparam, const string &sparam) {
   if(id != CHARTEVENT_OBJECT_CLICK) return;
   if(StringFind(sparam, PANEL_PREFIX) != 0) return;
   ObjectSetInteger(0, sparam, OBJPROP_STATE, false);   // 按钮弹起
   PanelHandleClick(sparam);
   ChartRedraw(0);
}

void PanelRefresh() {
   if(!g_panelReady) return;
   // 50ms 定时器里每 ~500ms 刷一次，避免频繁重绘影响全平通道
   if(GetTickCount() - g_panelLastTick < 500) return;
   g_panelLastTick = GetTickCount();

   PanelSet("V1", g_panelLocalPause ? "暂停(本地)" : "运行", g_panelLocalPause ? clrOrange : clrForestGreen);

   string ch = g_state;
   if(g_recoveryUnknown) ch = g_state + "(UNKNOWN)";
   color chClr = (g_state == "FROZEN") ? clrCrimson :
                 (g_recoveryUnknown ? clrOrange : clrForestGreen);
   PanelSet("V2", ch, chClr);
   PanelSet("V3", (g_cmdPtr != 0 && g_ackPtr != 0 && g_event != 0) ? "已连接" : "未连接",
            (g_cmdPtr != 0 && g_ackPtr != 0 && g_event != 0) ? clrForestGreen : clrCrimson);

   int shown = 0;
   for(int i = PositionsTotal() - 1; i >= 0 && shown < PANEL_MAX_ROWS; i--) {
      ulong tk = PositionGetTicket(i);
      if(tk == 0) continue;
      if(!PositionSelectByTicket(tk)) continue;
      if((int)PositionGetInteger(POSITION_MAGIC) != InpMagic) continue;
      string sym = PositionGetString(POSITION_SYMBOL);
      string side = ((int)PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY) ? "多" : "空";
      double vol = PositionGetDouble(POSITION_VOLUME);
      PanelSet("POS" + IntegerToString(shown),
               StringFormat("%s %s %.2f手 #%I64u", sym, side, vol, tk), clrBlack);
      shown++;
   }
   for(int i = shown; i < PANEL_MAX_ROWS; i++)
      PanelSet("POS" + IntegerToString(i), "—", clrDimGray);
}

void OnTick() {}
