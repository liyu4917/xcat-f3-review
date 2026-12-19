//+------------------------------------------------------------------+
//|                                      XCAT_BatchLayoutProbe.mq5    |
//|  F1 §6.5 布局测试 · MQL5 侧                                      |
//|  打印 sizeof + 每个字段 offset(哨兵字节扫描) + 往返测试            |
//|  结果写入 MQL5/Files/xcat_layout_mql5.csv                         |
//|  本 EA 只做布局测量, 不下单、不碰快车道 v1 映射                    |
//+------------------------------------------------------------------+
#property copyright "XCAT-Cross"
#property version   "1.00"

#define MAX_BATCH_TICKETS 64
#define BATCH_ID_BYTES    36
#define SYMBOL_BYTES      32
#define RESERVED_BYTES    8

// ---------------- §6.3 命令结构体（字段顺序/类型严格照 F0 冻结） ----------------
struct XCBatchHeader {
   int    slot_state;        // 0/1/2/3
   long   generation;        // int64 单调
   long   command_seq;       // int64
   long   writer_epoch;
   int    command_type;      // 1..6
   int    direction;         // 0=ALL 1=BUY_ONLY 2=SELL_ONLY
   ulong  lease_version;
   ulong  grant_seq;
   ulong  emergency_epoch;   // P0-3
   int    ticket_count;
   long   created_at_ms;
   long   checksum;
   uchar  batch_id[BATCH_ID_BYTES];
   uchar  reserved[RESERVED_BYTES];
};

struct XCBatchTicket {
   ulong  position_ticket;      // 实际平仓目标
   ulong  position_identifier;  // 持仓身份标识
   long   mapping_id;
   int    side;                 // 0=BUY 1=SELL
   double volume;
   long   snapshot_version;
   double volume_step;
   uchar  symbol[SYMBOL_BYTES];
   uchar  reserved[RESERVED_BYTES];
};

// ---------------- §6.4 结果结构体 ----------------
struct XCAckHeader {
   int    slot_state;
   long   generation;
   long   result_seq;
   int    ack_type;           // 1..10
   int    batch_id_len;       // 有效字节数
   int    item_count;
   long   created_at_ms;
   long   checksum;
   uchar  batch_id[BATCH_ID_BYTES];
   uchar  reserved[RESERVED_BYTES];
};

struct XCAckItem {
   ulong  position_ticket;
   ulong  position_identifier;
   ulong  lease_version;
   ulong  grant_seq;
   ulong  fence_epoch_checked;   // P0-3
   int    submit_intent_state;   // 0/1/2/3
   int    call_attempted;        // P0-A3
   int    submit_retcode;
   long   submit_result;
   int    deal_count;
   long   closed_volume_units;
   long   remaining_volume_units;
   uchar  client_intent_id[BATCH_ID_BYTES];
   ulong  terminal_request_id;   // P0-A1, 回调前为 0
   uchar  reserved[RESERVED_BYTES];
};

// ---------------- 哨兵字节盒 ----------------
struct BoxI32 { int    v; };
struct BoxI64 { long   v; };
struct BoxU64 { ulong  v; };
struct BoxF64 { double v; };

int g_file = INVALID_HANDLE;

void W(string s) { FileWriteString(g_file, s + "\r\n"); }

//+------------------------------------------------------------------+
//| 哨兵值 -> 字节序列                                                |
//+------------------------------------------------------------------+
void NeedleI32(int v, uchar &out[]) {
   BoxI32 b; b.v = v;
   ArrayResize(out, sizeof(BoxI32));
   StructToCharArray(b, out);
}
void NeedleI64(long v, uchar &out[]) {
   BoxI64 b; b.v = v;
   ArrayResize(out, sizeof(BoxI64));
   StructToCharArray(b, out);
}
void NeedleU64(ulong v, uchar &out[]) {
   BoxU64 b; b.v = v;
   ArrayResize(out, sizeof(BoxU64));
   StructToCharArray(b, out);
}
void NeedleF64(double v, uchar &out[]) {
   BoxF64 b; b.v = v;
   ArrayResize(out, sizeof(BoxF64));
   StructToCharArray(b, out);
}
void NeedleBytes(int start, int n, uchar &out[]) {
   ArrayResize(out, n);
   for(int i = 0; i < n; i++) out[i] = (uchar)(start + i);
}

//+------------------------------------------------------------------+
//| 在 hay 中查找 needle, 返回首个 offset, count 返回出现次数         |
//+------------------------------------------------------------------+
int FindPattern(uchar &hay[], int hayLen, uchar &needle[], int nLen, int &count) {
   count = 0;
   int found = -1;
   for(int i = 0; i + nLen <= hayLen; i++) {
      bool ok = true;
      for(int j = 0; j < nLen; j++) {
         if(hay[i + j] != needle[j]) { ok = false; break; }
      }
      if(ok) { if(found < 0) found = i; count++; }
   }
   return found;
}

void SetStr(uchar &arr[], int arrLen, string s) {
   for(int i = 0; i < arrLen; i++) arr[i] = 0;
   int n = StringLen(s);
   for(int i = 0; i < n && i < arrLen; i++) arr[i] = (uchar)StringGetCharacter(s, i);
}

void SetByteRange(uchar &arr[], int arrLen, int start) {
   for(int i = 0; i < arrLen; i++) arr[i] = (uchar)(start + i);
}

//+------------------------------------------------------------------+
//| XCBatchHeader                                                    |
//+------------------------------------------------------------------+
void ProbeHeader() {
   XCBatchHeader h; ZeroMemory(h);
   h.slot_state      = 0x10101010;
   h.generation      = 0x1111111111111111;
   h.command_seq     = 0x2222222222222222;
   h.writer_epoch    = 0x3333333333333333;
   h.command_type    = 0x20202020;
   h.direction       = 0x30303030;
   h.lease_version   = 0x4444444444444444;
   h.grant_seq       = 0x5555555555555555;
   h.emergency_epoch = 0x6666666666666666;
   h.ticket_count    = 0x40404040;
   h.created_at_ms   = 0x1212121212121212;
   h.checksum        = 0x1313131313131313;
   SetByteRange(h.batch_id, BATCH_ID_BYTES, 0xA0);
   SetByteRange(h.reserved, RESERVED_BYTES, 0xD0);

   int sz = sizeof(XCBatchHeader);
   uchar raw[]; ArrayResize(raw, sz); StructToCharArray(h, raw);
   W(StringFormat("SIZE,XCBatchHeader,%d", sz));

   uchar nd[]; int cnt = 0; int off = 0;

   NeedleI32(0x10101010, nd); off = FindPattern(raw, sz, nd, 4, cnt);
   W(StringFormat("FIELD,XCBatchHeader,slot_state,%d,%d", off, cnt));
   NeedleI64(0x1111111111111111, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCBatchHeader,generation,%d,%d", off, cnt));
   NeedleI64(0x2222222222222222, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCBatchHeader,command_seq,%d,%d", off, cnt));
   NeedleI64(0x3333333333333333, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCBatchHeader,writer_epoch,%d,%d", off, cnt));
   NeedleI32(0x20202020, nd); off = FindPattern(raw, sz, nd, 4, cnt);
   W(StringFormat("FIELD,XCBatchHeader,command_type,%d,%d", off, cnt));
   NeedleI32(0x30303030, nd); off = FindPattern(raw, sz, nd, 4, cnt);
   W(StringFormat("FIELD,XCBatchHeader,direction,%d,%d", off, cnt));
   NeedleU64(0x4444444444444444, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCBatchHeader,lease_version,%d,%d", off, cnt));
   NeedleU64(0x5555555555555555, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCBatchHeader,grant_seq,%d,%d", off, cnt));
   NeedleU64(0x6666666666666666, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCBatchHeader,emergency_epoch,%d,%d", off, cnt));
   NeedleI32(0x40404040, nd); off = FindPattern(raw, sz, nd, 4, cnt);
   W(StringFormat("FIELD,XCBatchHeader,ticket_count,%d,%d", off, cnt));
   NeedleI64(0x1212121212121212, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCBatchHeader,created_at_ms,%d,%d", off, cnt));
   NeedleI64(0x1313131313131313, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCBatchHeader,checksum,%d,%d", off, cnt));
   NeedleBytes(0xA0, BATCH_ID_BYTES, nd); off = FindPattern(raw, sz, nd, BATCH_ID_BYTES, cnt);
   W(StringFormat("FIELD,XCBatchHeader,batch_id,%d,%d", off, cnt));
   NeedleBytes(0xD0, RESERVED_BYTES, nd); off = FindPattern(raw, sz, nd, RESERVED_BYTES, cnt);
   W(StringFormat("FIELD,XCBatchHeader,reserved,%d,%d", off, cnt));
}

//+------------------------------------------------------------------+
//| XCBatchTicket                                                    |
//+------------------------------------------------------------------+
void ProbeTicket() {
   XCBatchTicket t; ZeroMemory(t);
   t.position_ticket     = 0x1111111111111111;
   t.position_identifier = 0x2222222222222222;
   t.mapping_id          = 0x3333333333333333;
   t.side                = 0x40404040;
   t.volume              = 0.1;
   t.snapshot_version    = 0x5555555555555555;
   t.volume_step         = 0.01;
   SetByteRange(t.symbol, SYMBOL_BYTES, 0xA0);
   SetByteRange(t.reserved, RESERVED_BYTES, 0xD0);

   int sz = sizeof(XCBatchTicket);
   uchar raw[]; ArrayResize(raw, sz); StructToCharArray(t, raw);
   W(StringFormat("SIZE,XCBatchTicket,%d", sz));

   uchar nd[]; int cnt = 0; int off = 0;

   NeedleU64(0x1111111111111111, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCBatchTicket,position_ticket,%d,%d", off, cnt));
   NeedleU64(0x2222222222222222, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCBatchTicket,position_identifier,%d,%d", off, cnt));
   NeedleI64(0x3333333333333333, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCBatchTicket,mapping_id,%d,%d", off, cnt));
   NeedleI32(0x40404040, nd); off = FindPattern(raw, sz, nd, 4, cnt);
   W(StringFormat("FIELD,XCBatchTicket,side,%d,%d", off, cnt));
   NeedleF64(0.1, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCBatchTicket,volume,%d,%d", off, cnt));
   NeedleI64(0x5555555555555555, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCBatchTicket,snapshot_version,%d,%d", off, cnt));
   NeedleF64(0.01, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCBatchTicket,volume_step,%d,%d", off, cnt));
   NeedleBytes(0xA0, SYMBOL_BYTES, nd); off = FindPattern(raw, sz, nd, SYMBOL_BYTES, cnt);
   W(StringFormat("FIELD,XCBatchTicket,symbol,%d,%d", off, cnt));
   NeedleBytes(0xD0, RESERVED_BYTES, nd); off = FindPattern(raw, sz, nd, RESERVED_BYTES, cnt);
   W(StringFormat("FIELD,XCBatchTicket,reserved,%d,%d", off, cnt));
}

//+------------------------------------------------------------------+
//| XCAckHeader                                                      |
//+------------------------------------------------------------------+
void ProbeAckHeader() {
   XCAckHeader a; ZeroMemory(a);
   a.slot_state    = 0x10101010;
   a.generation    = 0x1111111111111111;
   a.result_seq    = 0x2222222222222222;
   a.ack_type      = 0x30303030;
   a.batch_id_len  = 0x40404040;
   a.item_count    = 0x50505050;
   a.created_at_ms = 0x3333333333333333;
   a.checksum      = 0x4444444444444444;
   SetByteRange(a.batch_id, BATCH_ID_BYTES, 0xA0);
   SetByteRange(a.reserved, RESERVED_BYTES, 0xD0);

   int sz = sizeof(XCAckHeader);
   uchar raw[]; ArrayResize(raw, sz); StructToCharArray(a, raw);
   W(StringFormat("SIZE,XCAckHeader,%d", sz));

   uchar nd[]; int cnt = 0; int off = 0;

   NeedleI32(0x10101010, nd); off = FindPattern(raw, sz, nd, 4, cnt);
   W(StringFormat("FIELD,XCAckHeader,slot_state,%d,%d", off, cnt));
   NeedleI64(0x1111111111111111, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCAckHeader,generation,%d,%d", off, cnt));
   NeedleI64(0x2222222222222222, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCAckHeader,result_seq,%d,%d", off, cnt));
   NeedleI32(0x30303030, nd); off = FindPattern(raw, sz, nd, 4, cnt);
   W(StringFormat("FIELD,XCAckHeader,ack_type,%d,%d", off, cnt));
   NeedleI32(0x40404040, nd); off = FindPattern(raw, sz, nd, 4, cnt);
   W(StringFormat("FIELD,XCAckHeader,batch_id_len,%d,%d", off, cnt));
   NeedleI32(0x50505050, nd); off = FindPattern(raw, sz, nd, 4, cnt);
   W(StringFormat("FIELD,XCAckHeader,item_count,%d,%d", off, cnt));
   NeedleI64(0x3333333333333333, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCAckHeader,created_at_ms,%d,%d", off, cnt));
   NeedleI64(0x4444444444444444, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCAckHeader,checksum,%d,%d", off, cnt));
   NeedleBytes(0xA0, BATCH_ID_BYTES, nd); off = FindPattern(raw, sz, nd, BATCH_ID_BYTES, cnt);
   W(StringFormat("FIELD,XCAckHeader,batch_id,%d,%d", off, cnt));
   NeedleBytes(0xD0, RESERVED_BYTES, nd); off = FindPattern(raw, sz, nd, RESERVED_BYTES, cnt);
   W(StringFormat("FIELD,XCAckHeader,reserved,%d,%d", off, cnt));
}

//+------------------------------------------------------------------+
//| XCAckItem                                                        |
//+------------------------------------------------------------------+
void ProbeAckItem() {
   XCAckItem it; ZeroMemory(it);
   it.position_ticket        = 0x1111111111111111;
   it.position_identifier    = 0x2222222222222222;
   it.lease_version          = 0x3333333333333333;
   it.grant_seq              = 0x4444444444444444;
   it.fence_epoch_checked    = 0x5555555555555555;
   it.submit_intent_state    = 0x60606060;
   it.call_attempted         = 0x70707070;
   it.submit_retcode         = 0x0A0A0A0A;
   it.submit_result          = 0x1212121212121212;
   it.deal_count             = 0x0B0B0B0B;
   it.closed_volume_units    = 0x1313131313131313;
   it.remaining_volume_units = 0x1414141414141414;
   SetByteRange(it.client_intent_id, BATCH_ID_BYTES, 0xA0);
   it.terminal_request_id    = 0x1515151515151515;
   SetByteRange(it.reserved, RESERVED_BYTES, 0xD0);

   int sz = sizeof(XCAckItem);
   uchar raw[]; ArrayResize(raw, sz); StructToCharArray(it, raw);
   W(StringFormat("SIZE,XCAckItem,%d", sz));

   uchar nd[]; int cnt = 0; int off = 0;

   NeedleU64(0x1111111111111111, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCAckItem,position_ticket,%d,%d", off, cnt));
   NeedleU64(0x2222222222222222, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCAckItem,position_identifier,%d,%d", off, cnt));
   NeedleU64(0x3333333333333333, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCAckItem,lease_version,%d,%d", off, cnt));
   NeedleU64(0x4444444444444444, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCAckItem,grant_seq,%d,%d", off, cnt));
   NeedleU64(0x5555555555555555, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCAckItem,fence_epoch_checked,%d,%d", off, cnt));
   NeedleI32(0x60606060, nd); off = FindPattern(raw, sz, nd, 4, cnt);
   W(StringFormat("FIELD,XCAckItem,submit_intent_state,%d,%d", off, cnt));
   NeedleI32(0x70707070, nd); off = FindPattern(raw, sz, nd, 4, cnt);
   W(StringFormat("FIELD,XCAckItem,call_attempted,%d,%d", off, cnt));
   NeedleI32(0x0A0A0A0A, nd); off = FindPattern(raw, sz, nd, 4, cnt);
   W(StringFormat("FIELD,XCAckItem,submit_retcode,%d,%d", off, cnt));
   NeedleI64(0x1212121212121212, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCAckItem,submit_result,%d,%d", off, cnt));
   NeedleI32(0x0B0B0B0B, nd); off = FindPattern(raw, sz, nd, 4, cnt);
   W(StringFormat("FIELD,XCAckItem,deal_count,%d,%d", off, cnt));
   NeedleI64(0x1313131313131313, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCAckItem,closed_volume_units,%d,%d", off, cnt));
   NeedleI64(0x1414141414141414, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCAckItem,remaining_volume_units,%d,%d", off, cnt));
   NeedleBytes(0xA0, BATCH_ID_BYTES, nd); off = FindPattern(raw, sz, nd, BATCH_ID_BYTES, cnt);
   W(StringFormat("FIELD,XCAckItem,client_intent_id,%d,%d", off, cnt));
   NeedleU64(0x1515151515151515, nd); off = FindPattern(raw, sz, nd, 8, cnt);
   W(StringFormat("FIELD,XCAckItem,terminal_request_id,%d,%d", off, cnt));
   NeedleBytes(0xD0, RESERVED_BYTES, nd); off = FindPattern(raw, sz, nd, RESERVED_BYTES, cnt);
   W(StringFormat("FIELD,XCAckItem,reserved,%d,%d", off, cnt));
}

//+------------------------------------------------------------------+
//| 往返测试（§6.5）                                                  |
//+------------------------------------------------------------------+
void RtLine(string name, bool ok) {
   W(StringFormat("RT,%s,%s", name, ok ? "PASS" : "FAIL"));
}

void RoundTrip() {
   ulong BIG = 9007199254740993;              // 2^53+1, 超出 double 精确范围
   ulong E63 = 9223372036854788153;           // 2^63+12345
   ulong G60 = 1152921504606846977;           // 2^60+1
   long  I62 = 4611686018427387907;           // 2^62+3

   // --- P1-2 极大 ticket + P0-2 双 ticket 不串位 ---
   XCBatchTicket t; ZeroMemory(t);
   t.position_ticket     = BIG;
   t.position_identifier = BIG + 2;
   t.mapping_id          = (long)4611686018427387911;
   t.snapshot_version    = (long)2305843009213693961;
   t.side                = 1;
   t.volume              = 0.01;
   t.volume_step         = 0.01;
   SetStr(t.symbol, SYMBOL_BYTES, "XAUUSD");
   uchar tb[]; ArrayResize(tb, sizeof(XCBatchTicket)); StructToCharArray(t, tb);
   XCBatchTicket t2; CharArrayToStruct(t2, tb);
   RtLine("P1-2 position_ticket 2^53+1 往返无损", t2.position_ticket == BIG);
   RtLine("P0-2 position_ticket/position_identifier 不串位",
          t2.position_ticket == BIG && t2.position_identifier == BIG + 2);
   RtLine("P1-2 mapping_id/snapshot_version 极大值无损",
          t2.mapping_id == (long)4611686018427387911 && t2.snapshot_version == (long)2305843009213693961);
   string sym = "";
   for(int i = 0; i < SYMBOL_BYTES; i++) { if(t2.symbol[i] == 0) break; sym += CharToString((uchar)t2.symbol[i]); }
   RtLine("symbol 字节往返", sym == "XAUUSD");

   // --- P0-3 emergency_epoch / fence ---
   XCBatchHeader h; ZeroMemory(h);
   h.emergency_epoch = E63;
   h.lease_version   = G60;
   h.grant_seq       = G60 + 1;
   h.generation      = I62;
   h.command_seq     = I62 + 1;
   h.writer_epoch    = I62 + 2;
   h.created_at_ms   = 1797057859025;
   h.checksum        = -1;
   h.ticket_count    = MAX_BATCH_TICKETS;
   SetStr(h.batch_id, BATCH_ID_BYTES, "7f3c1a2e-9b4d-4c8a-b1e2-0d5f6a7c8b90");
   uchar hb[]; ArrayResize(hb, sizeof(XCBatchHeader)); StructToCharArray(h, hb);
   XCBatchHeader h2; CharArrayToStruct(h2, hb);
   RtLine("P0-3 emergency_epoch ulong 往返(>2^63)", h2.emergency_epoch == E63);
   RtLine("P1-2/P1-3 lease_version/grant_seq ulong 往返",
          h2.lease_version == G60 && h2.grant_seq == G60 + 1);
   RtLine("generation/command_seq/writer_epoch int64 往返",
          h2.generation == I62 && h2.command_seq == I62 + 1 && h2.writer_epoch == I62 + 2);
   RtLine("created_at_ms/checksum 往返", h2.created_at_ms == 1797057859025 && h2.checksum == -1);
   string bid = "";
   for(int i = 0; i < BATCH_ID_BYTES; i++) { if(h2.batch_id[i] == 0) break; bid += CharToString((uchar)h2.batch_id[i]); }
   RtLine("batch_id 36 字节往返", bid == "7f3c1a2e-9b4d-4c8a-b1e2-0d5f6a7c8b90");

   // --- P0-3 fence_epoch_checked / P0-A1 terminal_request_id / client_intent_id ---
   XCAckItem it; ZeroMemory(it);
   it.fence_epoch_checked = E63;
   it.terminal_request_id = (ulong)4611686018427387995;
   SetStr(it.client_intent_id, BATCH_ID_BYTES, "5a1c9e77-2b3d-4f60-8a91-7c2e4d6f8a03");
   it.closed_volume_units    = 60;
   it.remaining_volume_units = 40;
   it.deal_count             = 2;
   uchar ib[]; ArrayResize(ib, sizeof(XCAckItem)); StructToCharArray(it, ib);
   XCAckItem it2; CharArrayToStruct(it2, ib);
   RtLine("P0-3 fence_epoch_checked ulong 往返", it2.fence_epoch_checked == E63);
   RtLine("P0-A1 terminal_request_id ulong 往返", it2.terminal_request_id == (ulong)4611686018427387995);
   string cid = "";
   for(int i = 0; i < BATCH_ID_BYTES; i++) { if(it2.client_intent_id[i] == 0) break; cid += CharToString((uchar)it2.client_intent_id[i]); }
   RtLine("P0-A1 client_intent_id 原值回传", cid == "5a1c9e77-2b3d-4f60-8a91-7c2e4d6f8a03");
   RtLine("整数单位 closed/remaining_volume_units 往返",
          it2.closed_volume_units == 60 && it2.remaining_volume_units == 40);

   // --- P0-A3 提交边界字段 ---
   for(int ct = 5; ct <= 6; ct++) {
      XCBatchHeader x; ZeroMemory(x); x.command_type = ct;
      uchar xb[]; ArrayResize(xb, sizeof(XCBatchHeader)); StructToCharArray(x, xb);
      XCBatchHeader x2; CharArrayToStruct(x2, xb);
      RtLine(StringFormat("command_type=%d 往返", ct), x2.command_type == ct);
   }
   for(int at = 6; at <= 10; at++) {
      XCAckHeader x; ZeroMemory(x); x.ack_type = at;
      uchar xb[]; ArrayResize(xb, sizeof(XCAckHeader)); StructToCharArray(x, xb);
      XCAckHeader x2; CharArrayToStruct(x2, xb);
      RtLine(StringFormat("ack_type=%d 往返", at), x2.ack_type == at);
   }
   for(int st = 0; st <= 3; st++) {
      XCAckItem x; ZeroMemory(x); x.submit_intent_state = st;
      uchar xb[]; ArrayResize(xb, sizeof(XCAckItem)); StructToCharArray(x, xb);
      XCAckItem x2; CharArrayToStruct(x2, xb);
      RtLine(StringFormat("submit_intent_state=%d 往返", st), x2.submit_intent_state == st);
   }
   for(int ca = 0; ca <= 1; ca++) {
      XCAckItem x; ZeroMemory(x); x.call_attempted = ca;
      uchar xb[]; ArrayResize(xb, sizeof(XCAckItem)); StructToCharArray(x, xb);
      XCAckItem x2; CharArrayToStruct(x2, xb);
      RtLine(StringFormat("call_attempted=%d 往返", ca), x2.call_attempted == ca);
   }

   // --- batch_id_len 语义 ---
   XCAckHeader y; ZeroMemory(y);
   SetStr(y.batch_id, BATCH_ID_BYTES, "7f3c1a2e-9b4d-4c8a-b1e2-0d5f6a7c8b90");
   y.batch_id_len = 36;
   uchar yb[]; ArrayResize(yb, sizeof(XCAckHeader)); StructToCharArray(y, yb);
   XCAckHeader y2; CharArrayToStruct(y2, yb);
   RtLine("batch_id_len 为有效字节数语义", y2.batch_id_len == 36);

   // --- 区域长度 ---
   W(StringFormat("REGION,cmd,%d", sizeof(XCBatchHeader) + sizeof(XCBatchTicket) * MAX_BATCH_TICKETS));
   W(StringFormat("REGION,ack,%d", sizeof(XCAckHeader) + sizeof(XCAckItem) * MAX_BATCH_TICKETS));
}

//+------------------------------------------------------------------+
int OnInit() {
   g_file = FileOpen("xcat_layout_mql5.csv", FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(g_file == INVALID_HANDLE) {
      Print("XCAT LayoutProbe: 无法创建结果文件 err=", GetLastError());
      return(INIT_FAILED);
   }
   W("# XCAT F1 layout probe (MQL5 side)");
   W(StringFormat("META,build,%d", TerminalInfoInteger(TERMINAL_BUILD)));

   ProbeHeader();
   ProbeTicket();
   ProbeAckHeader();
   ProbeAckItem();
   RoundTrip();

   FileClose(g_file);
   g_file = INVALID_HANDLE;
   Print("XCAT LayoutProbe: 完成, 结果写入 MQL5/Files/xcat_layout_mql5.csv");
   return(INIT_SUCCEEDED);
}

void OnDeinit(const int reason) {
   if(g_file != INVALID_HANDLE) FileClose(g_file);
}

void OnTick() {}
