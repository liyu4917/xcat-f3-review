//+------------------------------------------------------------------+
//| XCAT_F5_Executor.mq5 -- F5 从端异步全平性能验收探针                |
//|                                                                    |
//| 命令文件驱动(OnTimer 轮询),避免 OnInit 同步平仓导致 deal 回调丢失:  |
//|   命令: MQL5/Files/xcat_f5_cmd.txt   内容 "SEQ|CMD|ARG"             |
//|   应答: MQL5/Files/xcat_f5_ack.txt   内容 key=value 逐行             |
//|   CMD: PING / PREPARE / CLOSE / CLEANUP / STATUS                    |
//|                                                                    |
//| 硬指标: T2 = 本批平仓 deal 的 max(time_msc) - min(time_msc)         |
//| 隔离: 只碰 magic=InpMagic(47119999) 的仓位,绝不碰生产 47110000      |
//| 本探针只做测试仓开平,不改快车道、不碰生产 magic、不下生产单          |
//+------------------------------------------------------------------+
#property strict
#property version   "1.00"

input string  InpSymbol    = "XAUUSD";
input double  InpVolume    = 0.01;
input int     InpDeviation = 50;
input int     InpMagic     = 47119999;
input int     InpWaitMs    = 3000;       // CLOSE 后等待成交收集的窗口

#define CMD_FILE "xcat_f5_cmd.txt"
#define ACK_FILE "xcat_f5_ack.txt"

// ---- filling mode 自动选择(优先 IOC,其次 FOK,最后 RETURN) ----
ENUM_ORDER_TYPE_FILLING PickFilling()
{
   long m = SymbolInfoInteger(InpSymbol, SYMBOL_FILLING_MODE);
   if((m & SYMBOL_FILLING_IOC) != 0)  return ORDER_FILLING_IOC;
   if((m & SYMBOL_FILLING_FOK) != 0)  return ORDER_FILLING_FOK;
   return ORDER_FILLING_RETURN;
}

// ---- 全局状态 ----
long   g_last_seq        = -1;
int    g_state           = 0;     // 0=idle 1=closing(等待成交窗口)
long   g_pending_seq     = -1;
ulong  g_deadline_ms     = 0;
int    g_close_expected  = 0;
uint   g_submit_ms       = 0;
bool   g_collect         = false;
datetime g_close_start   = 0;

struct DealRec { ulong ticket; long msc; };
DealRec g_deals[];
int     g_deal_count = 0;

//+------------------------------------------------------------------+
int CountTestPositions()
{
   int n=0;
   for(int i=PositionsTotal()-1;i>=0;i--)
   {
      ulong tk=PositionGetTicket(i);
      if(tk==0) continue;
      if(PositionGetString(POSITION_SYMBOL)!=InpSymbol) continue;
      if((long)PositionGetInteger(POSITION_MAGIC)!=InpMagic) continue;
      n++;
   }
   return n;
}

void CollectTickets(ulong &tickets[])
{
   ArrayResize(tickets,0);
   for(int i=PositionsTotal()-1;i>=0;i--)
   {
      ulong tk=PositionGetTicket(i);
      if(tk==0) continue;
      if(PositionGetString(POSITION_SYMBOL)!=InpSymbol) continue;
      if((long)PositionGetInteger(POSITION_MAGIC)!=InpMagic) continue;
      int sz=ArraySize(tickets); ArrayResize(tickets,sz+1); tickets[sz]=tk;
   }
}

bool MakeOpenReq(bool isBuy, MqlTradeRequest &req)
{
   ZeroMemory(req);
   req.action   = TRADE_ACTION_DEAL;
   req.symbol   = InpSymbol;
   req.volume   = InpVolume;
   req.type     = isBuy ? ORDER_TYPE_BUY : ORDER_TYPE_SELL;
   req.price    = isBuy ? SymbolInfoDouble(InpSymbol,SYMBOL_ASK)
                        : SymbolInfoDouble(InpSymbol,SYMBOL_BID);
   req.magic    = InpMagic;
   req.deviation= InpDeviation;
   req.type_time= ORDER_TIME_GTC;
   req.type_filling = PickFilling();
   req.comment  = "F5OPEN";
   return true;
}

bool MakeCloseReq(ulong pos_ticket, MqlTradeRequest &req)
{
   if(!PositionSelectByTicket(pos_ticket)) return false;
   bool isBuy = ((long)PositionGetInteger(POSITION_TYPE)==POSITION_TYPE_BUY);
   ZeroMemory(req);
   req.action   = TRADE_ACTION_DEAL;
   req.symbol   = InpSymbol;
   req.volume   = PositionGetDouble(POSITION_VOLUME);
   req.type     = isBuy ? ORDER_TYPE_SELL : ORDER_TYPE_BUY;
   req.price    = isBuy ? SymbolInfoDouble(InpSymbol,SYMBOL_BID)
                        : SymbolInfoDouble(InpSymbol,SYMBOL_ASK);
   req.position = pos_ticket;
   req.magic    = InpMagic;
   req.deviation= InpDeviation;
   req.type_time= ORDER_TIME_GTC;
   req.type_filling = PickFilling();
   req.comment  = "F5CLOSE";
   return true;
}

//+------------------------------------------------------------------+
void WriteAck(long seq, string cmd, string status, string body)
{
   int fh=FileOpen(ACK_FILE, FILE_WRITE|FILE_TXT|FILE_ANSI, ',');
   if(fh==INVALID_HANDLE){ Print("F5 ack open fail ",GetLastError()); return; }
   FileWrite(fh, "SEQ="+IntegerToString(seq));
   FileWrite(fh, "CMD="+cmd);
   FileWrite(fh, "STATUS="+status);
   FileWrite(fh, body);
   FileWrite(fh, "TIME="+TimeToString(TimeCurrent(),TIME_DATE|TIME_SECONDS));
   FileClose(fh);
}

string StatLine(string key, long val) { return key+"="+IntegerToString(val); }

//+------------------------------------------------------------------+
void DoPrepare(long seq, int n)
{
   int ok=0;
   for(int i=0;i<n;i++)
   {
      MqlTradeRequest req; MqlTradeResult res;
      MakeOpenReq(i%2==0, req);
      ResetLastError();
      if(OrderSend(req,res) && res.retcode==TRADE_RETCODE_DONE) ok++;
      else Print("F5 prepare #",i," fail retcode=",res.retcode," err=",GetLastError());
   }
   string body = StatLine("OPENED_OK",ok)+"\n"+StatLine("POSITIONS",CountTestPositions())
                 +"\n"+StatLine("FILLING",(long)PickFilling());
   WriteAck(seq,"PREPARE","OK",body);
}

void DoClose(long seq)
{
   ulong tickets[]; CollectTickets(tickets);
   int n=ArraySize(tickets);
   g_deal_count=0; ArrayResize(g_deals,0);
   g_collect=true;
   g_close_start=TimeCurrent();
   g_close_expected=n;
   g_pending_seq=seq;
   uint t0=GetTickCount();
   int sent=0;
   for(int i=0;i<n;i++)
   {
      MqlTradeRequest req; MqlTradeResult res;
      if(!MakeCloseReq(tickets[i],req)) continue;
      ResetLastError();
      if(OrderSendAsync(req,res)) sent++;
      else Print("F5 async send ticket=",tickets[i]," fail err=",GetLastError());
   }
   g_submit_ms=GetTickCount()-t0;
   g_deadline_ms=GetTickCount()+InpWaitMs;
   g_state=1;
   Print("F5 CLOSE sent=",sent,"/",n," submit_ms=",g_submit_ms);
}

void AddDeal(ulong ticket, long msc)
{
   for(int i=0;i<g_deal_count;i++) if(g_deals[i].ticket==ticket) return;
   int sz=ArraySize(g_deals); ArrayResize(g_deals,sz+1);
   g_deals[sz].ticket=ticket; g_deals[sz].msc=msc; g_deal_count++;
}

void FinalizeClose()
{
   g_collect=false;
   g_state=0;
   // 从历史补充(兜底 OnTradeTransaction 未命中): magic + OUT/INOUT + time>=close_start-1
   HistorySelect(g_close_start-1, TimeCurrent()+1);
   int total=HistoryDealsTotal();
   for(int i=0;i<total;i++)
   {
      ulong dt=HistoryDealGetTicket(i);
      if(dt==0) continue;
      if((long)HistoryDealGetInteger(dt,DEAL_MAGIC)!=InpMagic) continue;
      long entry=HistoryDealGetInteger(dt,DEAL_ENTRY);
      if(entry!=DEAL_ENTRY_OUT && entry!=DEAL_ENTRY_INOUT) continue;
      long dsec=(long)HistoryDealGetInteger(dt,DEAL_TIME);
      if(dsec < g_close_start-1) continue;
      AddDeal(dt, (long)HistoryDealGetInteger(dt,DEAL_TIME_MSC));
   }
   // 计算 T2
   long ms[]; ArrayResize(ms,0);
   for(int i=0;i<g_deal_count;i++)
      if(g_deals[i].msc>0){ int sz=ArraySize(ms); ArrayResize(ms,sz+1); ms[sz]=g_deals[i].msc; }
   ArraySort(ms);
   int cnt=ArraySize(ms);
   long t2 = cnt>0 ? ms[cnt-1]-ms[0] : 0;
   string body = StatLine("POSITIONS",g_close_expected)+"\n"
               + StatLine("DEALS",cnt)+"\n"
               + StatLine("T2_MS",t2)+"\n"
               + StatLine("FIRST_MSC",cnt>0?ms[0]:0)+"\n"
               + StatLine("LAST_MSC",cnt>0?ms[cnt-1]:0)+"\n"
               + StatLine("SUBMIT_MS",(long)g_submit_ms)+"\n"
               + StatLine("LEFTOVER",CountTestPositions())+"\n"
               + StatLine("FILLING",(long)PickFilling());
   WriteAck(g_pending_seq,"CLOSE","OK",body);
   Print("F5 RESULT T2=",t2,"ms deals=",cnt," leftover=",CountTestPositions());
}

void DoCleanup(long seq)
{
   ulong t[]; CollectTickets(t);
   int ok=0;
   for(int i=0;i<ArraySize(t);i++)
   {
      MqlTradeRequest req; MqlTradeResult res;
      if(MakeCloseReq(t[i],req) && OrderSend(req,res) && res.retcode==TRADE_RETCODE_DONE) ok++;
   }
   WriteAck(seq,"CLEANUP","OK",StatLine("CLOSED",ok)+"\n"+StatLine("LEFTOVER",CountTestPositions()));
}

//+------------------------------------------------------------------+
void HandleCommand(string line)
{
   string p[];
   int n=StringSplit(line,'|',p);
   if(n<2) return;
   long seq=StringToInteger(p[0]);
   if(seq<=g_last_seq) return;      // 幂等:旧 seq 忽略
   g_last_seq=seq;
   string cmd=p[1];
   string arg = n>=3 ? p[2] : "";
   if(cmd=="PING")
      WriteAck(seq,"PING","OK",StatLine("ALIVE",1)+"\n"+StatLine("FILLING",(long)PickFilling())+"\n"+StatLine("POSITIONS",CountTestPositions()));
   else if(cmd=="PREPARE") DoPrepare(seq,(int)StringToInteger(arg));
   else if(cmd=="CLOSE")   DoClose(seq);
   else if(cmd=="CLEANUP") DoCleanup(seq);
   else if(cmd=="STATUS")
      WriteAck(seq,"STATUS","OK",StatLine("STATE",g_state)+"\n"+StatLine("POSITIONS",CountTestPositions()));
   else
      WriteAck(seq,cmd,"UNKNOWN","");
}

//+------------------------------------------------------------------+
int OnInit()
{
   g_last_seq=-1; g_state=0;
   EventSetTimer(1);
   Print("=== F5 Executor init OK symbol=",InpSymbol," magic=",InpMagic," filling=",EnumToString(PickFilling())," ===");
   return(INIT_SUCCEEDED);
}

void OnTimer()
{
   if(g_state==1 && GetTickCount()>=g_deadline_ms) FinalizeClose();
   int fh=FileOpen(CMD_FILE, FILE_READ|FILE_TXT|FILE_ANSI, ',');
   if(fh==INVALID_HANDLE) return;
   string line=FileReadString(fh);
   FileClose(fh);
   FileDelete(CMD_FILE);
   if(line=="") return;
   HandleCommand(line);
}

void OnTradeTransaction(const MqlTradeTransaction &trans,
                        const MqlTradeRequest &request,
                        const MqlTradeResult &result)
{
   if(!g_collect) return;
   if(trans.type!=TRADE_TRANSACTION_DEAL_ADD) return;
   ulong dt=trans.deal;
   if(dt==0) return;
   if(!HistoryDealSelect(dt)) return;
   if((long)HistoryDealGetInteger(dt,DEAL_MAGIC)!=InpMagic) return;
   long entry=HistoryDealGetInteger(dt,DEAL_ENTRY);
   if(entry!=DEAL_ENTRY_OUT && entry!=DEAL_ENTRY_INOUT) return;
   AddDeal(dt,(long)HistoryDealGetInteger(dt,DEAL_TIME_MSC));
}

void OnDeinit(const int reason){ EventKillTimer(); }
void OnTick(){}
//+------------------------------------------------------------------+
