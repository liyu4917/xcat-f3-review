# -*- coding: utf-8 -*-
"""
F1 · 批次全平共享内存结构体（Python / ctypes 侧）

对应 F0 §6.2 / §6.3 / §6.4 冻结定义。
**本模块只新增 F1 批次全平通道的结构体，绝不改动快车道 v1 映射**
（Global\\XCATCross_v1 / XCHeader / XCEvent / XCSnapshot 保持原样）。

命名（§6.1）：
  Global\\XCATCross_BatchCmd_v1    worker -> EA
  Global\\XCATCross_BatchAck_v1    EA -> worker
  Global\\XCATCross_BatchEvent_v1  唤醒事件

字段顺序与类型严格照 F0 §6.3/§6.4，**offset 由布局测试锁定，不凭注释手算**。
"""
import ctypes

# ---------------------------------------------------------------- 常量（§6.2 / §6.3 / §6.4）

MAX_BATCH_TICKETS = 64          # §6.2-7：超过明确拒绝，不静默截断

# slot_state（§6.2-2，独立 int32，非 double）
SLOT_EMPTY = 0
SLOT_WRITING = 1
SLOT_READY = 2
SLOT_ACKED = 3

# command_type（§6.3）
CMD_EXECUTE_BATCH = 1
CMD_REVOKE = 2
CMD_GRANT = 3
CMD_QUERY = 4
CMD_EMERGENCY_NOTICE = 5          # P0-A
CMD_MARK_CALL_ATTEMPTED = 6       # P0-A3
CMD_BATCH_COMPLETE = 9            # 1.8A：F4 核销后 EA 受控收口 WAL→IDLE（不下单）

# direction（§6.3）
DIR_ALL = 0
DIR_BUY_ONLY = 1
DIR_SELL_ONLY = 2

# ack_type（§6.4）
ACK_RECEIVED = 1
ACK_PERSISTED = 2
ACK_GRANTED = 3
ACK_RESULT = 4
ACK_STALE_REJECT = 5
ACK_SUBMIT_INTENT_GRANTED = 6     # P0-A：仅意图已登记
ACK_SUBMIT_INTENT_REJECT = 7
ACK_FENCE_REJECT = 8              # P0-3
ACK_CALL_ATTEMPT_GRANTED = 9      # P0-A3：一次性调用权
ACK_CALL_ATTEMPT_REJECT = 10      # P0-A3

# submit_intent_state（§6.4，P0-A / P0-A3）
SUBMIT_INTENT_NONE = 0
SUBMIT_INTENT_GRANTED = 1         # 仅意图已登记，不等于可下单
SUBMIT_INTENT_REJECT = 2
CALL_ATTEMPT_GRANTED = 3          # 调用权已消耗

# side
SIDE_BUY = 0
SIDE_SELL = 1

BATCH_ID_BYTES = 36               # UUID 文本长度
SYMBOL_BYTES = 32
RESERVED_BYTES = 8

MAP_CMD_NAME = "Global\\XCATCross_BatchCmd_v1"
MAP_ACK_NAME = "Global\\XCATCross_BatchAck_v1"
EVENT_BATCH_NAME = "Global\\XCATCross_BatchEvent_v1"


# ---------------------------------------------------------------- 结构体（§6.3 / §6.4）

class XCBatchHeader(ctypes.Structure):
    """§6.3 命令头。控制字段用整数，payload 数值用 double。

    _pack_=1：MQL5 struct 默认 1 字节对齐（相邻字段无填充），F0 §6.3/§6.4
    的 C 声明亦为紧密排列。ctypes 默认 8 字节自然对齐会插入填充导致双端
    offset 错位，故强制 pack=1 与 MQL5 对齐——由 §6.5 双端实测锁定。
    """
    _pack_ = 1
    _fields_ = [
        ("slot_state", ctypes.c_int32),          # 0/1/2/3
        ("generation", ctypes.c_int64),          # 单调序号（int64，非 double）
        ("command_seq", ctypes.c_int64),
        ("writer_epoch", ctypes.c_int64),
        ("command_type", ctypes.c_int32),        # 1..6
        ("direction", ctypes.c_int32),           # 0=ALL 1=BUY_ONLY 2=SELL_ONLY
        ("lease_version", ctypes.c_uint64),      # P1-2 整型标识
        ("grant_seq", ctypes.c_uint64),          # P1-2/P1-3 终端级单调
        ("emergency_epoch", ctypes.c_uint64),    # P0-3 围栏代次
        ("ticket_count", ctypes.c_int32),
        ("created_at_ms", ctypes.c_int64),
        ("checksum", ctypes.c_int64),
        ("batch_id", ctypes.c_ubyte * BATCH_ID_BYTES),
        ("reserved", ctypes.c_ubyte * RESERVED_BYTES),
    ]


class XCBatchTicket(ctypes.Structure):
    """§6.3 命令明细。position_ticket 与 position_identifier 是两层语义（P0-2）。

    F3 方案 C 增补（GPT P0-3）：在 reserved 之后追加逐票绑定字段，使 GRANT/CALL_AUTHORIZED
    能逐张携带真实 position_identifier / grant_seq / lease_version / emergency_epoch /
    client_intent_id，EA 逐张与本地 WAL 核对。F0 §6.3 既有字段顺序/类型不变，快车道 v1 不碰。
    """
    _pack_ = 1
    _fields_ = [
        ("position_ticket", ctypes.c_uint64),       # 实际平仓目标
        ("position_identifier", ctypes.c_uint64),   # 持仓生命周期身份
        ("mapping_id", ctypes.c_int64),             # P1-2 整型
        ("side", ctypes.c_int32),                   # 0=BUY 1=SELL
        ("volume", ctypes.c_double),                # 业务数值
        ("snapshot_version", ctypes.c_int64),       # P1-2 整型
        ("volume_step", ctypes.c_double),           # 业务数值
        ("symbol", ctypes.c_ubyte * SYMBOL_BYTES),
        ("reserved", ctypes.c_ubyte * RESERVED_BYTES),
        # ---- F3 增补：逐 ticket 身份绑定（GPT P0-3）----
        ("f3_grant_seq", ctypes.c_uint64),
        ("f3_lease_version", ctypes.c_uint64),
        ("f3_emergency_epoch", ctypes.c_uint64),
        ("f3_client_intent_id", ctypes.c_ubyte * BATCH_ID_BYTES),
    ]


class XCAckHeader(ctypes.Structure):
    """§6.4 结果头。batch_id_len 明确为有效字节数（P1-2）。"""
    _pack_ = 1
    _fields_ = [
        ("slot_state", ctypes.c_int32),
        ("generation", ctypes.c_int64),
        ("result_seq", ctypes.c_int64),
        ("ack_type", ctypes.c_int32),               # 1..10
        ("batch_id_len", ctypes.c_int32),           # 有效字节数
        ("item_count", ctypes.c_int32),
        ("created_at_ms", ctypes.c_int64),
        ("checksum", ctypes.c_int64),
        ("batch_id", ctypes.c_ubyte * BATCH_ID_BYTES),
        ("reserved", ctypes.c_ubyte * RESERVED_BYTES),
    ]


class XCAckItem(ctypes.Structure):
    """§6.4 结果明细。client_intent_id 由 EA 生成，terminal_request_id 取自 MqlTradeResult.request_id（P0-A1）。"""
    _pack_ = 1
    _fields_ = [
        ("position_ticket", ctypes.c_uint64),
        ("position_identifier", ctypes.c_uint64),
        ("lease_version", ctypes.c_uint64),
        ("grant_seq", ctypes.c_uint64),
        ("fence_epoch_checked", ctypes.c_uint64),   # P0-3 EA 提交时校验通过的围栏代次
        ("submit_intent_state", ctypes.c_int32),    # 0/1/2/3
        ("call_attempted", ctypes.c_int32),         # P0-A3：1 不证明券商已收到
        ("submit_retcode", ctypes.c_int32),
        ("submit_result", ctypes.c_int64),
        ("deal_count", ctypes.c_int32),
        ("closed_volume_units", ctypes.c_int64),    # 整数单位
        ("remaining_volume_units", ctypes.c_int64), # 整数单位
        ("client_intent_id", ctypes.c_ubyte * BATCH_ID_BYTES),
        ("terminal_request_id", ctypes.c_uint64),   # 回调前为 0
        ("reserved", ctypes.c_ubyte * RESERVED_BYTES),
    ]


STRUCTS = {
    "XCBatchHeader": XCBatchHeader,
    "XCBatchTicket": XCBatchTicket,
    "XCAckHeader": XCAckHeader,
    "XCAckItem": XCAckItem,
}


# ---------------------------------------------------------------- 布局清单

def field_manifest(struct_cls):
    """返回 [(字段名, ctypes 类型名, offset, size)]，offset 由 ctypes 结构体元数据给出。"""
    out = []
    for name, ctype in struct_cls._fields_:
        fld = getattr(struct_cls, name)
        out.append((name, ctype.__name__, fld.offset, fld.size))
    return out


def sizeof(struct_cls):
    return ctypes.sizeof(struct_cls)


def cmd_region_size():
    """命令区总长：header + MAX_BATCH_TICKETS 个 ticket。"""
    return sizeof(XCBatchHeader) + sizeof(XCBatchTicket) * MAX_BATCH_TICKETS


def ack_region_size():
    """结果区总长：header + MAX_BATCH_TICKETS 个 item。"""
    return sizeof(XCAckHeader) + sizeof(XCAckItem) * MAX_BATCH_TICKETS
