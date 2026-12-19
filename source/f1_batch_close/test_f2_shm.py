# -*- coding: utf-8 -*-
"""F2 共享内存命令通道测试：覆盖 F0 §6.2 一致性协议全部规则 + §6.3/§6.4 字段往返。"""
import ctypes
import threading

import pytest

from xc_batch_shm import (
    MAX_BATCH_TICKETS, SLOT_EMPTY, SLOT_READY, SLOT_WRITING,
    XCAckHeader, XCBatchHeader, XCBatchTicket,
)
from f2_shm_channel import (
    AckReader, AckWriter, BatchChannel, ChecksumMismatch, CommandReader, CommandWriter,
    MemoryBackend, NotReady, ShmError, StaleResult, TornRead, TooManyTickets,
    _to_i64, fnv1a64,
)

BID = "11111111-2222-3333-4444-555555555555"
CID = "abcdefgh-1111-2222-3333-444444444444"


def sample_tickets(n=2):
    out = []
    for i in range(n):
        out.append({
            "position_ticket": (2 ** 53 + 1) if i == 0 else 100 + i,
            "position_identifier": 9007199254740993 + i,
            "mapping_id": 70 + i,
            "side": i % 2,
            "volume": 0.1 + i,
            "snapshot_version": 10 + i,
            "volume_step": 0.01,
            "symbol": ("XAUUSD" if i % 2 == 0 else "EURUSD"),
        })
    return out


def sample_items(n=2):
    out = []
    for i in range(n):
        out.append({
            "position_ticket": (2 ** 53 + 1) if i == 0 else 100 + i,
            "position_identifier": 9007199254740993 + i,
            "lease_version": 3,
            "grant_seq": 9,
            "fence_epoch_checked": 2,
            "submit_intent_state": 3,
            "call_attempted": 1,
            "submit_retcode": 10009,
            "submit_result": 0,
            "deal_count": 1,
            "closed_volume_units": 10,
            "remaining_volume_units": 0,
            "client_intent_id": CID,
            "terminal_request_id": (2 ** 53 + 7) if i == 0 else 0,
        })
    return out


@pytest.fixture
def ch():
    return BatchChannel(MemoryBackend())


# ---------------------------------------------------------------- 基础往返
def test_cmd_roundtrip_all_fields(ch):
    ch.cmd_writer.write(command_type=1, batch_id=BID, direction=1, tickets=sample_tickets(),
                        lease_version=3, grant_seq=9, emergency_epoch=2, writer_epoch=7, now_ms=12345)
    r = ch.cmd_reader.read()
    assert r["command_type"] == 1 and r["direction"] == 1
    assert r["batch_id"] == BID and r["ticket_count"] == 2
    assert r["lease_version"] == 3 and r["grant_seq"] == 9 and r["emergency_epoch"] == 2
    assert r["writer_epoch"] == 7 and r["created_at_ms"] == 12345
    t0, t1 = r["tickets"]
    assert t0["position_ticket"] == 2 ** 53 + 1          # 极大 ticket 无损
    assert t0["position_identifier"] == 9007199254740993  # 双 ticket 不串位
    assert t0["symbol"] == "XAUUSD" and t1["symbol"] == "EURUSD"
    assert t0["side"] == 0 and t1["side"] == 1
    assert t0["mapping_id"] == 70 and t0["snapshot_version"] == 10


def test_ack_roundtrip_all_fields(ch):
    ch.ack_writer.write(ack_type=4, batch_id=BID, items=sample_items(), now_ms=54321)
    a = ch.ack_reader.read()
    assert a["ack_type"] == 4 and a["batch_id"] == BID and a["batch_id_len"] == len(BID)
    assert a["item_count"] == 2 and a["created_at_ms"] == 54321
    it0 = a["items"][0]
    assert it0["position_ticket"] == 2 ** 53 + 1
    assert it0["terminal_request_id"] == 2 ** 53 + 7
    assert it0["client_intent_id"] == CID              # 回传原值，不新建
    assert it0["submit_intent_state"] == 3 and it0["call_attempted"] == 1
    assert it0["fence_epoch_checked"] == 2 and it0["grant_seq"] == 9
    assert it0["closed_volume_units"] == 10 and it0["remaining_volume_units"] == 0


@pytest.mark.parametrize("ct", [1, 2, 3, 4, 5, 6])
def test_command_type_all_values(ch, ct):
    ch.cmd_writer.write(command_type=ct, batch_id=BID, tickets=[])
    assert ch.cmd_reader.read()["command_type"] == ct


@pytest.mark.parametrize("at", [1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
def test_ack_type_all_values(ch, at):
    ch.ack_writer.write(ack_type=at, batch_id=BID, items=[])
    assert ch.ack_reader.read()["ack_type"] == at


@pytest.mark.parametrize("sis", [0, 1, 2, 3])
def test_submit_intent_state_all_values(ch, sis):
    items = sample_items(1)
    items[0]["submit_intent_state"] = sis
    ch.ack_writer.write(ack_type=6, batch_id=BID, items=items)
    assert ch.ack_reader.read()["items"][0]["submit_intent_state"] == sis


@pytest.mark.parametrize("ca", [0, 1])
def test_call_attempted_values(ch, ca):
    items = sample_items(1)
    items[0]["call_attempted"] = ca
    ch.ack_writer.write(ack_type=9, batch_id=BID, items=items)
    assert ch.ack_reader.read()["items"][0]["call_attempted"] == ca


# ---------------------------------------------------------------- §6.2-3 generation 单调
def test_generation_monotonic(ch):
    gs = [ch.cmd_writer.write(command_type=4, batch_id=BID, tickets=[]) for _ in range(5)]
    assert gs == [1, 2, 3, 4, 5]
    assert ch.cmd_reader.read()["generation"] == 5


def test_result_seq_monotonic(ch):
    seqs = [ch.ack_writer.write(ack_type=4, batch_id=BID, items=[]) for _ in range(5)]
    assert seqs == [1, 2, 3, 4, 5]
    assert ch.ack_reader.read()["result_seq"] == 5


# ---------------------------------------------------------------- §6.2-7 超 64 拒绝
def test_cmd_rejects_more_than_64(ch):
    with pytest.raises(TooManyTickets):
        ch.cmd_writer.write(command_type=1, batch_id=BID, tickets=sample_tickets(MAX_BATCH_TICKETS + 1))
    # 拒绝不写坏槽位：之前没写过命令，读端仍应读到 EMPTY（返回 None）
    assert ch.cmd_reader.read() is None


def test_cmd_accepts_exactly_64(ch):
    ch.cmd_writer.write(command_type=1, batch_id=BID, tickets=sample_tickets(MAX_BATCH_TICKETS))
    assert ch.cmd_reader.read()["ticket_count"] == MAX_BATCH_TICKETS


def test_ack_rejects_more_than_64(ch):
    with pytest.raises(TooManyTickets):
        ch.ack_writer.write(ack_type=4, batch_id=BID, items=sample_items(MAX_BATCH_TICKETS + 1))


# ---------------------------------------------------------------- §6.2-4/5 slot_state 与撕裂
def test_reader_ignores_writing_slot(ch):
    ch.cmd_writer.write(command_type=1, batch_id=BID, tickets=sample_tickets())
    # 手动把 slot_state 打回 WRITING，读端应视为未就绪
    h = ch.cmd_region.struct_at(0, XCBatchHeader)
    h.slot_state = SLOT_WRITING
    assert ch.cmd_reader.read() is None
    h.slot_state = SLOT_READY
    assert ch.cmd_reader.read() is not None


def test_reader_ignores_empty_slot():
    be = MemoryBackend()
    from f2_shm_channel import MappedRegion
    cmd_size = ctypes.sizeof(XCBatchHeader) + ctypes.sizeof(XCBatchTicket) * MAX_BATCH_TICKETS
    region = be.open_mapping("t_empty", cmd_size, True)
    assert CommandReader(region).read() is None


def test_torn_read_generation_detected(ch):
    def tear(region):
        h = region.struct_at(0, XCBatchHeader)
        h.generation += 1  # 在 g1 之后、快照之后篡改 generation

    ch.cmd_writer.write(command_type=1, batch_id=BID, tickets=sample_tickets())
    with pytest.raises(TornRead):
        ch.cmd_reader.read(hook=tear)


def test_torn_read_slot_state_detected(ch):
    def tear(region):
        region.struct_at(0, XCBatchHeader).slot_state = SLOT_WRITING

    ch.cmd_writer.write(command_type=1, batch_id=BID, tickets=sample_tickets())
    with pytest.raises(TornRead):
        ch.cmd_reader.read(hook=tear)


def test_ack_torn_read_detected(ch):
    def tear(region):
        region.struct_at(0, XCAckHeader).generation += 1

    ch.ack_writer.write(ack_type=4, batch_id=BID, items=sample_items())
    with pytest.raises(TornRead):
        ch.ack_reader.read(hook=tear)


# ---------------------------------------------------------------- checksum 校验
def test_checksum_mismatch_detected(ch):
    ch.cmd_writer.write(command_type=1, batch_id=BID, tickets=sample_tickets())
    # 篡改 payload 中一个 ticket 的 volume，但不改 checksum
    t = ch.cmd_region.struct_at(
        ctypes.sizeof(XCBatchHeader), XCBatchTicket)
    t.volume = 99.99
    with pytest.raises(ChecksumMismatch):
        ch.cmd_reader.read()


def test_ack_checksum_mismatch_detected(ch):
    ch.ack_writer.write(ack_type=4, batch_id=BID, items=sample_items())
    from xc_batch_shm import XCAckItem
    it = ch.ack_region.struct_at(ctypes.sizeof(XCAckHeader), XCAckItem)
    it.closed_volume_units = 999
    with pytest.raises(ChecksumMismatch):
        ch.ack_reader.read()


def test_checksum_excludes_slot_state(ch):
    """写完 READY 后 checksum 应与 WRITING 时一致——证明 slot_state 不参与 checksum。"""
    ch.cmd_writer.write(command_type=1, batch_id=BID, tickets=sample_tickets())
    h = ch.cmd_region.struct_at(0, XCBatchHeader)
    ready_checksum = h.checksum
    h.slot_state = SLOT_WRITING
    # 用写端同算法重算（此时 slot_state 应为 0，_checksum 内部已置 0）
    recomputed = ch.cmd_writer._checksum(
        ctypes.sizeof(XCBatchHeader) + len(sample_tickets()) * ctypes.sizeof(XCBatchTicket))
    assert _to_i64(recomputed) == ready_checksum
    h.slot_state = SLOT_READY


def test_fnv1a64_known_vector():
    # FNV-1a 64 标准测试向量 "a" = 0xaf63dc4c8601ec8c
    assert fnv1a64(b"a") == 0xAF63DC4C8601EC8C


# ---------------------------------------------------------------- §6.2-6 旧 result_seq 丢弃
def test_stale_result_seq_rejected(ch):
    ch.ack_writer.write(ack_type=4, batch_id=BID, items=sample_items())
    first = ch.ack_reader.read()
    assert first["result_seq"] == 1
    # 篡改 result_seq 为更小值并修正 checksum（模拟旧结果回放）
    h = ch.ack_region.struct_at(0, XCAckHeader)
    h.result_seq = 0
    used = ctypes.sizeof(XCAckHeader) + h.item_count * ctypes.sizeof(__import__("xc_batch_shm").XCAckItem)
    h.checksum = _to_i64(ch.ack_writer._checksum(used))
    with pytest.raises(StaleResult):
        ch.ack_reader.read()


# ---------------------------------------------------------------- 单写者并发
def test_concurrent_writers_generation_unique(ch):
    gens = []
    lock = threading.Lock()
    barrier = threading.Barrier(16)

    def w(i):
        barrier.wait()
        g = ch.cmd_writer.write(command_type=4, batch_id=f"b{i}", tickets=[])
        with lock:
            gens.append(g)

    ts = [threading.Thread(target=w, args=(i,)) for i in range(16)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    assert sorted(gens) == list(range(1, 17))  # generation 严格单调无重复


def test_concurrent_ack_writers_seq_unique(ch):
    seqs = []
    lock = threading.Lock()
    barrier = threading.Barrier(16)

    def w(i):
        barrier.wait()
        s = ch.ack_writer.write(ack_type=4, batch_id=f"b{i}", items=[])
        with lock:
            seqs.append(s)

    ts = [threading.Thread(target=w, args=(i,)) for i in range(16)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    assert sorted(seqs) == list(range(1, 17))


# ---------------------------------------------------------------- 事件唤醒
def test_event_signaled_on_write(ch):
    ev = ch.event
    assert not ev.is_set()
    ch.cmd_writer.write(command_type=1, batch_id=BID, tickets=[])
    assert ev.is_set()


# ---------------------------------------------------------------- 映射隔离
def test_v1_mapping_untouched():
    """F2 只开 batch 三块映射，不得触碰 v1 映射名。"""
    names = BatchChannel.names()
    assert "Global\\XCATCross_BatchCmd_v1" in names.values()
    assert "Global\\XCATCross_BatchAck_v1" in names.values()
    assert "Global\\XCATCross_BatchEvent_v1" in names.values()
    assert "Global\\XCATCross_v1" not in names.values()
    assert "Global\\XCATCross_Event_v1" not in names.values()


def test_cmd_and_ack_regions_independent(ch):
    """命令区与结果区独立映射，互不覆盖。"""
    ch.cmd_writer.write(command_type=1, batch_id="cmd-batch", tickets=sample_tickets(1))
    ch.ack_writer.write(ack_type=4, batch_id="ack-batch", items=sample_items(1))
    assert ch.cmd_reader.read()["batch_id"] == "cmd-batch"
    assert ch.ack_reader.read()["batch_id"] == "ack-batch"


# ---------------------------------------------------------------- 命令结构常量语义
def test_command_type_5_6_semantics(ch):
    """command_type=5 EMERGENCY_NOTICE / 6 MARK_CALL_ATTEMPTED 的 emergency_epoch 字段往返。"""
    ch.cmd_writer.write(command_type=5, batch_id=BID, tickets=[], emergency_epoch=2 ** 32 + 7)
    r = ch.cmd_reader.read()
    assert r["command_type"] == 5 and r["emergency_epoch"] == 2 ** 32 + 7
    ch.cmd_writer.write(command_type=6, batch_id=BID, tickets=[], emergency_epoch=2 ** 32 + 8)
    r = ch.cmd_reader.read()
    assert r["command_type"] == 6 and r["emergency_epoch"] == 2 ** 32 + 8
