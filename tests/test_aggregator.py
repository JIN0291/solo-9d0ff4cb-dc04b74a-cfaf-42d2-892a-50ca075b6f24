"""聚合转发单元测试：GSB2 信封、三上限触发、换轮、改配、守恒。

不依赖 Flask / 真实网络：发送器用一个线程安全的假 send 收集聚合包，
聚合器自身的 flusher 线程仍是真实线程（等待到期路径靠它驱动）。
"""
from __future__ import annotations

import threading
import time
import unittest

from app.aggregator import (AGG_HEADER_SIZE, ITEM_PREFIX_SIZE,
                            AggregateFormatError, AggregationConfig,
                            FlushReason, MIN_PAYLOAD_BYTES,
                            PacketAggregator, build_aggregate, parse_aggregate)
from app.protocol import HEADER_SIZE, build_packet


def raw_packet(business_id: int, token: int = 7, payload: bytes = b"") -> bytes:
    return build_packet(business_id, sample_id=1, seq=business_id - 1,
                        round_token=token, payload=payload)


class FakeSender:
    """记录每次真正发出的 UDP 数据报；可模拟 sendto 失败。"""

    def __init__(self, fail: bool = False) -> None:
        self._lock = threading.Lock()
        self.datagrams: list[bytes] = []
        self.fail = fail

    def __call__(self, datagram: bytes) -> None:
        if self.fail:
            raise OSError("simulated send failure")
        with self._lock:
            self.datagrams.append(datagram)

    def items(self) -> list[tuple[int, list[bytes]]]:
        out = []
        for dg in self.datagrams:
            out.append(parse_aggregate(dg))
        return out

    def flatten_ids(self) -> list[int]:
        from app.protocol import parse_packet
        ids = []
        for _token, raws in self.items():
            for raw in raws:
                ids.append(parse_packet(raw).business_id)
        return ids


class EnvelopeTests(unittest.TestCase):
    def test_build_and_parse_roundtrip_keeps_order_and_bytes(self):
        raws = [raw_packet(i, payload=bytes([i] * 4)) for i in range(1, 6)]
        dg = build_aggregate(7, raws)
        token, parsed = parse_aggregate(dg)
        self.assertEqual(token, 7)
        self.assertEqual(parsed, raws)  # 原报文字节完全不变、顺序不变

    def test_empty_and_bad_envelope_rejected(self):
        with self.assertRaises(AggregateFormatError):
            build_aggregate(7, [])
        with self.assertRaises(AggregateFormatError):
            parse_aggregate(b"short")
        bad = bytearray(build_aggregate(7, [raw_packet(1)]))
        bad[0] = ord("X")
        with self.assertRaises(AggregateFormatError):
            parse_aggregate(bytes(bad))

    def test_truncated_item_and_trailing_bytes_rejected(self):
        dg = bytearray(build_aggregate(7, [raw_packet(1), raw_packet(2)]))
        with self.assertRaises(AggregateFormatError):
            parse_aggregate(bytes(dg[:-3]))  # 尾部截断
        with self.assertRaises(AggregateFormatError):
            parse_aggregate(bytes(dg) + b"x")  # 多余字节

    def test_config_rejects_payload_smaller_than_largest_single(self):
        with self.assertRaises(ValueError):
            AggregationConfig(max_payload_bytes=MIN_PAYLOAD_BYTES - 1)
        # 边界值合法：恰好装得下最大原报文（30 头 + 1200 载荷）。
        cfg = AggregationConfig(max_packets=1,
                                max_payload_bytes=MIN_PAYLOAD_BYTES)
        self.assertEqual(
            cfg.datagram_size(1, HEADER_SIZE + 1200), MIN_PAYLOAD_BYTES)


class AggregatorTests(unittest.TestCase):
    def test_max_packets_flushes_immediately(self):
        sender = FakeSender()
        agg = PacketAggregator(AggregationConfig(
            max_packets=3, max_payload_bytes=4000, max_wait_ms=500), sender)
        try:
            for i in range(1, 7):  # 同一轮 6 条 -> 2 个聚合包
                agg.offer(7, raw_packet(i))
            self.assertTrue(_wait(lambda: len(sender.datagrams) == 2))
            items = sender.items()
            self.assertEqual([len(r) for _t, r in items], [3, 3])
            self.assertEqual(sender.flatten_ids(), [1, 2, 3, 4, 5, 6])
            snap = agg.snapshot()
            self.assertEqual(snap["agg_packets"], 2)
            self.assertEqual(snap["original_packets"], 6)
            self.assertEqual(snap["saved_udp_packets"], 4)
            self.assertEqual(snap["flush_by_reason"]["max_packets"], 2)
        finally:
            agg.stop()

    def test_max_payload_starts_new_packet_for_oversize_item(self):
        sender = FakeSender()
        # 单条原报文 1030 字节；两条聚合需 12 + 4 + 2060 = 2076。
        # 上限取合法最小值附近的 1300：单条（12 + 2 + 1030 = 1044）装得下，
        # 两条装不下，第二条必然先冲掉旧桶、自己另起单包（与 flusher 时序无关）。
        cfg = AggregationConfig(max_packets=8, max_payload_bytes=1300,
                                max_wait_ms=500)
        agg = PacketAggregator(cfg, sender)
        try:
            big = raw_packet(1, payload=b"a" * 1000)   # 1030 字节
            big2 = raw_packet(2, payload=b"b" * 1000)
            agg.offer(7, big)
            agg.offer(7, big2)  # 装不进 -> 旧桶（1 条）先发，自己另起
            self.assertTrue(_wait(lambda: len(sender.datagrams) == 1))
            token, first = sender.items()[0]
            self.assertEqual(token, 7)
            self.assertEqual(first, [big])
            agg.flush()
            self.assertTrue(_wait(lambda: len(sender.datagrams) == 2))
            self.assertEqual(sender.items()[1][1], [big2])
            # 没有任何原报文被重复或丢弃
            self.assertEqual(sender.flatten_ids(), [1, 2])
            self.assertEqual(
                agg.snapshot()["flush_by_reason"]["max_payload"], 1)
        finally:
            agg.stop()

    def test_timer_flushes_after_wait(self):
        sender = FakeSender()
        agg = PacketAggregator(AggregationConfig(
            max_packets=100, max_payload_bytes=60000, max_wait_ms=30),
            sender)
        try:
            agg.offer(7, raw_packet(1))
            agg.offer(7, raw_packet(2))
            # 未到等待期：桶里还留着
            time.sleep(0.01)
            self.assertEqual(len(sender.datagrams), 0)
            self.assertTrue(_wait(lambda: len(sender.datagrams) == 1,
                                  timeout=1.0))
            token, raws = sender.items()[0]
            self.assertEqual(token, 7)
            self.assertEqual(len(raws), 2)
            self.assertEqual(
                agg.snapshot()["flush_by_reason"]["timer"], 1)
        finally:
            agg.stop()

    def test_round_switch_flushes_old_bucket_and_keeps_rounds_separate(self):
        sender = FakeSender()
        agg = PacketAggregator(AggregationConfig(
            max_packets=100, max_payload_bytes=60000, max_wait_ms=500),
            sender)
        try:
            agg.offer(7, raw_packet(1, token=7))
            agg.offer(7, raw_packet(2, token=7))
            agg.offer(8, raw_packet(3, token=8))  # 换轮：旧桶立即发
            self.assertTrue(_wait(lambda: len(sender.datagrams) == 1))
            token, first = sender.items()[0]
            self.assertEqual(token, 7)
            self.assertEqual(sender.flatten_ids(), [1, 2])
            agg.flush()
            self.assertTrue(_wait(lambda: len(sender.datagrams) == 2))
            self.assertEqual(sender.items()[1][0], 8)  # 新桶带新令牌
            self.assertEqual(
                agg.snapshot()["flush_by_reason"]["round_switch"], 1)
        finally:
            agg.stop()

    def test_max_packets_one_disables_aggregation(self):
        sender = FakeSender()
        agg = PacketAggregator(AggregationConfig(
            max_packets=1, max_payload_bytes=4000, max_wait_ms=500), sender)
        try:
            for i in range(1, 4):
                agg.offer(7, raw_packet(i))
            self.assertTrue(_wait(lambda: len(sender.datagrams) == 3))
            self.assertTrue(all(len(r) == 1 for _t, r in sender.items()))
            self.assertEqual(agg.snapshot()["saved_udp_packets"], 0)
        finally:
            agg.stop()

    def test_reconfigure_flushes_then_applies_new_limits(self):
        sender = FakeSender()
        agg = PacketAggregator(AggregationConfig(
            max_packets=100, max_payload_bytes=60000, max_wait_ms=500),
            sender)
        try:
            agg.offer(7, raw_packet(1))
            agg.configure(AggregationConfig(
                max_packets=2, max_payload_bytes=60000, max_wait_ms=500))
            self.assertTrue(_wait(lambda: len(sender.datagrams) == 1))
            self.assertEqual(sender.flatten_ids(), [1])  # 旧桶不丢
            for i in range(2, 6):  # 新上限：每 2 条一包
                agg.offer(7, raw_packet(i))
            self.assertTrue(_wait(lambda: len(sender.datagrams) == 3))
            self.assertEqual([len(r) for _t, r in sender.items()],
                             [1, 2, 2])
        finally:
            agg.stop()

    def test_each_original_appears_exactly_once_under_mixed_limits(self):
        sender = FakeSender()
        cfg = AggregationConfig(max_packets=3, max_payload_bytes=1320,
                                max_wait_ms=20)
        agg = PacketAggregator(cfg, sender)
        try:
            for i in range(1, 25):
                payload = bytes([i & 0xFF]) * (0 if i % 3 else 900)
                agg.offer(7, raw_packet(i, payload=payload))
            agg.stop()  # 显式冲净
        finally:
            pass
        ids = sender.flatten_ids()
        self.assertEqual(sorted(ids), list(range(1, 25)))  # 无重复/无丢失
        self.assertEqual(len(ids), len(set(ids)))
        # 每个聚合包都不超过载荷上限
        for dg in sender.datagrams:
            self.assertLessEqual(len(dg), cfg.max_payload_bytes)

    def test_send_failure_is_counted_not_raised(self):
        sender = FakeSender(fail=True)
        agg = PacketAggregator(AggregationConfig(
            max_packets=1, max_payload_bytes=4000, max_wait_ms=500), sender)
        try:
            agg.offer(7, raw_packet(1))  # 不应抛异常
            self.assertTrue(
                _wait(lambda: agg.snapshot()["send_errors"] >= 1))
        finally:
            agg.stop()

    def test_datagram_size_formula(self):
        cfg = AggregationConfig()
        raw_total = 2 * 100
        self.assertEqual(
            cfg.datagram_size(2, raw_total),
            AGG_HEADER_SIZE + 2 * ITEM_PREFIX_SIZE + raw_total)


def _wait(predicate, timeout: float = 1.0, interval: float = 0.005) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


if __name__ == "__main__":
    unittest.main()
