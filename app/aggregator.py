"""UDP 遥测出口的可调报文聚合转发。

console 业务端口收到的 GSB1 原报文不再逐条 ``sendto``，而是交给
:class:`PacketAggregator`：只把**同一轮连续收到**的报文按到达先后装进
一个 GSB2 聚合包，再用一个 UDP 数据报转发到 agent 落地端。

三个可调上限（值班员在网页上改，立即生效）：

* ``max_packets``：单个聚合包最多装多少条原报文；
* ``max_payload_bytes``：单个聚合包的最大 **UDP 载荷字节**（含 GSB2 头与
  每条原报文的 2 字节长度前缀）；
* ``max_wait_ms``：首条报文入桶后最长等待多久，到期立即发送。

任一上限达到立即发送；等待到期也要发送；装不进当前上限的报文先把当前桶
送走、再另起一个（单独成包）。每条原报文在整个生命周期里只会被取出一次，
且以原始字节（GSB1 整包，字节不变）放进聚合包，agent 拆包后逐条登记。

GSB2 聚合包线格式（网络字节序）::

    magic        4s   b"GSB2"
    version      B    1
    kind         B    2=聚合转发
    round_token  I    桶内原报文共同的轮次令牌
    count        H    原报文条数（1..65535）
    之后重复 count 次：
        length     H   原报文整包字节数（含 GSB1 头）
        original  ...  原报文整包（字节不变）
"""
from __future__ import annotations

import enum
import struct
import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Callable

AGG_MAGIC = b"GSB2"
AGG_VERSION = 1
AGG_KIND = 2
AGG_HEADER = struct.Struct("!4sBBIH")
AGG_HEADER_SIZE = AGG_HEADER.size  # 12
ITEM_PREFIX = struct.Struct("!H")
ITEM_PREFIX_SIZE = ITEM_PREFIX.size  # 2

# 最大的 GSB1 原报文 = 30 字节头 + 1200 字节载荷；单包聚合必须装得下它。
SINGLE_RAW_MAX = 30 + 1200
# 12 字节 GSB2 头 + 2 字节长度前缀 + 1230 字节最大原报文 = 1244。
MIN_PAYLOAD_BYTES = AGG_HEADER_SIZE + ITEM_PREFIX_SIZE + SINGLE_RAW_MAX  # 1244
MAX_PAYLOAD_BYTES = 65507  # IPv4 单个 UDP 数据报的最大载荷


class AggregateFormatError(ValueError):
    pass


class FlushReason(str, enum.Enum):
    MAX_PACKETS = "max_packets"
    MAX_PAYLOAD = "max_payload"
    TIMER = "timer"
    ROUND_SWITCH = "round_switch"
    RECONFIGURE = "reconfigure"
    STOP = "stop"
    MANUAL = "manual"


@dataclass(frozen=True)
class AggregationConfig:
    """聚合三上限。取值范围在创建时严格校验。"""

    max_packets: int = 16
    max_payload_bytes: int = 1400
    max_wait_ms: float = 20.0

    def __post_init__(self) -> None:
        if not 1 <= int(self.max_packets) <= 65535:
            raise ValueError("max_packets 必须在 1..65535")
        if not MIN_PAYLOAD_BYTES <= int(self.max_payload_bytes) <= MAX_PAYLOAD_BYTES:
            raise ValueError(
                f"max_payload_bytes 必须在 {MIN_PAYLOAD_BYTES}..{MAX_PAYLOAD_BYTES}"
                f"（至少要能装下最大的单条原报文 {SINGLE_RAW_MAX} 字节）")
        if not 1.0 <= float(self.max_wait_ms) <= 60000.0:
            raise ValueError("max_wait_ms 必须在 1..60000")

    def datagram_size(self, n_items: int, raw_total: int) -> int:
        """装 ``n_items`` 条、原报文合计 ``raw_total`` 字节时的 UDP 载荷大小。"""
        return AGG_HEADER_SIZE + n_items * ITEM_PREFIX_SIZE + raw_total


def build_aggregate(round_token: int, raw_packets: list[bytes]) -> bytes:
    """把同一轮的若干原报文按顺序封成一个 GSB2 聚合包。"""
    if not raw_packets:
        raise AggregateFormatError("空聚合包")
    if len(raw_packets) > 65535:
        raise AggregateFormatError("聚合条数超出 UInt16")
    if not 0 <= round_token <= 0xFFFFFFFF:
        raise AggregateFormatError("round_token 超出 UInt32 范围")
    parts = [AGG_HEADER.pack(AGG_MAGIC, AGG_VERSION, AGG_KIND,
                             round_token, len(raw_packets))]
    for raw in raw_packets:
        if len(raw) > 0xFFFF:
            raise AggregateFormatError("原报文超出 UInt16 长度")
        parts.append(ITEM_PREFIX.pack(len(raw)))
        parts.append(raw)
    return b"".join(parts)


def parse_aggregate(data: bytes) -> tuple[int, list[bytes]]:
    """拆一个 GSB2 聚合包，返回 (轮次令牌, 原报文整包列表，保持先后顺序)。

    严格校验头与每条长度前缀；任何截断/魔数不符都抛
    :class:`AggregateFormatError`，由调用方计入 parse_errors。
    """
    if len(data) < AGG_HEADER_SIZE:
        raise AggregateFormatError("聚合包短于协议头")
    magic, version, kind, round_token, count = AGG_HEADER.unpack_from(data)
    if magic != AGG_MAGIC:
        raise AggregateFormatError("聚合包 magic 不匹配")
    if version != AGG_VERSION:
        raise AggregateFormatError(f"不支持的聚合包版本 {version}")
    if kind != AGG_KIND:
        raise AggregateFormatError(f"未知聚合包类型 {kind}")
    offset = AGG_HEADER_SIZE
    out: list[bytes] = []
    for _ in range(count):
        if offset + ITEM_PREFIX_SIZE > len(data):
            raise AggregateFormatError("聚合包长度前缀截断")
        (length,) = ITEM_PREFIX.unpack_from(data, offset)
        offset += ITEM_PREFIX_SIZE
        if offset + length > len(data):
            raise AggregateFormatError("聚合包原报文截断")
        out.append(data[offset:offset + length])
        offset += length
    if offset != len(data):
        raise AggregateFormatError("聚合包尾部有多余字节")
    return round_token, out


class PacketAggregator:
    """线程安全的聚合转发器。``offer`` 永不阻塞在网络发送上。

    内部只保留一个桶；桶按轮次令牌归属。换轮（令牌变化）时旧桶先整体发出，
    新报文进新桶——因此**只聚合同一轮连续到达的报文**。真正的 ``sendto``
    由独立的 flusher 线程完成，业务接收线程不被网络发送拖住。
    """

    def __init__(self, config: AggregationConfig,
                 send: Callable[[bytes], None]):
        self._cfg = config
        self._send = send
        self._cond = threading.Condition()
        self._token: int | None = None
        self._bucket: list[bytes] = []
        self._raw_total = 0
        self._deadline: float | None = None
        # 已达上限/换轮而取出、等待 flusher 真正发出的桶。放进队列而不是
        # 只留在局部变量里，唤醒后才能立即发送、不被下一轮 wait 拖延。
        self._pending: "deque[tuple[int, list[bytes], FlushReason]]" = deque()
        self._stopping = False
        # 统计（全部在锁内更新；快照在锁内拷贝）。
        self.agg_packets = 0          # 已发出的聚合包（UDP 数据报）数
        self.original_packets = 0     # 已聚合转发的原报文数
        self.flush_by_reason: dict[str, int] = {
            r.value: 0 for r in FlushReason}
        self.send_errors = 0
        self._thread = threading.Thread(target=self._loop, name="agg-flusher",
                                        daemon=True)
        self._thread.start()

    # -- 业务接收线程调用 -------------------------------------------------
    def offer(self, round_token: int, raw: bytes) -> None:
        """提交一条原报文（原始字节）。必要时先冲掉旧桶再开新桶。"""
        with self._cond:
            # 换轮：旧桶（若有）先整体发出，保证只聚合同一轮连续报文。
            if self._bucket and self._token != round_token:
                self._take_locked(FlushReason.ROUND_SWITCH)
            # 先判断这条报文装不进当前桶（条数上限或 UDP 载荷上限）。
            would_be_count = len(self._bucket) + 1
            would_be_size = self._cfg.datagram_size(
                would_be_count, self._raw_total + len(raw))
            if self._bucket and (
                    would_be_count > self._cfg.max_packets
                    or would_be_size > self._cfg.max_payload_bytes):
                # 旧桶先送走；这条报文另起一个单包桶，并按触达的上限归因。
                reason = (FlushReason.MAX_PACKETS
                          if would_be_count > self._cfg.max_packets
                          else FlushReason.MAX_PAYLOAD)
                self._take_locked(reason)
            if not self._bucket:
                self._token = round_token
                self._deadline = time.monotonic() + self._cfg.max_wait_ms / 1000.0
            self._bucket.append(raw)
            self._raw_total += len(raw)
            # 单独成桶后若恰好达到条数上限，立即发送。
            if len(self._bucket) >= self._cfg.max_packets:
                self._take_locked(FlushReason.MAX_PACKETS)
            self._cond.notify()

    def configure(self, config: AggregationConfig) -> None:
        """更换三上限；已在桶里的报文先按旧桶立即发出，再按新上限聚合。"""
        with self._cond:
            if self._bucket:
                self._take_locked(FlushReason.RECONFIGURE)
            self._cfg = config
            self._cond.notify()

    def flush(self, reason: FlushReason = FlushReason.MANUAL) -> None:
        """立即冲掉当前桶（测试/关停用）。"""
        with self._cond:
            if self._bucket:
                self._take_locked(reason)
            self._cond.notify()

    def stop(self, timeout: float = 2.0) -> None:
        with self._cond:
            if self._bucket:
                self._take_locked(FlushReason.STOP)
            self._stopping = True
            self._cond.notify_all()
        self._thread.join(timeout=timeout)

    # -- flusher 线程 ------------------------------------------------------
    def _loop(self) -> None:
        while True:
            with self._cond:
                # 等待：有待发桶立刻走；否则等到当前桶到期或被唤醒。
                while (not self._pending and not self._stopping
                       and (self._deadline is None
                            or time.monotonic() < self._deadline)):
                    if self._deadline is None:
                        self._cond.wait(timeout=0.5)
                    else:
                        self._cond.wait(
                            timeout=max(0.0, self._deadline
                                        - time.monotonic()))
                # 到期（或关停）的当前桶先取出，进入待发队列。
                if self._bucket and (
                        self._stopping or
                        (self._deadline is not None
                         and time.monotonic() >= self._deadline)):
                    self._take_locked(
                        FlushReason.STOP if self._stopping
                        else FlushReason.TIMER)
                # 关停且没有任何待发/在桶数据，才退出。
                if self._stopping and not self._pending and not self._bucket:
                    return
                batch = [self._pending.popleft()
                         for _ in range(len(self._pending))]
            # 网络发送放在锁外，不阻塞业务接收线程的 offer。
            for token, items, reason in batch:
                self._deliver(token, items, reason)

    def _take_locked(self, reason: FlushReason) -> None:
        """取出并清空当前桶（锁内），放入待发队列由 flusher 在锁外发送。"""
        if not self._bucket:
            return
        token = self._token
        items = self._bucket
        n = len(items)
        self._bucket = []
        self._raw_total = 0
        self._token = None
        self._deadline = None
        self.agg_packets += 1
        self.original_packets += n
        self.flush_by_reason[reason.value] = \
            self.flush_by_reason.get(reason.value, 0) + 1
        self._pending.append((token, items, reason))

    def _deliver(self, token: int, items: list[bytes],
                 reason: FlushReason) -> None:
        datagram = build_aggregate(token, items)
        try:
            self._send(datagram)
        except OSError:
            # 与原逐条转发口径一致：转发失败只计数，不影响业务登记。
            with self._cond:
                self.send_errors += 1

    # -- 快照 --------------------------------------------------------------
    def snapshot(self) -> dict:
        with self._cond:
            # 节省的 UDP 包 = 原报文逐条发所需数据报数 - 实际聚合包数；
            # 每包至少 1 条，因此聚合包数恒 <= 原报文数，差值不会为负。
            saved = max(0, self.original_packets - self.agg_packets)
            return {
                "config": {
                    "max_packets": self._cfg.max_packets,
                    "max_payload_bytes": self._cfg.max_payload_bytes,
                    "max_wait_ms": self._cfg.max_wait_ms,
                },
                "buffered_packets": len(self._bucket),
                "agg_packets": self.agg_packets,
                "original_packets": self.original_packets,
                "saved_udp_packets": saved,
                "flush_by_reason": dict(self.flush_by_reason),
                "send_errors": self.send_errors,
                "min_payload_bytes": MIN_PAYLOAD_BYTES,
            }
