"""内置收发端的 Flask 无关部分：样例发送器、聚合落地端、HTTP 小工具。

拆出来是为了让真实 UDP 的端到端测试不依赖 Web 框架；``app.agent`` 只保留
Flask 路由外壳，复用这里的 :class:`SampleSender` / :class:`Sink`。
"""
from __future__ import annotations

import hashlib
import json
import socket
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from dataclasses import dataclass
from typing import Any

from .aggregator import (AGG_MAGIC, AggregateFormatError, parse_aggregate)
from .protocol import PacketFormatError, build_packet, parse_packet

MAX_SAMPLES = 200


@dataclass(frozen=True)
class AgentConfig:
    business_host: str = "console"
    business_port: int = 9100
    mirror_host: str = "console"
    mirror_port: int = 9101
    sink_host: str = "0.0.0.0"
    sink_port: int = 9300
    http_port: int = 8081


class SampleSender:
    def __init__(self, cfg: AgentConfig):
        self.cfg = cfg
        self._lock = threading.Lock()
        self._next_sample_id = 1
        self._next_business_id = 1
        self._samples: "deque[dict[str, Any]]" = deque(maxlen=MAX_SAMPLES)
        self.sent_total = 0
        self.skipped_total = 0
        self.send_errors = 0

    def send(self, *, round_token: int, source_port: int, count: int,
             payload_bytes: int = 64, gap_ms: float = 1.0,
             skip_every: int = 0,
             skip_ids: list[int] | None = None) -> dict[str, Any]:
        if not 0 <= int(round_token) <= 0xFFFFFFFF:
            raise ValueError("round_token 超出范围")
        if not 1024 <= int(source_port) <= 65535:
            raise ValueError("源端口必须在 1024..65535")
        if not 1 <= int(count) <= 500:
            raise ValueError("count 必须在 1..500")
        if not 0 <= int(payload_bytes) <= 1000:
            raise ValueError("payload_bytes 必须在 0..1000")
        if not 0 <= float(gap_ms) <= 1000:
            raise ValueError("gap_ms 必须在 0..1000")
        if not 0 <= int(skip_every) <= 500:
            raise ValueError("skip_every 必须在 0..500")
        payload = bytes((i * 37 + 11) & 0xFF for i in range(int(payload_bytes)))
        skip_set = set(int(v) for v in (skip_ids or []))

        with self._lock:
            sample_id = self._next_sample_id
            self._next_sample_id += 1
            first_id = self._next_business_id
            self._next_business_id += int(count)
        generated = list(range(first_id, first_id + int(count)))

        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind(("0.0.0.0", int(source_port)))
        except OSError as exc:
            sock.close()
            raise ValueError(f"无法绑定源端口 {source_port}: {exc}") from exc

        sent: list[int] = []
        skipped: list[int] = []
        errors: list[int] = []
        try:
            for seq, bid in enumerate(generated):
                if bid in skip_set or (
                        int(skip_every) > 0 and (seq + 1) % int(skip_every) == 0):
                    skipped.append(bid)
                    continue
                packet = build_packet(bid, sample_id=sample_id, seq=seq,
                                      round_token=int(round_token),
                                      payload=payload)
                try:
                    sock.sendto(packet, (self.cfg.business_host,
                                         self.cfg.business_port))
                    sock.sendto(packet, (self.cfg.mirror_host,
                                         self.cfg.mirror_port))
                    sent.append(bid)
                except OSError:
                    errors.append(bid)
                if float(gap_ms):
                    time.sleep(float(gap_ms) / 1000.0)
        finally:
            sock.close()

        record = {
            "sample_id": sample_id,
            "round_token": int(round_token),
            "source_port": int(source_port),
            "count": int(count),
            "payload_bytes": int(payload_bytes),
            "gap_ms": float(gap_ms),
            "skip_every": int(skip_every),
            "created_at": time.time(),
            "generated_ids": generated,
            "sent_ids": sent,
            "skipped_ids": skipped,
            "send_error_ids": errors,
        }
        with self._lock:
            self._samples.append(record)
            self.sent_total += len(sent)
            self.skipped_total += len(skipped)
            self.send_errors += len(errors)
        return record

    def get(self, sample_id: int) -> dict[str, Any] | None:
        with self._lock:
            for rec in self._samples:
                if rec["sample_id"] == sample_id:
                    return dict(rec)
        return None

    def list(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(r) for r in reversed(self._samples)]

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {"samples": len(self._samples),
                    "sent_total": self.sent_total,
                    "skipped_total": self.skipped_total,
                    "send_errors": self.send_errors,
                    "next_business_id": self._next_business_id}


class Sink:
    """业务转发落地端：接收 console 转发下来的 GSB2 聚合包并逐条登记。

    拆包后对每条原报文调用 :func:`parse_packet` 严格校验；原报文整包字节
    与发送端发出的 GSB1 字节一致（聚合/拆包只加外层信封，不改原字节）。
    兼容直接到达的裸 GSB1 报文（未开聚合或对端为旧版本）。
    """

    def __init__(self, cfg: AgentConfig):
        self.cfg = cfg
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self.received = 0                 # 登记的原报文条数（拆包后逐条）
        self.aggregate_datagrams = 0      # 收到的 GSB2 聚合包数
        self.raw_datagrams = 0            # 收到的裸 GSB1 数据报数
        self.parse_errors = 0
        self.last_business_id: int | None = None
        self.last_at: float | None = None
        # 按落地先后逐条记录：编号 + 原报文整包的 sha256，供顺序/字节核对。
        self._ordered_ids: "deque[int]" = deque(maxlen=200000)
        self._ordered_hashes: "deque[str]" = deque(maxlen=200000)
        # 保留最近的聚合数据报整包（测试/诊断用，核对信封边界与轮次隔离）。
        self._aggregate_raw: "deque[bytes]" = deque(maxlen=2000)
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF,
                                  8 * 1024 * 1024)
        except OSError:
            pass
        self._sock.bind((cfg.sink_host, cfg.sink_port))
        self._sock.settimeout(0.2)
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop, name="agent-sink",
                                        daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._sock.close()
        if self._thread:
            self._thread.join(timeout=1.0)

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                data, _addr = self._sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                return
            # 先按聚合信封拆，再回退到裸 GSB1；两条路径都严格校验。
            raw_packets: list[bytes]
            if data[:4] == AGG_MAGIC:
                try:
                    _token, raw_packets = parse_aggregate(data)
                except AggregateFormatError:
                    with self._lock:
                        self.parse_errors += 1
                    continue
                with self._lock:
                    self.aggregate_datagrams += 1
                    self._aggregate_raw.append(data)
            else:
                raw_packets = [data]
                with self._lock:
                    self.raw_datagrams += 1
            for raw in raw_packets:
                try:
                    pkt = parse_packet(raw)
                except PacketFormatError:
                    with self._lock:
                        self.parse_errors += 1
                    continue
                digest = hashlib.sha256(raw).hexdigest()
                with self._lock:
                    self.received += 1
                    self.last_business_id = pkt.business_id
                    self.last_at = time.time()
                    self._ordered_ids.append(pkt.business_id)
                    self._ordered_hashes.append(digest)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {"received": self.received,
                    "aggregate_datagrams": self.aggregate_datagrams,
                    "raw_datagrams": self.raw_datagrams,
                    "parse_errors": self.parse_errors,
                    "last_business_id": self.last_business_id,
                    "last_at": self.last_at,
                    "distinct_ids": len(set(self._ordered_ids))}

    def ids(self) -> set[int]:
        with self._lock:
            return set(self._ordered_ids)

    def ordered_ids(self) -> list[int]:
        """落地先后的报文编号序列（含聚合包内部顺序，用于顺序核对）。"""
        with self._lock:
            return list(self._ordered_ids)

    def ordered_hashes(self) -> list[str]:
        """与 :meth:`ordered_ids` 对齐的原报文整包 sha256 序列。"""
        with self._lock:
            return list(self._ordered_hashes)

    def aggregate_datagrams_raw(self) -> list[bytes]:
        """最近收到的 GSB2 聚合数据报整包（按到达先后）。"""
        with self._lock:
            return list(self._aggregate_raw)


def http_post_json(url: str, payload: dict[str, Any],
                   timeout: float = 15.0) -> dict[str, Any]:
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=body, method="POST",
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def http_get_json(url: str, timeout: float = 5.0) -> dict[str, Any]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except (urllib.error.URLError, OSError, ValueError) as exc:
        return {"error": str(exc)}
