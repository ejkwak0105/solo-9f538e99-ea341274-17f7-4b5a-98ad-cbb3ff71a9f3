"""交换机引擎：默认 VLAN(PVID) 状态、暂扣队列、UDP 收发与帧日志。

设计要点
--------
- 每台交换机一个 SwitchEngine，一个 asyncio UDP endpoint 收发原始以太网帧。
- 带标签帧：VID ∈ allowed_vlans 即按该 VID 交付，与 PVID 无关。
- 无标签帧：入端口时按当前 default_pvid 归类；改配窗口可暂扣，
  暂扣帧放行时按"受理时"记录的 VLAN 交付，而不是放行时的新 PVID。
- 改配采用两阶段（prepare / commit / abort），协调逻辑见 main.py。
"""

from __future__ import annotations

import asyncio
import itertools
import socket
import threading
import uuid
from collections import deque
from datetime import datetime
from typing import Optional

from . import frames
from .frames import DRILL_ETHERTYPE, MAC_SW_A, MAC_SW_B, build_frame, parse_frame

DEFAULT_PVID = 10
ALLOWED_VLANS = (10, 20, 30)
MAX_LOG = 500

_PEER = {"A": "B", "B": "A"}
_MAC = {"A": MAC_SW_A, "B": MAC_SW_B}
_PEER_MAC = {"A": MAC_SW_B, "B": MAC_SW_A}


def _now() -> str:
    return datetime.now().isoformat(timespec="milliseconds")


class ReconfigureRejected(Exception):
    """故障注入：该端拒绝改配。"""


class _UdpProtocol(asyncio.DatagramProtocol):
    def __init__(self, engine: "SwitchEngine"):
        self.engine = engine

    def datagram_received(self, data: bytes, addr) -> None:  # noqa: D401
        # 处理逻辑很短且全程在锁内，直接在事件循环线程里做
        try:
            self.engine.handle_inbound(data)
        except Exception as exc:  # pragma: no cover - 防御性
            self.engine.append_log_note(f"收包处理异常: {exc!r}")

    def error_received(self, exc) -> None:  # pragma: no cover - 防御性
        self.engine.append_log_note(f"UDP socket 错误: {exc!r}")


class SwitchEngine:
    def __init__(self, name: str, udp_host: str, udp_port: int,
                 peer_udp_host: str, peer_udp_port: int):
        assert name in ("A", "B")
        self.name = name
        self.peer_name = _PEER[name]
        self.mac = _MAC[name]
        self.peer_mac = _PEER_MAC[name]
        self.udp_host = udp_host
        self.udp_port = udp_port
        self.peer_endpoint = (peer_udp_host, peer_udp_port)

        self._lock = threading.RLock()
        self._default_pvid: int = DEFAULT_PVID
        self._allowed: tuple[int, ...] = ALLOWED_VLANS
        self._hold_untagged = False
        self._hold_all = False
        # frame_id -> {raw, accepted_vlan, tagged, held_since, meta...}
        self._held: dict[str, dict] = {}
        self._logs: deque[dict] = deque(maxlen=MAX_LOG)
        self._seq = itertools.count(1)
        self._tx_count = 0
        self._rx_count = 0
        self._prepared_pvid: Optional[int] = None
        self._config_generation = 0

        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._transport: Optional[asyncio.DatagramTransport] = None
        self._tx_sock: Optional[socket.socket] = None

    # ---------- 生命周期 ----------

    async def start_udp(self) -> None:
        self._loop = asyncio.get_running_loop()
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.udp_host, self.udp_port))
        sock.setblocking(False)
        # 发送用独立阻塞 socket（本地回环/容器网桥 sendto 实际不阻塞），
        # 与接收 endpoint 的 socket 分离，避免收发互相干扰
        self._tx_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        _, self._transport = await self._loop.create_datagram_endpoint(
            lambda: _UdpProtocol(self), sock=sock
        )

    async def stop_udp(self) -> None:
        if self._transport:
            self._transport.close()
        if self._tx_sock:
            self._tx_sock.close()

    # ---------- 日志 ----------

    def _log(self, direction: str, frame_id: str, tagged: bool,
             wire_vlan: Optional[int], delivered_vlan: Optional[int],
             text: str, held: bool = False, note: str = "",
             raw_hex: str = "") -> dict:
        entry = {
            "seq": next(self._seq),
            "frame_id": frame_id,
            "direction": direction,
            "sender": self.name if direction == "tx" else self.peer_name,
            "receiver": self.peer_name if direction == "tx" else self.name,
            "tagged": tagged,
            "wire_vlan": wire_vlan,
            "delivered_vlan": delivered_vlan,
            "text": text,
            "held": held,
            "note": note,
            "raw_len": len(raw_hex) // 2 if raw_hex else 0,
            "raw_hex": raw_hex,
            "timestamp": _now(),
        }
        self._logs.append(entry)
        return entry

    def append_log_note(self, note: str) -> None:
        with self._lock:
            self._log("rx", f"note-{uuid.uuid4().hex[:8]}", False, None, None,
                      "", note=note)

    def get_logs(self) -> list[dict]:
        with self._lock:
            return list(self._logs)

    # ---------- 配置快照 ----------

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "name": self.name,
                "default_vlan": self._default_pvid,
                "allowed_vlans": list(self._allowed),
                "mac": self.mac,
                "peer": self.peer_name,
                "peer_mac": self.peer_mac,
                "hold_untagged": self._hold_untagged,
                "hold_all": self._hold_all,
                "prepared_pvid": self._prepared_pvid,
                "config_generation": self._config_generation,
                "held_count": len(self._held),
                "tx_count": self._tx_count,
                "rx_count": self._rx_count,
                "drill_ethertype": f"0x{DRILL_ETHERTYPE:04x}",
            }

    # ---------- 发送 ----------

    def _new_frame_id(self) -> str:
        return f"{self.name}-{uuid.uuid4().hex[:8]}"

    def send_frame(self, vid: Optional[int], text: str,
                   frame_id: Optional[str] = None) -> dict:
        """构帧并通过 UDP 实发到对端。vid=None 发无标签帧。"""
        frame_id = frame_id or self._new_frame_id()
        meta = {
            "frame_id": frame_id,
            "sender": self.name,
            "sender_pvid": self._default_pvid,
            "sender_hold": self._hold_untagged,
        }
        raw = build_frame(self.peer_mac, self.mac, vid, meta, text)
        if self._tx_sock is None:
            raise RuntimeError("UDP 尚未启动")
        self._tx_sock.sendto(raw, self.peer_endpoint)
        with self._lock:
            self._tx_count += 1
            if vid is None:
                note = f"无标签帧出端口；对端将按其默认 VLAN 归类（本端当前 PVID={self._default_pvid}）"
            else:
                note = f"802.1Q 带标签帧，VID={vid}"
            entry = self._log("tx", frame_id, vid is not None, vid, None, text,
                              note=note, raw_hex=raw.hex())
        return entry

    # ---------- 接收 ----------

    def handle_inbound(self, data: bytes) -> dict:
        try:
            info = parse_frame(data)
        except frames.FrameError as exc:
            self.append_log_note(f"丢弃无法解析的帧: {exc}")
            raise
        frame_id = info["frame_id"] or "unknown"
        text = info.get("text", "")
        with self._lock:
            self._rx_count += 1
            if info["tagged"]:
                vid = info["vid"]
                if vid not in self._allowed:
                    return self._log(
                        "rx", frame_id, True, vid, None, text,
                        note=f"VLAN {vid} 未在放行列表 {list(self._allowed)}，丢弃",
                        raw_hex=data.hex(),
                    )
                if self._hold_all:
                    return self._hold_frame(frame_id, vid, True, data, text,
                                            f"带标签帧被暂扣（hold_all），受理 VLAN={vid}")
                return self._log(
                    "rx", frame_id, True, vid, vid, text,
                    note=f"802.1Q 标签匹配，按 VLAN {vid} 交付",
                    raw_hex=data.hex(),
                )
            # 无标签帧 → 按收端当前 PVID 受理
            accepted = self._default_pvid
            if self._hold_untagged:
                return self._hold_frame(
                    frame_id, accepted, False, data, text,
                    f"无标签帧在改配窗口被暂扣，受理 VLAN={accepted}（当前 PVID）",
                )
            return self._log(
                "rx", frame_id, False, None, accepted, text,
                note=f"无标签帧按收端默认 VLAN(PVID={accepted}) 交付",
                raw_hex=data.hex(),
            )

    def _hold_frame(self, frame_id: str, accepted_vlan: int, tagged: bool,
                    raw: bytes, text: str, note: str) -> dict:
        self._held[frame_id] = {
            "raw": raw,
            "accepted_vlan": accepted_vlan,
            "tagged": tagged,
            "held_since": _now(),
            "text": text,
        }
        return self._log("rx", frame_id, tagged,
                         accepted_vlan if tagged else None,
                         None, text, held=True, note=note, raw_hex=raw.hex())

    def list_held(self) -> list[dict]:
        with self._lock:
            return [
                {
                    "frame_id": fid,
                    "sender": self.peer_name,
                    "accepted_vlan": item["accepted_vlan"],
                    "tagged": item["tagged"],
                    "held_since": item["held_since"],
                    "text": item["text"],
                }
                for fid, item in self._held.items()
            ]

    def release_held(self, discard: bool) -> list[dict]:
        """放行（按受理时 VLAN 交付）或丢弃全部暂扣帧。"""
        results: list[dict] = []
        with self._lock:
            pending = list(self._held.items())
            self._held.clear()
            for frame_id, item in pending:
                raw_hex = item["raw"].hex()
                if discard:
                    results.append(self._log(
                        "rx", frame_id, item["tagged"],
                        item["accepted_vlan"] if item["tagged"] else None,
                        None, item["text"],
                        note=f"暂扣帧被人工丢弃（受理 VLAN={item['accepted_vlan']}）",
                        raw_hex=raw_hex,
                    ))
                    continue
                accepted = item["accepted_vlan"]
                if accepted not in self._allowed:
                    results.append(self._log(
                        "rx", frame_id, item["tagged"],
                        accepted, None, item["text"],
                        note=f"暂扣帧放行时 VLAN {accepted} 已不放行，丢弃",
                        raw_hex=raw_hex,
                    ))
                    continue
                results.append(self._log(
                    "rx", frame_id, item["tagged"],
                    accepted if item["tagged"] else None, accepted,
                    item["text"],
                    note=(f"暂扣帧放行：按受理时 VLAN {accepted} 交付"
                          f"（放行时 PVID={self._default_pvid}，不重新归类）"),
                    raw_hex=raw_hex,
                ))
        return results

    # ---------- 暂扣开关 ----------

    def set_hold(self, tagged_too: bool) -> dict:
        with self._lock:
            self._hold_untagged = True
            self._hold_all = tagged_too
            return self.snapshot()

    def clear_hold(self) -> dict:
        with self._lock:
            self._hold_untagged = False
            self._hold_all = False
            return self.snapshot()

    # ---------- 两阶段改配 ----------

    def prepare(self, new_pvid: int, reject: bool = False) -> dict:
        with self._lock:
            if reject:
                raise ReconfigureRejected(
                    f"交换机 {self.name} 拒绝改配（故障注入），保持 PVID={self._default_pvid}"
                )
            if new_pvid == self._default_pvid:
                # 允许幂等：准备一个无变化的事务
                pass
            self._prepared_pvid = int(new_pvid)
            return {
                "name": self.name,
                "prepared_pvid": self._prepared_pvid,
                "current_pvid": self._default_pvid,
            }

    def commit(self) -> dict:
        with self._lock:
            if self._prepared_pvid is None:
                raise RuntimeError(f"交换机 {self.name} 没有待提交的改配事务")
            old = self._default_pvid
            self._default_pvid = self._prepared_pvid
            self._prepared_pvid = None
            self._config_generation += 1
            self._log("rx", f"cfg-{uuid.uuid4().hex[:8]}", False, None, None,
                      "", note=f"PVID 提交: {old} -> {self._default_pvid}")
            return {"name": self.name, "default_vlan": self._default_pvid,
                    "generation": self._config_generation}

    def abort(self) -> dict:
        with self._lock:
            prepared = self._prepared_pvid
            self._prepared_pvid = None
            return {"name": self.name, "aborted_prepared": prepared,
                    "default_vlan": self._default_pvid}

    def restore_pvid_10(self) -> dict:
        """失败恢复：显式恢复默认 VLAN 10 并清掉悬挂事务。"""
        with self._lock:
            old = self._default_pvid
            self._prepared_pvid = None
            self._default_pvid = DEFAULT_PVID
            self._config_generation += 1
            self._log("rx", f"cfg-{uuid.uuid4().hex[:8]}", False, None, None,
                      "", note=f"改配失败恢复: PVID {old} -> {DEFAULT_PVID}")
            return {"name": self.name, "default_vlan": self._default_pvid}

    def reset(self, clear_logs: bool = True, release_held: bool = True) -> dict:
        """演练重置：恢复初始配置，可选清空日志与暂扣队列。"""
        with self._lock:
            if release_held:
                self.release_held(discard=True)
            self._default_pvid = DEFAULT_PVID
            self._prepared_pvid = None
            self._hold_untagged = False
            self._hold_all = False
            self._config_generation = 0
            if clear_logs:
                self._logs.clear()
            self._tx_count = 0
            self._rx_count = 0
            return self.snapshot()
