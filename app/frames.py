"""802.1Q 以太网帧编解码（UDP payload 即不含 FCS 的原始以太网帧）。

帧结构::

    目的 MAC(6) | 源 MAC(6) | [0x8100 | TCI(2)] | EtherType(2) | Payload

- 带标签帧: EtherType 位置为 TPID=0x8100，TCI 低 12 位为 VID
- 无标签帧: 直接是演练用 EtherType 0x88B5
- Payload 为 UTF-8 JSON，携带 frame_id / 发送端等元数据，便于两端日志关联
"""

from __future__ import annotations

import json
import struct

TPID_8021Q = 0x8100
DRILL_ETHERTYPE = 0x88B5  # 本地演练自定义以太类型
MAC_SW_A = "02:00:00:00:00:0a"
MAC_SW_B = "02:00:00:00:00:0b"


class FrameError(ValueError):
    """帧无法解析。"""


def mac_to_bytes(mac: str) -> bytes:
    parts = mac.split(":")
    if len(parts) != 6:
        raise FrameError(f"非法 MAC: {mac}")
    return bytes(int(p, 16) for p in parts)


def mac_to_str(raw: bytes) -> str:
    return ":".join(f"{b:02x}" for b in raw)


def build_frame(
    dst_mac: str,
    src_mac: str,
    vid: int | None,
    meta: dict,
    text: str | None,
) -> bytes:
    """构造一帧以太网帧。vid 为 None 时构造无标签帧。"""
    payload = json.dumps(
        {**meta, "text": text or ""}, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    header = mac_to_bytes(dst_mac) + mac_to_bytes(src_mac)
    if vid is None:
        return header + struct.pack("!H", DRILL_ETHERTYPE) + payload
    if not 1 <= vid <= 4094:
        raise FrameError(f"非法 VID: {vid}")
    tci = vid & 0x0FFF  # PCP/DEI 取 0
    return header + struct.pack("!HHH", TPID_8021Q, tci, DRILL_ETHERTYPE) + payload


def parse_frame(data: bytes) -> dict:
    """解析以太网帧，返回 tagged / vid / 元数据等字段。"""
    if len(data) < 15:
        raise FrameError(f"帧过短: {len(data)} 字节")
    dst = mac_to_str(data[0:6])
    src = mac_to_str(data[6:12])
    ethertype = struct.unpack("!H", data[12:14])[0]
    if ethertype == TPID_8021Q:
        if len(data) < 19:
            raise FrameError("802.1Q 帧过短")
        tci, inner_type = struct.unpack("!HH", data[14:18])
        vid = tci & 0x0FFF
        pcp = (tci >> 13) & 0x07
        dei = (tci >> 12) & 0x01
        body = data[18:]
        tagged = True
    else:
        inner_type = ethertype
        vid = None
        pcp = dei = None
        body = data[14:]
        tagged = False
    if inner_type != DRILL_ETHERTYPE:
        raise FrameError(f"非演练 EtherType: 0x{inner_type:04x}")
    try:
        meta = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise FrameError(f"payload 不是合法 JSON: {exc}") from exc
    return {
        "dst_mac": dst,
        "src_mac": src,
        "tagged": tagged,
        "vid": vid,
        "pcp": pcp,
        "dei": dei,
        "inner_ethertype": f"0x{inner_type:04x}",
        "frame_id": meta.get("frame_id"),
        "sender": meta.get("sender"),
        "text": meta.get("text", ""),
        "raw_len": len(data),
        "raw_hex": data.hex(),
    }
