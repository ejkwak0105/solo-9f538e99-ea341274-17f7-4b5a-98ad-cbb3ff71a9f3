"""Pydantic 请求/响应模型。"""

from __future__ import annotations

from enum import Enum
from typing import Literal, Optional

from pydantic import BaseModel, Field


class VlanChoice(int, Enum):
    """允许在链路上带标签通行的 VLAN。"""

    v10 = 10
    v20 = 20
    v30 = 30


class SendFrameRequest(BaseModel):
    sender: Literal["A", "B"] = Field(..., description="发送端：A 或 B")
    vlan: Optional[VlanChoice] = Field(
        default=None,
        description="选择 10/20/30 发 802.1Q 带标签帧；留空发无标签帧（按收端默认 VLAN 交付）",
    )
    text: str = Field(default="", max_length=256, description="载荷文本，便于在日志里辨认")


class ReconfigureRequest(BaseModel):
    new_pvid: int = Field(..., ge=1, le=4094, description="目标默认 VLAN（演练目标为 20）")
    reject_at: Optional[Literal["A", "B"]] = Field(
        default=None, description="故障注入：指定哪一端拒绝改配"
    )


class HoldRequest(BaseModel):
    tagged_too: bool = Field(
        default=False,
        description="默认只暂扣无标签帧（演练场景）；置 true 时带标签帧也暂扣",
    )


class ReleaseRequest(BaseModel):
    discard: bool = Field(default=False, description="true = 丢弃暂扣帧；false = 放行")
    mode: Literal["detail", "summary"] = Field(
        default="detail",
        description=(
            "detail = 原有用法：一次性处理并返回逐帧明细 entries；"
            "summary = 汇总模式：后台按入队顺序逐帧处理，仅回交付/丢弃计数，"
            "额外内存不随本批帧数增长，且不再拖住正常收包"
        ),
    )


class FrameLogEntry(BaseModel):
    seq: int
    frame_id: str
    direction: Literal["tx", "rx"]
    sender: str
    receiver: str
    tagged: bool
    wire_vlan: Optional[int]
    delivered_vlan: Optional[int]
    text: str
    held: bool = False
    note: str = ""
    raw_len: int = 0
    raw_hex: str = ""
    timestamp: str


class HeldFrameInfo(BaseModel):
    frame_id: str
    sender: str
    accepted_vlan: int
    tagged: bool
    held_since: str
    text: str


class SwitchConfig(BaseModel):
    name: str
    default_vlan: int
    allowed_vlans: list[int]
    mac: str
    peer: str
    peer_mac: str = ""
    hold_untagged: bool
    hold_all: bool
    prepared_pvid: Optional[int] = None
    config_generation: int = 0
    held_count: int
    release_busy: bool = False
    tx_count: int
    rx_count: int
    drill_ethertype: str = ""


class ReconfigureResult(BaseModel):
    success: bool
    phase: str
    prepared: dict[str, int]
    final_default_vlans: dict[str, int]
    detail: str
    logs: list[str]
