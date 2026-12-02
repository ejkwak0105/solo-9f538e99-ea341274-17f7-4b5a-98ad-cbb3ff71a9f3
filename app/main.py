"""FastAPI 应用：/docs 操作面板 + 两交换机改配协调器。

每个容器运行本应用的一个实例（A 或 B，由环境变量 SWITCH_NAME 决定）。
对 /docs 的用户来说两端接口完全一致：选择 sender=A|B 即可指定由哪一端发帧，
非本端的请求由协调器 HTTP 转发到对端，对端再通过 UDP 把真实以太网帧发回来。
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException

from .models import (
    FrameLogEntry,
    HeldFrameInfo,
    HoldRequest,
    ReconfigureRequest,
    ReconfigureResult,
    ReleaseRequest,
    SendFrameRequest,
    SwitchConfig,
)
from .switch import DEFAULT_PVID, ReconfigureRejected, ReleaseBusy, SwitchEngine

NAME = os.environ.get("SWITCH_NAME", "A").upper()
HTTP_PORT = int(os.environ.get("HTTP_PORT", "8000"))
UDP_HOST = os.environ.get("UDP_HOST", "0.0.0.0")
UDP_PORT = int(os.environ.get("UDP_PORT", "9000"))
PEER_HTTP_URL = os.environ.get("PEER_HTTP_URL", "http://switch-b:8000")
PEER_UDP_HOST = os.environ.get("PEER_UDP_HOST", "switch-b")
PEER_UDP_PORT = int(os.environ.get("PEER_UDP_PORT", "9000"))

engine = SwitchEngine(
    name=NAME,
    udp_host=UDP_HOST,
    udp_port=UDP_PORT,
    peer_udp_host=PEER_UDP_HOST,
    peer_udp_port=PEER_UDP_PORT,
)
client: httpx.AsyncClient | None = None
HTTP_TIMEOUT = httpx.Timeout(8.0)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global client
    await engine.start_udp()
    client = httpx.AsyncClient(base_url=PEER_HTTP_URL, timeout=HTTP_TIMEOUT)
    yield
    if client:
        await client.aclose()
    await engine.stop_udp()


app = FastAPI(
    title=f"VLAN PVID 迁移演练 — 交换机 {NAME}",
    description=(
        "机房互联口默认 VLAN 10 → 20 的本地演练。两端各跑一个实例，"
        "通过 UDP 互发真实 802.1Q/无标签以太网帧，支持在途帧暂扣与两阶段改配。"
    ),
    version="1.0.0",
    lifespan=lifespan,
)


def _peer(path: str) -> str:
    return f"{PEER_HTTP_URL.rstrip('/')}{path}"


def _rss_bytes() -> int | None:
    """本进程当前常驻内存（VmRSS），用于观察放行路径的内存开销。"""
    try:
        with open("/proc/self/status", encoding="ascii") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        pass
    return None


# ---------------------------------------------------------------- 概览

@app.get("/", tags=["0-概览"])
async def overview() -> dict:
    return {
        "switch": NAME,
        "docs": f"http://localhost:{HTTP_PORT}/docs",
        "endpoints": [
            "POST /send-frame        选择发送端 A/B 与 VLAN(10/20/30/无标签)",
            "POST /hold              开启在途帧暂扣（默认仅无标签帧）",
            "POST /held/release      放行/丢弃暂扣帧（mode=detail 逐帧明细 / summary 汇总计数）",
            "GET  /held/release/status  汇总放行状态（busy/进度/最近批次/RSS）",
            "GET  /held              查看暂扣队列",
            "POST /reconfigure       两阶段修改两端默认 VLAN（可注入拒绝）",
            "POST /restore           失败恢复：两端 PVID 强制回到 10",
            "GET  /config            查本端配置",
            "GET  /config/peer       查对端配置",
            "GET  /frames            查本端每帧日志（含实收 VLAN）",
            "GET  /frames/peer       查对端每帧日志",
            "POST /reset             演练重置（两端恢复初始状态）",
        ],
    }


# ---------------------------------------------------------------- 发帧

@app.post("/send-frame", tags=["1-数据面-发帧"], response_model=FrameLogEntry)
async def send_frame(req: SendFrameRequest) -> dict:
    """选择发送端和 VLAN 发送一帧。vlan 留空 = 无标签帧。"""
    if req.sender != NAME:
        # 转发给对端，由对端的 UDP socket 实发
        try:
            payload = req.model_dump(mode="json")
            r = await client.post(_peer("/internal/send"), json=payload)
            r.raise_for_status()
            return r.json()
        except httpx.HTTPError as exc:
            raise HTTPException(502, f"转发对端 {req.sender} 失败: {exc}") from exc
    return engine.send_frame(
        vid=None if req.vlan is None else int(req.vlan),
        text=req.text,
    )


# ---------------------------------------------------------------- 暂扣

@app.post("/hold", tags=["2-数据面-暂扣"], response_model=SwitchConfig)
async def hold(req: HoldRequest) -> dict:
    """开启本端暂扣（对端的暂扣由对端自己的 /hold 控制；可通过 /hold/peer）。"""
    return engine.set_hold(req.tagged_too)


@app.post("/hold/peer", tags=["2-数据面-暂扣"])
async def hold_peer(req: HoldRequest) -> dict:
    try:
        r = await client.post(_peer("/hold"), json=req.model_dump())
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"对端暂扣设置失败: {exc}") from exc


@app.post("/hold/off", tags=["2-数据面-暂扣"], response_model=SwitchConfig)
async def hold_off() -> dict:
    return engine.clear_hold()


@app.post("/hold/off/peer", tags=["2-数据面-暂扣"])
async def hold_off_peer() -> dict:
    try:
        r = await client.post(_peer("/hold/off"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"对端关闭暂扣失败: {exc}") from exc


@app.get("/held", tags=["2-数据面-暂扣"], response_model=list[HeldFrameInfo])
async def held_list() -> list[dict]:
    return engine.list_held()


@app.get("/held/peer", tags=["2-数据面-暂扣"], response_model=list[HeldFrameInfo])
async def held_list_peer() -> list[dict]:
    try:
        r = await client.get(_peer("/held"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"查询对端暂扣队列失败: {exc}") from exc


@app.post("/held/release", tags=["2-数据面-暂扣"])
async def held_release(req: ReleaseRequest) -> dict:
    """放行（discard=false）或丢弃（discard=true）暂扣帧。

    - mode=detail（默认，原有用法）：一次性处理，响应带逐帧明细 entries。
    - mode=summary：后台按入队顺序逐帧处理，只回交付/丢弃计数；
      额外内存不随帧数增长，放行期间正常收包不被拖住；
      同一端同时只受理一批，重复请求返回 409；/reset 可中止并回报已处理数。
    """
    if req.mode == "summary":
        try:
            batch = engine.begin_summary_release(discard=req.discard)
        except ReleaseBusy as exc:
            raise HTTPException(409, str(exc)) from exc
        await batch.event.wait()
        return {"switch": NAME, "mode": "summary", **batch.result()}
    released = engine.release_held(discard=req.discard)
    return {
        "switch": NAME,
        "mode": "detail",
        "action": "discard" if req.discard else "deliver",
        "count": len(released),
        "entries": released,
    }


@app.post("/held/release/peer", tags=["2-数据面-暂扣"])
async def held_release_peer(req: ReleaseRequest) -> dict:
    try:
        r = await client.post(_peer("/held/release"), json=req.model_dump(mode="json"))
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"对端放行暂扣帧失败: {exc}") from exc
    if r.status_code == 409:  # 对端已有汇总批次在放行：透传"忙"而不是包成 502
        raise HTTPException(409, f"对端 {engine.peer_name} 忙: {r.json().get('detail', '')}")
    try:
        r.raise_for_status()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"对端放行暂扣帧失败: {exc}") from exc
    return r.json()


@app.get("/held/release/status", tags=["2-数据面-暂扣"])
async def release_status() -> dict:
    """本端汇总放行状态：busy、当前批次实时进度、最近批次结果、进程 RSS。"""
    return {"switch": NAME, **engine.release_status(), "rss_bytes": _rss_bytes()}


@app.get("/held/release/status/peer", tags=["2-数据面-暂扣"])
async def release_status_peer() -> dict:
    try:
        r = await client.get(_peer("/held/release/status"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"查询对端放行状态失败: {exc}") from exc


# ---------------------------------------------------------------- 改配

@app.post("/reconfigure", tags=["3-控制面-改配"], response_model=ReconfigureResult)
async def reconfigure(req: ReconfigureRequest) -> ReconfigureResult:
    """两阶段把两端默认 VLAN 改为 new_pvid；任一端拒绝则整体回滚。"""
    logs: list[str] = []
    prepared: dict[str, int] = {}
    target = int(req.new_pvid)

    async def prepare_remote() -> dict:
        r = await client.post(
            _peer("/internal/prepare"),
            json={"new_pvid": target, "reject": req.reject_at == engine.peer_name},
        )
        if r.status_code == 409:
            raise ReconfigureRejected(r.json()["detail"])
        r.raise_for_status()
        return r.json()

    # ---- 阶段 1：prepare 两端 ----
    try:
        local_prep = engine.prepare(target, reject=(req.reject_at == NAME))
        prepared[NAME] = local_prep["prepared_pvid"]
        logs.append(f"[prepare] 交换机 {NAME} 预备 PVID -> {target}")
    except ReconfigureRejected as exc:
        engine.abort()
        logs.append(f"[prepare] {exc}")
        await _rollback(logs)
        return ReconfigureResult(
            success=False, phase="prepare", prepared=prepared,
            final_default_vlans=await _both_pvids(),
            detail=f"本端 {NAME} 拒绝改配，已回滚，两端恢复 PVID={DEFAULT_PVID}",
            logs=logs,
        )

    try:
        remote_prep = await prepare_remote()
        prepared[engine.peer_name] = remote_prep["prepared_pvid"]
        logs.append(f"[prepare] 交换机 {engine.peer_name} 预备 PVID -> {target}")
    except ReconfigureRejected as exc:
        logs.append(f"[prepare] {exc}")
        engine.abort()
        await _rollback(logs)
        return ReconfigureResult(
            success=False, phase="prepare", prepared=prepared,
            final_default_vlans=await _both_pvids(),
            detail=f"对端 {engine.peer_name} 拒绝改配，已回滚，两端恢复 PVID={DEFAULT_PVID}",
            logs=logs,
        )
    except httpx.HTTPError as exc:
        logs.append(f"[prepare] 对端不可达: {exc}")
        engine.abort()
        await _rollback(logs)
        return ReconfigureResult(
            success=False, phase="prepare", prepared=prepared,
            final_default_vlans=await _both_pvids(),
            detail="对端不可达，本端取消事务并恢复 PVID=10",
            logs=logs,
        )

    # ---- 阶段 2：commit 两端 ----
    try:
        engine.commit()
        logs.append(f"[commit] 交换机 {NAME} PVID 已提交为 {target}")
        r = await client.post(_peer("/internal/commit"))
        r.raise_for_status()
        logs.append(f"[commit] 交换机 {engine.peer_name} PVID 已提交为 {target}")
    except httpx.HTTPError as exc:
        logs.append(f"[commit] 对端提交失败: {exc}；触发恢复")
        await _rollback(logs)
        return ReconfigureResult(
            success=False, phase="commit", prepared=prepared,
            final_default_vlans=await _both_pvids(),
            detail="提交阶段异常，两端恢复 PVID=10",
            logs=logs,
        )

    return ReconfigureResult(
        success=True, phase="committed", prepared=prepared,
        final_default_vlans=await _both_pvids(),
        detail=f"两端默认 VLAN 已切换为 {target}；VLAN 10/20/30 带标签帧继续放行",
        logs=logs,
    )


async def _rollback(logs: list[str]) -> None:
    """两端都恢复默认 VLAN 10。"""
    engine.restore_pvid_10()
    logs.append(f"[rollback] 交换机 {NAME} 恢复 PVID={DEFAULT_PVID}")
    try:
        r = await client.post(_peer("/internal/restore"))
        r.raise_for_status()
        logs.append(f"[rollback] 交换机 {engine.peer_name} 恢复 PVID={DEFAULT_PVID}")
    except httpx.HTTPError as exc:
        logs.append(f"[rollback] 对端恢复失败: {exc}（请手动 POST /restore）")


async def _both_pvids() -> dict[str, int]:
    pvids = {NAME: engine.snapshot()["default_vlan"]}
    try:
        r = await client.get(_peer("/config"))
        r.raise_for_status()
        pvids[engine.peer_name] = r.json()["default_vlan"]
    except httpx.HTTPError:
        pvids[engine.peer_name] = -1
    return pvids


@app.post("/restore", tags=["3-控制面-改配"])
async def restore() -> dict:
    """显式失败恢复：两端 PVID 强制回到 10。"""
    local = engine.restore_pvid_10()
    peer = None
    error = None
    try:
        r = await client.post(_peer("/internal/restore"))
        r.raise_for_status()
        peer = r.json()
    except httpx.HTTPError as exc:
        error = str(exc)
    return {"local": local, "peer": peer, "peer_error": error}


# ---------------------------------------------------------------- 查询

@app.get("/config", tags=["4-查询"], response_model=SwitchConfig)
async def config() -> dict:
    return engine.snapshot()


@app.get("/config/peer", tags=["4-查询"], response_model=SwitchConfig)
async def config_peer() -> dict:
    try:
        r = await client.get(_peer("/config"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"查询对端配置失败: {exc}") from exc


@app.get("/frames", tags=["4-查询"], response_model=list[FrameLogEntry])
async def frames_log() -> list[dict]:
    return engine.get_logs()


@app.get("/frames/peer", tags=["4-查询"], response_model=list[FrameLogEntry])
async def frames_log_peer() -> list[dict]:
    try:
        r = await client.get(_peer("/frames"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"查询对端日志失败: {exc}") from exc


# ---------------------------------------------------------------- 重置

@app.post("/reset", tags=["5-演练控制"])
async def reset(clear_logs: bool = True) -> dict:
    local = engine.reset(clear_logs=clear_logs, release_held=True)
    peer = None
    error = None
    try:
        r = await client.post(
            _peer("/internal/reset"), params={"clear_logs": clear_logs}
        )
        r.raise_for_status()
        peer = r.json()
    except httpx.HTTPError as exc:
        error = str(exc)
    return {"local": local, "peer": peer, "peer_error": error}


# ---------------------------------------------------------------- 内部端点（供对端协调器调用）

@app.post("/internal/send", include_in_schema=False, response_model=FrameLogEntry)
async def internal_send(req: SendFrameRequest) -> dict:
    if req.sender != NAME:
        raise HTTPException(400, f"本端是 {NAME}，不能以 {req.sender} 身份发帧")
    return engine.send_frame(
        vid=None if req.vlan is None else int(req.vlan),
        text=req.text,
    )


@app.post("/internal/prepare", include_in_schema=False)
async def internal_prepare(payload: dict) -> dict:
    try:
        return engine.prepare(int(payload["new_pvid"]), reject=bool(payload.get("reject")))
    except ReconfigureRejected as exc:
        raise HTTPException(409, str(exc)) from exc


@app.post("/internal/commit", include_in_schema=False)
async def internal_commit() -> dict:
    try:
        return engine.commit()
    except RuntimeError as exc:
        raise HTTPException(409, str(exc)) from exc


@app.post("/internal/abort", include_in_schema=False)
async def internal_abort() -> dict:
    return engine.abort()


@app.post("/internal/restore", include_in_schema=False)
async def internal_restore() -> dict:
    return engine.restore_pvid_10()


@app.post("/internal/reset", include_in_schema=False)
async def internal_reset(clear_logs: bool = True) -> dict:
    return engine.reset(clear_logs=clear_logs, release_held=True)
