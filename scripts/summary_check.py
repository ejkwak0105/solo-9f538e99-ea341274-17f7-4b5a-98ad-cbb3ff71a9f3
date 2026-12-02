#!/usr/bin/env python3
"""汇总放行（summary 模式）并发行为自测（仅依赖 httpx，可用 `python3 -I` 运行）。

覆盖 drill.py 之外的并发场景：
  场景 1  按入队顺序放行，各帧沿用受理时 VLAN
  场景 2  放行期间正常收包不排队：带标签帧即时交付；中途新暂扣的帧进入新队列
          留到下一批；同端重复汇总放行报 409（本端接口与对端转发接口都测）
  场景 3  /reset 中止未完成的汇总放行：原请求回报 aborted + 已处理数；
          旧批不再写帧日志，也不处理重置后收到的帧
  场景 4  内存开销：不同积压量下 summary 响应体恒定、进程 RSS 不随帧数膨胀，
          与 detail 模式对照

前置：双端已启动（docker compose up 或 bash scripts/run_local.sh）。

用法:
  python3 -I scripts/summary_check.py
  BASE_A=http://127.0.0.1:18000 BASE_B=http://127.0.0.1:18001 \
      B_UDP=127.0.0.1:19001 python3 -I scripts/summary_check.py
"""

from __future__ import annotations

import os
import site
import socket
import sys
import threading
import time
from pathlib import Path

# 允许以 `python3 -I` 运行：显式补回 site-packages（httpx），并把仓库根加入
# sys.path 以复用 app.frames 的帧构造（本仓库代码，非外部输入）。
for _p in site.getsitepackages() + [site.getusersitepackages()]:
    if os.path.isdir(_p) and _p not in sys.path:
        sys.path.append(_p)
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import httpx

from app.frames import MAC_SW_A, MAC_SW_B, build_frame

BASE_A = os.environ.get("BASE_A", "http://127.0.0.1:18000").rstrip("/")
BASE_B = os.environ.get("BASE_B", "http://127.0.0.1:18001").rstrip("/")
_udp_host, _, _udp_port = os.environ.get("B_UDP", "127.0.0.1:19001").partition(":")
B_UDP = (_udp_host, int(_udp_port))
TIMEOUT = 30.0

PASS = "\033[32mPASS\033[0m"
FAIL = "\033[31mFAIL\033[0m"
INFO = "\033[36mINFO\033[0m"

results: list[tuple[bool, str]] = []


def check(cond: bool, msg: str, detail: str = "") -> None:
    results.append((bool(cond), msg))
    tag = PASS if cond else FAIL
    print(f"[{tag}] {msg}" + (f"  -- {detail}" if detail and not cond else ""))


def info(msg: str) -> None:
    print(f"[{INFO}] {msg}")


def section(title: str) -> None:
    print(f"\n===== {title} =====")


def wait_until(pred, what: str, timeout: float = 15.0, interval: float = 0.03) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(interval)
    print(f"[{FAIL}] 等待超时: {what}")
    return False


# ---------------------------------------------------------------- 工具

def udp_burst(frame_ids: list[str], tagged: bool = False, vid: int | None = None,
              pacing: float = 0.0) -> None:
    """UDP 直发一批帧到 B（模拟 A->B 方向的真实以太网帧）。"""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        for fid in frame_ids:
            meta = {"frame_id": fid, "sender": "A"}
            raw = build_frame(MAC_SW_B, MAC_SW_A, vid if tagged else None, meta, fid)
            sock.sendto(raw, B_UDP)
            if pacing:
                time.sleep(pacing)
    finally:
        sock.close()


def held_count_b(c_b: httpx.Client) -> int:
    return len(c_b.get("/held").json())


def status_b(c_b: httpx.Client) -> dict:
    return c_b.get("/held/release/status").json()


def ensure_held(c_b: httpx.Client, target: int, prefix: str) -> int:
    """分批 UDP 直发无标签帧，直到 B 暂扣数 >= target（吸收 UDP 丢包）。
    返回实际暂扣数。"""
    sent = 0
    held = held_count_b(c_b)
    while held < target and sent < target * 4 + 400:
        n = min(200, target - held + 40)
        udp_burst([f"{prefix}-{sent + i:06d}" for i in range(n)])
        sent += n
        time.sleep(0.08)
        held = held_count_b(c_b)
    if held < target:
        raise SystemExit(f"暂扣数未达标: {held} < {target}，UDP 丢包过多，请重试")
    return held


def release_in_thread(url: str, payload: dict, box: dict) -> None:
    """在线程里发放行请求（同步等待批次完成的 HTTP 请求）。"""
    try:
        with httpx.Client(timeout=TIMEOUT) as c:
            r = c.post(url, json=payload)
            box["status"] = r.status_code
            box["json"] = r.json()
    except Exception as exc:  # pragma: no cover - 防御性
        box["error"] = repr(exc)


def delivered_ids(c_b: httpx.Client, prefix: str) -> list[str]:
    """B 端帧日志里 prefix 开头且已交付的 frame_id（按日志顺序）。"""
    return [f["frame_id"] for f in c_b.get("/frames").json()
            if f["frame_id"].startswith(prefix) and f["delivered_vlan"] is not None]


def main() -> int:
    with httpx.Client(base_url=BASE_A, timeout=TIMEOUT) as c_a, \
         httpx.Client(base_url=BASE_B, timeout=TIMEOUT) as c_b:
        # 就绪检查
        for _ in range(40):
            try:
                if c_a.get("/config").status_code == 200 and \
                   c_a.get("/config/peer").status_code == 200:
                    break
            except httpx.HTTPError:
                time.sleep(0.5)
        else:
            raise SystemExit("服务未就绪，请先 docker compose up 或 scripts/run_local.sh")

        # ------------------------------------------ 场景 1：入队顺序 + 受理 VLAN
        section("场景 1：汇总放行按入队顺序交付，各帧沿用受理时 VLAN")
        c_a.post("/reset", params={"clear_logs": "true"}).raise_for_status()
        c_a.post("/hold/peer", json={"tagged_too": False}).raise_for_status()

        n1 = 300
        ids1 = [f"ord-{i:06d}" for i in range(n1)]
        for i in range(0, n1, 60):  # 分批发送，避免 UDP 接收缓冲溢出丢包
            udp_burst(ids1[i:i + 60])
            time.sleep(0.04)
        ok = wait_until(lambda: held_count_b(c_b) >= n1, "300 帧全部入队")
        check(ok, "300 个无标签帧全部暂扣于 B")
        held_list = c_a.get("/held/peer").json()
        held_ids = [h["frame_id"] for h in held_list]
        check(held_ids == ids1, "暂扣队列保持入队顺序（/held/peer 可见受理 VLAN）")
        check(all(h["accepted_vlan"] == 10 for h in held_list),
              "全部帧受理 VLAN=10（当前 PVID）")

        r = c_a.post("/held/release/peer", json={"mode": "summary"}).json()
        check(r["total"] == n1 and r["delivered"] == n1 and r["discarded"] == 0
              and not r["aborted"] and "entries" not in r,
              "经对端接口汇总放行：只回计数（交付 300、丢弃 0）",
              detail=str(r)[:200])
        got = delivered_ids(c_b, "ord-")
        check(got == held_ids, "交付顺序与入队顺序一致（FIFO）",
              detail=f"前 5 个: {got[:5]}")
        logs_b = c_b.get("/frames").json()
        check(all(f["delivered_vlan"] == 10 for f in logs_b
                  if f["frame_id"].startswith("ord-")
                  and f["delivered_vlan"] is not None),
              "各帧均按受理时 VLAN 10 交付")

        # ----------------------------- 场景 2：放行中收包 / 新帧入队 / 忙则 409
        section("场景 2：放行期间正常收包、新帧入队留到下批、重复请求报忙")
        c_a.post("/reset", params={"clear_logs": "true"}).raise_for_status()
        c_a.post("/hold/peer", json={"tagged_too": False}).raise_for_status()

        batch_n = ensure_held(c_b, 18000, "bulk")
        info(f"B 端已暂扣 {batch_n} 帧，启动汇总放行批次")
        box: dict = {}
        t = threading.Thread(
            target=release_in_thread,
            args=(f"{BASE_B}/held/release", {"mode": "summary"}, box),
        )
        t.start()
        check(wait_until(lambda: status_b(c_b)["busy"], "批次进入 busy"),
              "批次进行中（busy=true）")

        # 2.1 busy 期间发 20 个带标签帧：必须即时交付，不被放行批次拖住。
        # 交付日志会被批次日志冲刷出 MAX_LOG 环形缓冲，故在批次进行中
        # 密集轮询、流式收集 tag 帧的交付记录。
        tag_ids = [f"tag-{i:06d}" for i in range(20)]
        udp_burst(tag_ids, tagged=True, vid=20)
        seen: set[str] = set()
        busy_when_full = False
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and len(seen) < len(tag_ids):
            for f in c_b.get("/frames").json():
                if f["frame_id"].startswith("tag-") \
                        and f["delivered_vlan"] is not None:
                    seen.add(f["frame_id"])
            if len(seen) == len(tag_ids):
                busy_when_full = status_b(c_b)["busy"]
                break
            if not status_b(c_b)["busy"]:
                break  # 批次已结束仍未集齐：记录已被冲刷，判失败
        check(len(seen) == len(tag_ids),
              "放行批次进行中，20 个带标签帧全部即时交付 VLAN 20",
              detail=f"集齐 {len(seen)}/{len(tag_ids)}")
        check(busy_when_full,
              "带标签帧交付完成时批次仍在进行（收包未被拖住）")

        # 2.2 busy 期间再发 40 个无标签帧：进新队列，留到下一批
        udp_burst([f"mid-{i:06d}" for i in range(40)])
        ok = wait_until(lambda: held_count_b(c_b) >= 40, "中途新暂扣 40 帧")
        check(ok, "放行期间新到的 40 个无标签帧被暂扣进新队列")
        cur = status_b(c_b)["current"]
        check(cur is not None and cur["total"] == batch_n,
              "当前批次 total 不含中途新暂扣的帧", detail=str(cur))

        # 2.3 busy 期间重复汇总放行：本端与对端转发接口都应 409
        r_busy = c_b.post("/held/release", json={"mode": "summary"})
        check(r_busy.status_code == 409, "同端重复汇总放行 → 409 忙",
              detail=f"status={r_busy.status_code} body={r_busy.text[:160]}")
        r_busy_p = c_a.post("/held/release/peer", json={"mode": "summary"})
        check(r_busy_p.status_code == 409, "经对端转发接口重复放行 → 409 透传",
              detail=f"status={r_busy_p.status_code} body={r_busy_p.text[:160]}")

        # 2.4 等批次结束：只交付受理时的 batch_n 帧，不含中途 40 帧
        t.join(timeout=60)
        res = box.get("json", {})
        check(box.get("status") == 200 and not res.get("aborted")
              and res.get("delivered") == batch_n and res.get("discarded") == 0,
              f"批次正常完成：交付 {batch_n}、丢弃 0、未中止",
              detail=f"box={str(box)[:200]}")

        # 2.5 中途新暂扣的 40 帧由下一批处理
        r2 = c_b.post("/held/release", json={"mode": "summary"}).json()
        check(r2["total"] == 40 and r2["delivered"] == 40,
              "中途新暂扣的 40 帧留到下一批放行", detail=str(r2)[:200])
        check(held_count_b(c_b) == 0, "两批后暂扣队列清空")

        # ------------------------------------------ 场景 3：/reset 中止汇总放行
        section("场景 3：/reset 中止未完成的汇总放行，旧批不再写日志")
        c_a.post("/reset", params={"clear_logs": "true"}).raise_for_status()
        c_a.post("/hold/peer", json={"tagged_too": False}).raise_for_status()

        batch_n3 = ensure_held(c_b, 8000, "abort")
        info(f"B 端已暂扣 {batch_n3} 帧，启动将被 /reset 中止的批次")
        box3: dict = {}
        t3 = threading.Thread(
            target=release_in_thread,
            args=(f"{BASE_B}/held/release", {"mode": "summary"}, box3),
        )
        t3.start()
        check(wait_until(
            lambda: (status_b(c_b)["current"] or {}).get("processed", 0) >= 20,
            "批次已处理至少 20 帧"), "批次已开始处理（processed >= 20）")

        r_reset = c_a.post("/reset", params={"clear_logs": "true"})
        check(r_reset.status_code == 200, "放行批次进行中 /reset 成功")
        t3.join(timeout=30)
        res3 = box3.get("json", {})
        check(res3.get("aborted") is True,
              "原放行请求收到中止报告（aborted=true）", detail=str(box3)[:200])
        check(0 < res3.get("processed", 0) < batch_n3
              and res3.get("processed") ==
              res3.get("delivered", -1) + res3.get("discarded", -1),
              f"中止时报告已处理数：{res3.get('processed')}/{batch_n3}"
              f"（交付 {res3.get('delivered')} + 丢弃 {res3.get('discarded')}）",
              detail=str(res3)[:200])
        check(status_b(c_b)["busy"] is False, "reset 后不再忙")

        # 3.1 旧批不能再写帧日志；重置后收到的帧走正常路径交付
        check(c_b.get("/frames").json() == [], "reset(clear_logs) 后帧日志为空")
        udp_burst([f"post-{i:06d}" for i in range(5)])  # hold 已被 reset 关闭
        ok = wait_until(lambda: len(delivered_ids(c_b, "post-")) == 5,
                        "重置后新帧直接交付")
        check(ok, "重置后收到的 5 个新帧直接按 VLAN 10 交付（不经旧批）")
        time.sleep(0.6)  # 给旧批 worker 留出"偷写日志"的时间窗
        frames_after = c_b.get("/frames").json()
        check(len(frames_after) == 5
              and all(not f["frame_id"].startswith("abort-") for f in frames_after),
              "旧批剩余帧未再写任何帧日志",
              detail=f"日志条数={len(frames_after)}")
        st3 = status_b(c_b)
        check(st3["busy"] is False and st3["current"] is None,
              "reset 后无悬挂批次，可受理新批次")

        # ------------------------------------------ 场景 4：内存与响应体开销
        section("场景 4：不同积压量下的内存开销（summary vs detail）")
        sizes = (1500, 4000)
        rows: list[tuple[int, str, int, int]] = []  # (n, mode, 响应体字节, rss)
        for mode in ("summary", "detail"):
            for n in sizes:
                c_a.post("/reset", params={"clear_logs": "true"}).raise_for_status()
                c_a.post("/hold/peer", json={"tagged_too": False}).raise_for_status()
                held = ensure_held(c_b, n, f"mem{mode[:3]}")
                r = c_b.post("/held/release",
                             json={"mode": mode, "discard": False})
                body = len(r.content)
                time.sleep(0.3)
                rss = status_b(c_b)["rss_bytes"] or 0
                rows.append((held, mode, body, rss))
                info(f"积压 {held:>5} 帧 | {mode:>7} | 响应体 {body:>9,} B | "
                     f"B 进程 RSS {rss / 1048576:,.1f} MiB")

        sum_bodies = [b for h, m, b, _ in rows if m == "summary"]
        det_bodies = [b for h, m, b, _ in rows if m == "detail"]
        sum_rss = [r_ for h, m, _, r_ in rows if m == "summary"]
        det_rss = [r_ for h, m, _, r_ in rows if m == "detail"]
        check(all(b < 4096 for b in sum_bodies),
              f"summary 响应体恒定 < 4KB（实测 {sum_bodies}）")
        check(all(b > 100_000 for b in det_bodies)
              and det_bodies[1] > 1.8 * det_bodies[0],
              f"detail 响应体随帧数线性增长（实测 {det_bodies}）")
        check(sum_rss[1] - sum_rss[0] < 20 * 1048576,
              f"summary 积压 1500→4000 的 RSS 增量 "
              f"{(sum_rss[1] - sum_rss[0]) / 1048576:.1f} MiB < 20 MiB"
              f"（对照 detail: {[f'{x / 1048576:.1f}' for x in det_rss]} MiB）")

        # ------------------------------------------------------------ 汇总
        section("汇总")
        c_a.post("/reset", params={"clear_logs": "true"}).raise_for_status()
        total = len(results)
        passed = sum(1 for ok, _ in results if ok)
        print(f"{passed}/{total} 项断言通过")
        for ok, msg in results:
            if not ok:
                print(f"  未通过: {msg}")
        return 0 if passed == total else 1


if __name__ == "__main__":
    sys.exit(main())
