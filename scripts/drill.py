#!/usr/bin/env python3 -I
"""端到端演练脚本（仅依赖 httpx，可用 `python3 -I` 直接运行）。

覆盖两条主线并逐条断言：
  场景 1 成功路径：暂扣"旧无标签帧"→ PVID 10→20 → 旧帧按受理时 VLAN 10 交付，
                   VLAN 10/20/30 带标签帧全程通行，新无标签帧按 VLAN 20 交付。
  场景 2 失败恢复：B 拒绝改配 → 两端 PVID 都回到 10，已受理帧继续交付。

用法:
  python3 -I scripts/drill.py                # 默认本地双进程端口
  BASE=http://127.0.0.1:18000 python3 -I scripts/drill.py
"""

from __future__ import annotations

import os
import site
import sys
import time

# 允许以 `python3 -I` 运行：隔离模式默认不加载 user site，这里显式补回，
# 但仍保持 cwd 不进入 sys.path（避免工作目录里的同名模块被误导入）。
for _p in site.getsitepackages() + [site.getusersitepackages()]:
    if os.path.isdir(_p) and _p not in sys.path:
        sys.path.append(_p)

import httpx

BASE = os.environ.get("BASE", "http://127.0.0.1:18000").rstrip("/")
TIMEOUT = 10.0

PASS = "\033[32mPASS\033[0m"
FAIL = "\033[31mFAIL\033[0m"
INFO = "\033[36mINFO\033[0m"

results: list[tuple[bool, str]] = []
# frame_id -> (说明, 期望收端, 期望 tagged, 期望 delivered_vlan)
expectations: dict[str, tuple[str, str, bool, int | None]] = {}


def check(cond: bool, msg: str, detail: str = "") -> None:
    results.append((bool(cond), msg))
    tag = PASS if cond else FAIL
    print(f"[{tag}] {msg}" + (f"  -- {detail}" if detail and not cond else ""))


def wait_ready(c: httpx.Client) -> None:
    for _ in range(40):
        try:
            if c.get("/config").status_code == 200 and \
               c.get("/config/peer").status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.5)
    raise SystemExit("服务未就绪，请先运行 scripts/run_local.sh 或 docker compose up")


def send(c: httpx.Client, sender: str, vlan: int | None, text: str) -> dict:
    r = c.post("/send-frame", json={"sender": sender, "vlan": vlan, "text": text})
    r.raise_for_status()
    return r.json()


def expect(fid: str, receiver: str, tagged: bool, delivered: int | None) -> None:
    expectations[fid] = (f"由 {receiver} 接收, tagged={tagged}, 交付 VLAN={delivered}",
                         receiver, tagged, delivered)


def find_frame(frames: list[dict], fid: str) -> dict | None:
    """同一 frame_id 可能有多条日志（暂扣 -> 放行），优先取最终交付记录。"""
    matches = [f for f in frames if f["frame_id"] == fid]
    if not matches:
        return None
    delivered = [f for f in matches if f["delivered_vlan"] is not None]
    return delivered[-1] if delivered else matches[-1]


def verify_frames(c: httpx.Client, stage: str) -> None:
    """到两端日志里逐条核对已登记帧的实收 VLAN。"""
    # 当前实例是 A，/frames 取 A，/frames/peer 取 B
    logs_a = c.get("/frames").json()
    logs_b = c.get("/frames/peer").json()
    pool = {"A": logs_a, "B": logs_b}
    for fid, (desc, receiver, tagged, delivered) in expectations.items():
        f = find_frame(pool[receiver], fid)
        ok = (f is not None and f["tagged"] == tagged
              and f["delivered_vlan"] == delivered)
        check(ok, f"[{stage}] 帧 {fid} {desc}",
              detail=(f"实际: {f}" if not ok else ""))


def section(title: str) -> None:
    print(f"\n===== {title} =====")


def main() -> int:
    with httpx.Client(base_url=BASE, timeout=TIMEOUT) as c:
        wait_ready(c)

        # ------------------------------------------------------------ 0. 重置
        section("0. 演练重置（两端恢复 PVID=10，清空日志/暂扣）")
        r = c.post("/reset", params={"clear_logs": "true"})
        r.raise_for_status()
        cfg_a, cfg_b = c.get("/config").json(), c.get("/config/peer").json()
        check(cfg_a["default_vlan"] == 10 and cfg_b["default_vlan"] == 10,
              "两端初始默认 VLAN 均为 10",
              detail=f"A={cfg_a['default_vlan']} B={cfg_b['default_vlan']}")
        check(cfg_a["allowed_vlans"] == [10, 20, 30],
              "两端放行 VLAN 列表恒为 [10, 20, 30]")

        # ------------------------------------------------------------ 1. 基线
        section("1. 基线：VLAN 10/20/30 带标签帧 + 无标签帧(PVID=10)")
        f1 = send(c, "A", 10, "A->B tagged v10 基线")
        f2 = send(c, "A", 20, "A->B tagged v20 基线")
        f3 = send(c, "B", 30, "B->A tagged v30 基线")
        f4 = send(c, "A", None, "A->B 无标签 基线")
        f5 = send(c, "B", None, "B->A 无标签 基线")
        expect(f1["frame_id"], "B", True, 10)
        expect(f2["frame_id"], "B", True, 20)
        expect(f3["frame_id"], "A", True, 30)
        expect(f4["frame_id"], "B", False, 10)
        expect(f5["frame_id"], "A", False, 10)
        verify_frames(c, "基线")
        sample = c.get("/frames/peer").json()
        tagged_rx = next(x for x in sample if x["frame_id"] == f1["frame_id"])
        check(tagged_rx["raw_len"] >= 18 and "8100" in tagged_rx["raw_hex"][24:32],
              "UDP payload 为真实以太网帧（含 0x8100 802.1Q 标签）",
              detail=f"hex={tagged_rx['raw_hex'][:40]}... len={tagged_rx['raw_len']}")
        untag_tx = f4
        check("8100" not in untag_tx["raw_hex"][24:32],
              "无标签帧 12/13 字节后直接是 EtherType，无 802.1Q 头",
              detail=f"hex={untag_tx['raw_hex'][:40]}...")

        # ------------------------------------------------- 2. 成功路径：暂扣+改配
        section("2. 成功路径：两端开启无标签帧暂扣，改配 PVID 10 -> 20")
        c.post("/hold", json={"tagged_too": False}).raise_for_status()
        c.post("/hold/peer", json={"tagged_too": False}).raise_for_status()

        # 2.1 暂扣窗口里的旧无标签帧（受理时 PVID 仍为 10）
        old_a = send(c, "A", None, "旧无标签帧 A->B（应暂扣于 B，受理 VLAN=10）")
        old_b = send(c, "B", None, "旧无标签帧 B->A（应暂扣于 A，受理 VLAN=10）")
        time.sleep(0.3)
        held_b = c.get("/held/peer").json()
        held_a = c.get("/held").json()
        check(any(h["frame_id"] == old_a["frame_id"] and h["accepted_vlan"] == 10
                  for h in held_b), "旧帧在 B 端暂扣且受理 VLAN 记录为 10")
        check(any(h["frame_id"] == old_b["frame_id"] and h["accepted_vlan"] == 10
                  for h in held_a), "旧帧在 A 端暂扣且受理 VLAN 记录为 10")

        # 2.2 暂扣窗口里带标签帧仍照常通行（含 VLAN 30）
        v30 = send(c, "A", 30, "暂扣窗口内 VLAN30 带标签帧，必须照常通行")
        v10 = send(c, "B", 10, "暂扣窗口内 VLAN10 带标签帧，必须照常通行")
        expect(v30["frame_id"], "B", True, 30)
        expect(v10["frame_id"], "A", True, 10)
        verify_frames(c, "暂扣窗口带标签帧")

        # 2.3 两阶段改配
        r = c.post("/reconfigure", json={"new_pvid": 20}).json()
        check(r["success"] and r["final_default_vlans"] == {"A": 20, "B": 20},
              "改配成功：两端 PVID 均为 20", detail=str(r["logs"]))

        # 2.4 放行暂扣旧帧：必须按受理时 VLAN 10 交付，而不是新 PVID 20
        rel_b = c.post("/held/release/peer", json={"discard": False}).json()
        rel_a = c.post("/held/release", json={"discard": False}).json()
        check(rel_b["count"] == 1 and rel_a["count"] == 1,
              "两端各放行 1 个暂扣帧")
        expect(old_a["frame_id"], "B", False, 10)
        expect(old_b["frame_id"], "A", False, 10)
        verify_frames(c, "暂扣旧帧放行")
        # 显式核对放行日志里的 note，防止"恰好"通过
        logs_b = c.get("/frames/peer").json()
        rel_entry = next(x for x in logs_b if x["frame_id"] == old_a["frame_id"]
                         and x["delivered_vlan"] is not None)
        check("受理时 VLAN 10" in rel_entry["note"] and "不重新归类" in rel_entry["note"],
              "放行日志明确标注：按受理时 VLAN 10 交付，不按新 PVID 20 重新归类",
              detail=rel_entry["note"])

        # 2.5 关闭暂扣，新无标签帧按 VLAN 20 交付；带标签帧各回各家
        c.post("/hold/off").raise_for_status()
        c.post("/hold/off/peer").raise_for_status()
        new_a = send(c, "A", None, "新无标签帧 A->B（改配后应按 VLAN20 交付）")
        new_b = send(c, "B", None, "新无标签帧 B->A（改配后应按 VLAN20 交付）")
        v20 = send(c, "A", 20, "改配后 VLAN20 带标签帧")
        v10b = send(c, "B", 10, "改配后 VLAN10 带标签帧仍通行（旧 VLAN 未被拆除）")
        expect(new_a["frame_id"], "B", False, 20)
        expect(new_b["frame_id"], "A", False, 20)
        expect(v20["frame_id"], "B", True, 20)
        expect(v10b["frame_id"], "A", True, 10)
        verify_frames(c, "改配后")
        check(c.get("/held").json() == [] and c.get("/held/peer").json() == [],
              "暂扣队列已清空")

        # ------------------------------------------------- 3. 失败恢复
        section("3. 失败路径：B 拒绝改配，两端回滚 PVID 20 -> 10，在途帧继续交付")
        # 3.1 再开暂扣，制造在途帧
        c.post("/hold", json={"tagged_too": False}).raise_for_status()
        c.post("/hold/peer", json={"tagged_too": False}).raise_for_status()
        inflight = send(c, "A", None, "失败演练在途帧（B 暂扣，受理 VLAN=20）")
        time.sleep(0.2)
        check(any(h["frame_id"] == inflight["frame_id"] for h in c.get("/held/peer").json()),
              "失败演练前在途帧已被 B 暂扣")

        # 3.2 注入 B 拒绝
        r = c.post("/reconfigure", json={"new_pvid": 30, "reject_at": "B"}).json()
        check(not r["success"] and r["phase"] == "prepare",
              "B 拒绝后改配整体失败（prepare 阶段中止）", detail=str(r["logs"]))
        check(r["final_default_vlans"] == {"A": 10, "B": 10},
              "回滚后两端默认 VLAN 都恢复为 10", detail=str(r["final_default_vlans"]))
        check(c.get("/config").json()["prepared_pvid"] is None
              and c.get("/config/peer").json()["prepared_pvid"] is None,
              "两端均无悬挂的改配事务")

        # 3.3 在途帧继续按受理时 VLAN 交付
        c.post("/held/release/peer", json={"discard": False}).raise_for_status()
        expect(inflight["frame_id"], "B", False, 20)
        verify_frames(c, "失败恢复-在途帧")

        # 3.4 回滚后无标签帧重新按 VLAN 10 交付
        c.post("/hold/off").raise_for_status()
        after = send(c, "B", None, "回滚后无标签帧 B->A（应按 VLAN10 交付）")
        expect(after["frame_id"], "A", False, 10)
        verify_frames(c, "回滚后")

        # --------------------------------------- 4. 汇总放行模式（summary）
        section("4. 汇总放行：只回计数、沿用受理 VLAN、详单/丢弃用法保留")
        c.post("/reset", params={"clear_logs": "true"}).raise_for_status()
        expectations.clear()  # 日志已清空，旧帧不再可核对，重新登记
        c.post("/hold", json={"tagged_too": False}).raise_for_status()
        c.post("/hold/peer", json={"tagged_too": False}).raise_for_status()

        # 4.1 两端各扣一批：A 扣 3 帧（B 发来），B 扣 2 帧（A 发来）
        s1 = send(c, "B", None, "汇总测试 B->A #1（扣在 A）")
        s2 = send(c, "B", None, "汇总测试 B->A #2（扣在 A）")
        s3 = send(c, "B", None, "汇总测试 B->A #3（扣在 A）")
        p1 = send(c, "A", None, "汇总测试 A->B #1（扣在 B）")
        p2 = send(c, "A", None, "汇总测试 A->B #2（扣在 B）")
        time.sleep(0.3)
        check(len(c.get("/held").json()) == 3, "A 端暂扣 3 帧")
        check(len(c.get("/held/peer").json()) == 2, "B 端暂扣 2 帧")

        # 4.2 改配 PVID 10 -> 20，验证汇总放行仍按受理时 VLAN 10 交付
        r = c.post("/reconfigure", json={"new_pvid": 20}).json()
        check(r["success"], "改配 10->20 成功（为验证受理 VLAN 沿用）")

        # 4.3 汇总放行本端（A）：响应只有计数、无逐帧明细
        rel_a = c.post("/held/release", json={"mode": "summary", "discard": False}).json()
        check(rel_a["mode"] == "summary" and "entries" not in rel_a,
              "汇总模式响应不含逐帧明细 entries", detail=str(rel_a)[:200])
        check(rel_a["total"] == 3 and rel_a["delivered"] == 3
              and rel_a["discarded"] == 0 and not rel_a["aborted"],
              "A 端汇总放行：交付 3、丢弃 0、未中止", detail=str(rel_a)[:200])

        # 4.4 汇总放行对端（B，经 /held/release/peer 转发）
        rel_b = c.post("/held/release/peer", json={"mode": "summary"}).json()
        check(rel_b["total"] == 2 and rel_b["delivered"] == 2
              and rel_b["discarded"] == 0,
              "B 端汇总放行（对端接口）：交付 2、丢弃 0", detail=str(rel_b)[:200])

        # 4.5 帧日志核对：按受理时 VLAN 10 交付，而非新 PVID 20
        for f in (s1, s2, s3):
            expect(f["frame_id"], "A", False, 10)
        for f in (p1, p2):
            expect(f["frame_id"], "B", False, 10)
        verify_frames(c, "汇总放行-受理VLAN沿用")

        # 4.6 详单模式保留：再扣 1 帧（改配后受理 VLAN=20），detail 返回 entries
        d1 = send(c, "B", None, "详单回归帧（扣在 A，受理 VLAN=20）")
        time.sleep(0.2)
        rel_d = c.post("/held/release", json={"discard": False}).json()
        check(rel_d["count"] == 1 and len(rel_d["entries"]) == 1
              and rel_d["entries"][0]["frame_id"] == d1["frame_id"],
              "详单模式保留：默认仍返回逐帧 entries", detail=str(rel_d)[:200])
        expect(d1["frame_id"], "A", False, 20)
        verify_frames(c, "详单回归")

        # 4.7 汇总丢弃：discard=true 时只回丢弃数
        x1 = send(c, "B", None, "汇总丢弃 #1")
        x2 = send(c, "B", None, "汇总丢弃 #2")
        time.sleep(0.2)
        rel_x = c.post("/held/release",
                       json={"mode": "summary", "discard": True}).json()
        check(rel_x["delivered"] == 0 and rel_x["discarded"] == 2
              and rel_x["total"] == 2,
              "汇总丢弃：交付 0、丢弃 2", detail=str(rel_x)[:200])
        logs_a = c.get("/frames").json()
        check(any(f["frame_id"] == x1["frame_id"] and "人工丢弃" in f["note"]
                  for f in logs_a), "被丢弃帧在帧日志留有丢弃记录")

        # 4.8 空队列汇总放行 + 状态端点
        rel_e = c.post("/held/release", json={"mode": "summary"}).json()
        check(rel_e["total"] == 0 and rel_e["delivered"] == 0
              and rel_e["discarded"] == 0,
              "空队列汇总放行返回零计数", detail=str(rel_e)[:200])
        st = c.get("/held/release/status").json()
        check(st["busy"] is False and st["last"] is not None
              and st["last"]["total"] == 0,
              "状态端点：空闲且可查最近批次", detail=str(st)[:200])
        stp = c.get("/held/release/status/peer").json()
        check(stp["switch"] == "B" and stp["busy"] is False,
              "状态端点（对端）：可查 B 端放行状态", detail=str(stp)[:200])
        c.post("/hold/off").raise_for_status()
        c.post("/hold/off/peer").raise_for_status()

        # ------------------------------------------------------------ 汇总
        section("汇总")
        total = len(results)
        passed = sum(1 for ok, _ in results if ok)
        print(f"{passed}/{total} 项断言通过")
        for ok, msg in results:
            if not ok:
                print(f"  未通过: {msg}")
        return 0 if passed == total else 1


if __name__ == "__main__":
    sys.exit(main())
