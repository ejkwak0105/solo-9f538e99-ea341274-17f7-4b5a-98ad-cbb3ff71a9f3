#!/usr/bin/env python3
"""引擎级内存核对：详单(detail) vs 汇总(summary)放行的 Python 堆峰值分配。

不起网络服务，直接驱动 SwitchEngine（本仓库代码）：
  1. 用真实收包路径 handle_inbound 暂扣 N 帧（tracemalloc 尚未启动，
     帧数据本身的占用不计入"放行开销"）；
  2. tracemalloc 启动后执行放行，取峰值分配：
     - detail：release_held 一次性构建整批明细列表 → 峰值随 N 线性增长；
     - summary：受理时 O(1) 切走队列、逐帧处理逐帧释放，帧日志走有界环形
       缓冲 → 峰值与 N 无关（只剩 MAX_LOG=500 条日志缓冲的常数占用）。

用法: python3 -I scripts/memory_check.py
"""

from __future__ import annotations

import asyncio
import os
import site
import sys
import tracemalloc
from pathlib import Path

for _p in site.getsitepackages() + [site.getusersitepackages()]:
    if os.path.isdir(_p) and _p not in sys.path:
        sys.path.append(_p)
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.frames import MAC_SW_A, MAC_SW_B, build_frame
from app.switch import SwitchEngine

SIZES = (100, 1000, 5000)


def make_engine() -> SwitchEngine:
    e = SwitchEngine("A", "127.0.0.1", 39000, "127.0.0.1", 39001)
    e.set_hold(tagged_too=False)  # 无标签帧入端口即暂扣
    return e


def fill_held(e: SwitchEngine, n: int) -> None:
    """走真实收包路径暂扣 n 帧（此时 tracemalloc 未启动）。"""
    for i in range(n):
        raw = build_frame(MAC_SW_A, MAC_SW_B, None,
                          {"frame_id": f"m-{i:06d}", "sender": "B"}, f"mem-{i}")
        e.handle_inbound(raw)
    assert len(e._held) == n


def measure_detail(n: int) -> int:
    e = make_engine()
    fill_held(e, n)
    tracemalloc.start()
    entries = e.release_held(discard=False)  # 一次性构建整批明细
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert len(entries) == n
    return peak


def measure_summary(n: int) -> tuple[int, int]:
    async def run() -> tuple[int, int]:
        e = make_engine()
        fill_held(e, n)
        tracemalloc.start()
        batch = e.begin_summary_release(discard=False)
        await batch.event.wait()
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        return peak, batch.delivered

    return asyncio.run(run())


def fmt(num: int) -> str:
    return f"{num / 1048576:8.2f} MiB"


def main() -> int:
    print("积压帧数 | detail 峰值分配 | summary 峰值分配")
    print("---------|-----------------|-----------------")
    detail_peaks: dict[int, int] = {}
    summary_peaks: dict[int, int] = {}
    for n in SIZES:
        dp = measure_detail(n)
        sp, delivered = measure_summary(n)
        assert delivered == n, f"summary 交付数不符常: {delivered} != {n}"
        detail_peaks[n] = dp
        summary_peaks[n] = sp
        print(f"{n:>8} | {fmt(dp):>15} | {fmt(sp):>15}")

    biggest = SIZES[-1]
    mid = SIZES[1]
    ok1 = detail_peaks[biggest] > 8 * detail_peaks[SIZES[0]]
    # 积压量超过日志环形缓冲(MAX_LOG=500)后，summary 峰值不再随帧数增长
    ok2 = summary_peaks[biggest] < 1.25 * summary_peaks[mid]
    ok3 = summary_peaks[biggest] < detail_peaks[biggest] // 4
    print()
    print(f"[{'PASS' if ok1 else 'FAIL'}] detail 峰值随帧数线性增长："
          f"{fmt(detail_peaks[SIZES[0]])} -> {fmt(detail_peaks[biggest])} (>8x)")
    print(f"[{'PASS' if ok2 else 'FAIL'}] summary 峰值不随帧数增长："
          f"积压 {mid}->{biggest} 帧，峰值 {fmt(summary_peaks[mid])} -> "
          f"{fmt(summary_peaks[biggest])}（<1.25x；残量为 MAX_LOG=500 条"
          f"日志环形缓冲的常数占用）")
    print(f"[{'PASS' if ok3 else 'FAIL'}] 同量积压 summary 峰值不足 detail 的 1/4："
          f"{fmt(summary_peaks[biggest])} vs {fmt(detail_peaks[biggest])}")
    return 0 if (ok1 and ok2 and ok3) else 1


if __name__ == "__main__":
    sys.exit(main())
