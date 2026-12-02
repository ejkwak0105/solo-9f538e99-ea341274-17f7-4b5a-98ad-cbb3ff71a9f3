# VLAN PVID 迁移本地演练（FastAPI + UDP 802.1Q）

机房两台交换机互联口默认 VLAN（PVID）从 **10 改到 20** 的本地演练环境。
两个 FastAPI 实例各模拟一台交换机（A/B），数据面走 **本地 UDP 双向实发以太网帧**
（UDP payload 即不含 FCS 的原始以太网帧，支持 802.1Q 单标签与无标签帧），
控制面提供两阶段改配、在途帧暂扣与失败恢复；所有操作都能从 `/docs` 完成。

## 演练规则（与需求逐条对应）

| 规则 | 实现 |
| --- | --- |
| 两端接收 VLAN 10/20/30 的 802.1Q 带标签帧 | 放行列表恒为 `[10, 20, 30]`，带标签帧按标签 VID 交付，与 PVID 无关 |
| 无标签帧按收端默认 VLAN 交付 | 入端口无标签帧按收端当前 `default_vlan`(PVID) 归类 |
| 改配时已受理帧仍须送到对端相同 VLAN | 暂扣帧记录**受理时 VLAN**，放行时按该 VLAN 交付，不按新 PVID 重新归类 |
| 旧无标签帧可暂扣 | `/hold` 开启后，无标签帧入端口即暂扣（带标签帧默认照常通行） |
| VLAN 30 也要照常通行 | 暂扣窗口只拦无标签帧；带标签帧（含 30）全程即时交付，测试已覆盖 |
| 成功后两端用无标签帧收发 VLAN 20 | 改配提交后新无标签帧 `delivered_vlan=20`，测试已覆盖 |
| 可让一端拒绝改配 | `/reconfigure` 支持 `reject_at: "A"|"B"` 故障注入 |
| 失败时两端恢复默认 VLAN 10 | prepare/commit 任一失败触发两端 rollback，PVID 强制回 10，暂扣帧仍可放行 |
| 大批量放行不拖住收包 | `/held/release` 加 `mode=summary`：后台逐帧处理、只回计数，详见下文「汇总放行模式」 |
| Docker Compose 启动 | 见下文；`docker compose up --build` 即可 |
| 从 /docs 查两端配置和每帧实收 VLAN | `/config`、`/config/peer`、`/frames`、`/frames/peer` |

## 汇总放行模式（mode=summary）

**问题**：详单模式一次性在锁内处理全部暂扣帧并构建整批 `entries` 明细，
积压几千帧时会拖住本端正常收包，且响应体/内存随帧数线性增长。

**用法**：`POST /held/release`（本端）与 `/held/release/peer`（对端）的 body 加
`"mode": "summary"`；`discard` 语义不变（true=丢弃、false=放行）。
默认 `mode=detail` 保持原详单行为不变。

**语义**（与需求逐条对应）：

| 规则 | 实现 |
| --- | --- |
| 正常完成只回计数 | 响应仅 `total/processed/delivered/discarded` 等计数，无 `entries` |
| 放行额外内存 O(1) | 受理时把暂扣队列（deque）**整体切走**（所有权转移，不复制帧数据），worker 逐帧 `popleft` 处理即释放；不构建明细列表，帧日志走 MAX_LOG=500 有界环形缓冲 |
| 只处理受理时已暂扣的帧 | 受理瞬间切走队列；之后新暂扣的帧进入新队列，**留到下一批** |
| 按入队顺序放行 | deque 先进先出；各帧沿用受理时记录的 VLAN，不按放行时 PVID 重新归类 |
| 无需暂扣的帧继续交付 | worker 每处理一帧让出一次事件循环，收包/新帧入队/其他请求可穿插 |
| 同端重复放行报忙 | 同端同时只受理一批，重复请求返回 **409**（对端转发接口透传 409） |
| /reset 中止未完成批次 | reset 递增配置代次（epoch）作废批次：worker 处理下一帧前发现代次失效即中止，**剩余帧不再交付、不再写帧日志**，也不触碰重置后新收到的帧；原请求收到 `aborted=true` + 已处理数 |

**状态观测**：`GET /held/release/status`（及对端 `/held/release/status/peer`）
返回 `busy`、当前批次实时进度、最近批次结果、进程 RSS（`rss_bytes`），
便于在 /docs 上观察大批次放行过程。

## 目录结构

```
app/
  frames.py    # 802.1Q 以太网帧 build/parse（TPID 0x8100、TCI/VID、EtherType 0x88B5）
  switch.py    # SwitchEngine：PVID/暂扣/两阶段改配原语、UDP endpoint、帧日志（线程安全）、
               #   汇总放行批次（deque 整体切走 + epoch 作废）
  models.py    # Pydantic 请求/响应模型
  main.py      # FastAPI 路由 + 两交换机协调器（prepare/commit/rollback）
scripts/
  run_local.sh / stop_local.sh   # 无 Docker 时的双 uvicorn 进程启停
  drill.py                       # 端到端自动演练（100 条断言，含汇总模式基本功能）
  summary_check.py               # 汇总放行并发行为自测（28 条断言：放行中收包、
                                 #   新帧入队、忙则 409、reset 中止、内存对照）
  memory_check.py                # 引擎级 tracemalloc 内存核对（detail vs summary）
Dockerfile / docker-compose.yml
```

## 快速开始

### 方式一：Docker Compose（交付目标环境）

```bash
docker compose up --build
# 交换机 A 的 Swagger:  http://localhost:18000/docs
# 交换机 B 的 Swagger:  http://localhost:18001/docs
```

容器内：HTTP 8000（API）、UDP 9000（以太网帧），两容器接入同一 bridge 网络，
通过服务名 `switch-a`/`switch-b` 互访；宿主机 19000/19001(udp) 分别映射到
A/B 的帧端口（自测脚本直发 UDP 帧用，与本地双进程端口一致）。

### 方式二：本地双进程（本仓库实测所用，无 Docker 环境）

```bash
bash scripts/run_local.sh          # A: HTTP 18000/UDP 19000，B: HTTP 18001/UDP 19001
python3 -I scripts/drill.py        # 全自动演练 + 断言（100 条）
python3 -I scripts/summary_check.py  # 汇总放行并发行为自测（28 条）
python3 -I scripts/memory_check.py   # 引擎级内存核对（tracemalloc）
bash scripts/stop_local.sh
```

## /docs 操作手册（成功路径）

1. `POST /reset`：两端恢复 PVID=10、清空日志与暂扣队列。
2. `POST /send-frame`：`sender` 选 A/B，`vlan` 选 10/20/30 发带标签帧；
   `vlan` 留空（null）发无标签帧。
3. `POST /hold` + `POST /hold/peer`：两端开启无标签帧暂扣（改配窗口）。
4. 再发若干无标签帧 → `GET /held`、`GET /held/peer` 可见暂扣队列及每帧受理 VLAN。
5. 期间发 VLAN 10/20/30 带标签帧，`GET /frames*` 可见它们照常即时交付。
6. `POST /reconfigure`，body `{"new_pvid": 20}`：两阶段 prepare→commit。
7. `POST /held/release` 与 `/held/release/peer`（`{"discard": false}`）：
   旧帧按受理时 VLAN 10 交付；日志 note 明确写"不重新归类"。
   积压量大时改用 `{"mode": "summary"}`：只回交付/丢弃计数；
   放行期间可用 `GET /held/release/status` 观察进度。
8. `POST /hold/off`、`/hold/off/peer` 关暂扣，再发无标签帧 → 实收 VLAN 20。
9. 失败演练：`POST /reconfigure` body `{"new_pvid": 30, "reject_at": "B"}`，
   响应与两端 `/config` 均显示 PVID 回到 10。
10. 中止演练：大批次汇总放行进行中 `POST /reset`，原放行请求返回
    `aborted=true` 与已处理数，剩余帧不再写帧日志。

## 帧日志字段（`GET /frames`）

`direction`(tx/rx)、`tagged`、`wire_vlan`(链路上的标签 VID)、
`delivered_vlan`(**实际交付 VLAN**)、`held`、`note`、`raw_len`、`raw_hex`
（完整原始帧十六进制，可直接核对 0x8100 标签位置）、时间戳。

## 实测结果

`python3 -I scripts/drill.py` → **100/100 断言通过**，覆盖：

- 基线：VLAN 10/20/30 带标签帧按标签交付；无标签帧按 PVID=10 交付；
  `raw_hex` 校验带标签帧含 `8100`、无标签帧无 802.1Q 头。
- 成功路径：暂扣旧无标签帧（受理 VLAN=10）→ 改配 PVID 10→20 →
  放行后旧帧仍交付 VLAN 10（不重新归类）；新无标签帧交付 VLAN 20；
  VLAN 10 与 VLAN 30 带标签帧全程通行；暂扣窗口内 VLAN 30 即时交付。
- 失败恢复：B（及 A）拒绝注入均可触发 prepare 阶段中止，两端 PVID 回 10、
  无悬挂事务；在途暂扣帧按受理 VLAN 继续交付；回滚后新无标签帧重新按 VLAN 10 交付。
- 汇总放行基本功能：响应只回计数无 entries；改配后放行仍按受理 VLAN 10 交付；
  详单模式（默认）逐帧 entries 保留；汇总丢弃只回丢弃数；空队列返回零计数；
  状态端点可查最近批次。
- 健壮性：UDP 双向收发计数正确；畸形/空 UDP 数据报被丢弃并记日志，服务不中断。

`python3 -I scripts/summary_check.py` → **28/28 断言通过**，覆盖：

- 300 帧按入队顺序（FIFO）交付，各帧沿用受理时 VLAN。
- 18000 帧大批次放行期间：20 个带标签帧全部即时交付（收包不被拖住）；
  中途新暂扣的 40 帧进入新队列、不计入当前批次 total，由下一批放行；
  本端与对端转发接口的重复汇总放行均返回 409。
- 8000 帧批次放行中 `/reset`：原请求返回 `aborted=true` 与已处理数
  （实测 437/8000），reset 后旧批未再写任何帧日志，
  重置后新收到的 5 帧直接正常交付。
- 内存对照（容器级 RSS 经 `/held/release/status` 观测）：

  | 积压帧数 | 模式 | 响应体 | B 进程 RSS |
  | --- | --- | --- | --- |
  | 1540 | summary | 239 B | 74.2 MiB |
  | 4000 | summary | 239 B | 74.2 MiB |
  | 1540 | detail | 756,214 B | 72.2 MiB |
  | 4000 | detail | 1,964,074 B | 72.7 MiB |

`python3 -I scripts/memory_check.py` → **3/3 通过**（引擎级 tracemalloc 峰值分配）：

  | 积压帧数 | detail 峰值 | summary 峰值 |
  | --- | --- | --- |
  | 100 | 0.09 MiB | 0.08 MiB |
  | 1000 | 0.84 MiB | 0.40 MiB |
  | 5000 | 4.31 MiB | 0.40 MiB |

  detail 峰值随帧数线性增长；summary 峰值在积压量超过日志环形缓冲
  （MAX_LOG=500）后不再增长——放行的额外内存不随本批帧数增长。

## 待补项 / 简化说明

1. **未在真实 Docker 守护进程中验证**：当前环境无 root、无 Docker、用户命名空间被禁，
   仅完成 compose 文件静态检查；等价行为用本地双 uvicorn 进程实测
   （compose 已把 UDP 19000/19001 映射到宿主机，与本地双进程端口一致，
   `summary_check.py` 在两种部署下均可直接运行）。
2. 以太网帧为**模拟封装**：EtherType 0x88B5 是演练自定义值，payload 是 JSON 元数据；
   未接真实 AF_PACKET/网卡，不含 FCS，不模拟 STP/VTP/LLDP 等控制平面协议。
3. 放行 VLAN 列表固定 [10,20,30]，未做动态 allowed-VLAN 增删与 tag 剥离/重打（egress untag）。
4. 两阶段改配是应用层协调，没有 Raft/Paxos 等共识；commit 阶段对端宕机的极端脑裂场景
   仅做尽力回滚并在响应中提示手动 `/restore`，没有租约/ fencing。
5. 状态仅在内存，重启即丢；帧日志环形缓冲上限 500 条，无持久化与鉴权（仅本地演练用途）。
6. 暂扣为按端口全量暂扣（默认只拦无标签帧），未实现按 ACL/流表的选择性暂扣与限流。
7. 汇总放行逐帧写帧日志（走有界环形缓冲），未做"大批量时按批聚合日志"的降载；
   详单模式（detail）仍是全锁内一次性处理，超大积压时建议直接用 summary。
8. 汇总批次的吞吐取决于事件循环调度（每帧让出一次），未做自适应批量化；
   进程关闭（lifespan shutdown）时未显式等待进行中的批次收尾。
